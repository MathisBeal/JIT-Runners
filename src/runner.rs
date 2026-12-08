use std::{collections::HashMap, future::Future, sync::Arc};

use anyhow::Result;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinHandle,
};
use tracing::{Instrument, error, info, info_span, warn};

use crate::config::{RunnerConfig, RunnerProfile};

const MANAGED_LABEL: &str = "io.github.gh-jit-orchestrator.managed";
const JOB_ID_LABEL: &str = "io.github.gh-jit-orchestrator.job-id";
const REPO_LABEL: &str = "io.github.gh-jit-orchestrator.repository";
const PROFILE_LABEL: &str = "io.github.gh-jit-orchestrator.profile";

/// Job GitHub Actions en attente d'un runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedJob {
    pub repo: String,
    pub job_id: u64,
    pub profile: RunnerProfile,
}

/// Configuration JIT d'un runner enregistré auprès de GitHub.
pub struct JitConfig {
    pub runner_id: u64,
    pub encoded_jit_config: String,
}

#[derive(Debug)]
pub enum JitConfigError {
    /// Un runner portant ce nom existe déjà (ex: webhook redélivré).
    AlreadyExists,
    Other(anyhow::Error),
}

/// Description d'un conteneur runner à créer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerSpec {
    pub name: String,
    pub image: String,
    pub cmd: Vec<String>,
    pub labels: HashMap<String, String>,
    pub memory_bytes: i64,
    pub work_tmpfs_size: String,
}

/// Conteneur existant, tel que vu par le runtime.
#[derive(Debug, Clone)]
pub struct ContainerInfo {
    pub id: String,
    pub labels: HashMap<String, String>,
    pub running: bool,
}

/// Opérations nécessaires sur le moteur de conteneurs (Docker en production).
pub trait ContainerRuntime: Send + Sync + 'static {
    fn image_exists(&self, image: &str) -> impl Future<Output = Result<bool>> + Send;
    fn pull_image(&self, image: &str) -> impl Future<Output = Result<()>> + Send;
    /// Liste tous les conteneurs (y compris arrêtés) portant le label donné.
    fn list_containers(
        &self,
        label: &str,
    ) -> impl Future<Output = Result<Vec<ContainerInfo>>> + Send;
    fn create_and_start(&self, spec: &ContainerSpec) -> impl Future<Output = Result<()>> + Send;
    /// Attend la fin du conteneur et retourne son code de sortie.
    fn wait(&self, name: &str) -> impl Future<Output = Result<i64>> + Send;
    /// Supprime le conteneur (de force). Retourne `false` s'il n'existait pas.
    fn remove(&self, name: &str) -> impl Future<Output = Result<bool>> + Send;
}

/// Opérations nécessaires sur l'API GitHub des runners.
pub trait RunnerRegistry: Send + Sync + 'static {
    fn generate_jit_config(
        &self,
        repo: &str,
        runner_name: &str,
        runner_group_id: u64,
        labels: &[String],
    ) -> impl Future<Output = Result<JitConfig, JitConfigError>> + Send;
    fn delete_runner(&self, repo: &str, runner_id: u64) -> impl Future<Output = Result<()>> + Send;
}

enum Outcome {
    Exited,
    TimedOut,
}

/// Cycle de vie des runners éphémères : config JIT, conteneur, supervision et nettoyage.
pub struct RunnerManager<C, R> {
    runtime: C,
    registry: R,
    cfg: RunnerConfig,
    profiles: Vec<RunnerProfile>,
    slots: Arc<Semaphore>,
}

impl<C: ContainerRuntime, R: RunnerRegistry> RunnerManager<C, R> {
    pub fn new(runtime: C, registry: R, cfg: RunnerConfig, profiles: Vec<RunnerProfile>) -> Self {
        let slots = Arc::new(Semaphore::new(cfg.max_concurrent_runners as usize));
        Self {
            runtime,
            registry,
            cfg,
            profiles,
            slots,
        }
    }

    /// Télécharge les images des profils absentes localement.
    pub async fn ensure_images(&self) -> Result<()> {
        let mut checked = std::collections::HashSet::new();
        for profile in &self.profiles {
            let image = &profile.image;
            if !checked.insert(image) || self.runtime.image_exists(image).await? {
                continue;
            }
            info!(
                image,
                "Image runner absente localement, téléchargement en cours"
            );
            self.runtime.pull_image(image).await?;
            info!(image, "Image runner téléchargée");
        }
        Ok(())
    }

    /// Reprend le suivi des runners laissés par une instance précédente de l'orchestrateur
    /// et supprime les conteneurs déjà terminés.
    ///
    /// Retourne les tâches de supervision des runners repris.
    pub async fn recover_containers(self: &Arc<Self>) -> Result<Vec<JoinHandle<()>>> {
        let mut supervisors = Vec::new();
        for container in self.runtime.list_containers(MANAGED_LABEL).await? {
            let label = |key| container.labels.get(key).cloned().unwrap_or_default();
            let span = info_span!(
                "job",
                job_id = label(JOB_ID_LABEL),
                repo = label(REPO_LABEL),
                profile = label(PROFILE_LABEL)
            );
            let id = container.id;

            if container.running {
                span.in_scope(|| info!(container = %id, "Reprise du suivi d'un runner existant"));
                // Les runners repris occupent un slot, dans la limite de ceux disponibles.
                let permit = self.slots.clone().try_acquire_owned().ok();
                let this = Arc::clone(self);
                supervisors.push(tokio::spawn(
                    async move {
                        let _permit: Option<OwnedSemaphorePermit> = permit;
                        if let Err(e) = this.supervise(&id).await {
                            error!("{e:#}");
                        }
                    }
                    .instrument(span),
                ));
            } else {
                span.in_scope(|| info!(container = %id, "Suppression d'un runner terminé"));
                self.remove_container(&id).instrument(span).await;
            }
        }
        Ok(supervisors)
    }

    /// Consomme la file des jobs et lance un runner pour chacun.
    pub async fn dispatch(self: Arc<Self>, mut jobs: mpsc::UnboundedReceiver<QueuedJob>) {
        while let Some(job) = jobs.recv().await {
            tokio::spawn(Arc::clone(&self).run_job(job));
        }
    }

    async fn run_job(self: Arc<Self>, job: QueuedJob) {
        let span =
            info_span!("job", job_id = job.job_id, repo = %job.repo, profile = %job.profile.label);
        async move {
            let Ok(_permit) = self.slots.clone().acquire_owned().await else {
                return;
            };
            if let Err(e) = self.execute(&job).await {
                error!("{e:#}");
            }
        }
        .instrument(span)
        .await;
    }

    async fn execute(&self, job: &QueuedJob) -> Result<()> {
        info!("Slot acquis, génération de la configuration JIT");
        let runner_name = format!("jit-runner-{}", job.job_id);
        let labels = self.cfg.labels_for(&job.profile);
        let jit = match self
            .registry
            .generate_jit_config(&job.repo, &runner_name, self.cfg.runner_group_id, &labels)
            .await
        {
            Ok(jit) => jit,
            Err(JitConfigError::AlreadyExists) => {
                warn!(
                    runner_name,
                    "Un runner existe déjà pour ce job (webhook redélivré ?), ignoré"
                );
                return Ok(());
            }
            Err(JitConfigError::Other(e)) => return Err(e),
        };

        let spec = self.container_spec(job, jit.encoded_jit_config);
        if let Err(e) = self.runtime.create_and_start(&spec).await {
            self.remove_container(&spec.name).await;
            self.discard_runner(&job.repo, jit.runner_id).await;
            return Err(e);
        }
        info!(
            container = spec.name,
            runner_id = jit.runner_id,
            "Conteneur runner démarré"
        );

        if let Outcome::TimedOut = self.supervise(&spec.name).await? {
            self.discard_runner(&job.repo, jit.runner_id).await;
        }
        Ok(())
    }

    fn container_spec(&self, job: &QueuedJob, jit_config: String) -> ContainerSpec {
        ContainerSpec {
            name: format!("gh-runner-{}", job.job_id),
            image: job.profile.image.clone(),
            cmd: vec!["./run.sh".into(), "--jitconfig".into(), jit_config],
            labels: HashMap::from([
                (MANAGED_LABEL.into(), "true".into()),
                (JOB_ID_LABEL.into(), job.job_id.to_string()),
                (REPO_LABEL.into(), job.repo.clone()),
                (PROFILE_LABEL.into(), job.profile.label.clone()),
            ]),
            memory_bytes: self.cfg.memory_bytes(),
            work_tmpfs_size: self.cfg.runner_work_tmpfs_size.clone(),
        }
    }

    /// Attend la fin du conteneur (dans la limite du timeout configuré) puis le supprime.
    async fn supervise(&self, container: &str) -> Result<Outcome> {
        let waited = tokio::time::timeout(self.cfg.timeout(), self.runtime.wait(container)).await;
        let outcome = match waited {
            Ok(Ok(0)) => {
                info!(container, "Runner terminé avec succès");
                Ok(Outcome::Exited)
            }
            Ok(Ok(exit_code)) => {
                warn!(container, exit_code, "Runner terminé avec un code d'erreur");
                Ok(Outcome::Exited)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => {
                warn!(
                    container,
                    timeout_minutes = self.cfg.runner_timeout_minutes,
                    "Durée maximale dépassée, destruction forcée du runner"
                );
                Ok(Outcome::TimedOut)
            }
        };
        self.remove_container(container).await;
        outcome
    }

    async fn remove_container(&self, container: &str) {
        match self.runtime.remove(container).await {
            Ok(true) => info!(container, "Conteneur supprimé"),
            Ok(false) => {}
            Err(e) => warn!(container, "{e:#}"),
        }
    }

    async fn discard_runner(&self, repo: &str, runner_id: u64) {
        match self.registry.delete_runner(repo, runner_id).await {
            Ok(()) => info!(runner_id, "Enregistrement du runner supprimé sur GitHub"),
            Err(e) => warn!(runner_id, "{e:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    // Les mocks implémentent des traits async sans rien attendre réellement.
    #![allow(clippy::unused_async_trait_impl, clippy::unnecessary_wraps)]

    use std::{collections::VecDeque, sync::Mutex};

    use anyhow::anyhow;
    use tokio::sync::Notify;

    use super::*;

    /// Runtime simulé : les conteneurs « tournent » jusqu'à ce que le test les termine.
    #[derive(Default)]
    struct MockRuntime {
        image_present: bool,
        fail_start: bool,
        existing: Vec<ContainerInfo>,
        exit_codes: Mutex<HashMap<String, i64>>,
        exited: Notify,
        started: Mutex<Vec<ContainerSpec>>,
        removed: Mutex<Vec<String>>,
        pulled: Mutex<Vec<String>>,
    }

    impl MockRuntime {
        fn finish(&self, name: &str, code: i64) {
            self.exit_codes.lock().unwrap().insert(name.into(), code);
            self.exited.notify_waiters();
        }
        fn started(&self) -> Vec<String> {
            self.started
                .lock()
                .unwrap()
                .iter()
                .map(|s| s.name.clone())
                .collect()
        }
        fn removed(&self) -> Vec<String> {
            self.removed.lock().unwrap().clone()
        }
    }

    impl ContainerRuntime for Arc<MockRuntime> {
        async fn image_exists(&self, _image: &str) -> Result<bool> {
            Ok(self.image_present)
        }
        async fn pull_image(&self, image: &str) -> Result<()> {
            self.pulled.lock().unwrap().push(image.into());
            Ok(())
        }
        async fn list_containers(&self, label: &str) -> Result<Vec<ContainerInfo>> {
            assert_eq!(label, MANAGED_LABEL);
            Ok(self.existing.clone())
        }
        async fn create_and_start(&self, spec: &ContainerSpec) -> Result<()> {
            if self.fail_start {
                return Err(anyhow!("docker indisponible"));
            }
            self.started.lock().unwrap().push(spec.clone());
            Ok(())
        }
        async fn wait(&self, name: &str) -> Result<i64> {
            loop {
                let notified = self.exited.notified();
                if let Some(code) = self.exit_codes.lock().unwrap().get(name) {
                    return Ok(*code);
                }
                notified.await;
            }
        }
        async fn remove(&self, name: &str) -> Result<bool> {
            self.removed.lock().unwrap().push(name.into());
            Ok(true)
        }
    }

    #[derive(Default)]
    struct MockRegistry {
        responses: Mutex<VecDeque<Result<JitConfig, JitConfigError>>>,
        deleted: Mutex<Vec<(String, u64)>>,
        labels: Mutex<Vec<Vec<String>>>,
    }

    impl MockRegistry {
        fn with(responses: Vec<Result<JitConfig, JitConfigError>>) -> Arc<Self> {
            Arc::new(Self {
                responses: Mutex::new(responses.into()),
                ..Default::default()
            })
        }
        fn deleted(&self) -> Vec<(String, u64)> {
            self.deleted.lock().unwrap().clone()
        }
    }

    impl RunnerRegistry for Arc<MockRegistry> {
        async fn generate_jit_config(
            &self,
            _repo: &str,
            _runner_name: &str,
            _runner_group_id: u64,
            labels: &[String],
        ) -> Result<JitConfig, JitConfigError> {
            self.labels.lock().unwrap().push(labels.to_vec());
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("appel generate_jit_config inattendu")
        }
        async fn delete_runner(&self, repo: &str, runner_id: u64) -> Result<()> {
            self.deleted.lock().unwrap().push((repo.into(), runner_id));
            Ok(())
        }
    }

    fn jit(runner_id: u64) -> Result<JitConfig, JitConfigError> {
        Ok(JitConfig {
            runner_id,
            encoded_jit_config: format!("cfg-{runner_id}"),
        })
    }

    fn job(job_id: u64) -> QueuedJob {
        QueuedJob {
            repo: "octo/repo".into(),
            job_id,
            profile: RunnerProfile {
                label: "jit".into(),
                image: "runner:test".into(),
            },
        }
    }

    fn config(max_concurrent_runners: u32) -> RunnerConfig {
        RunnerConfig {
            max_concurrent_runners,
            runner_images: vec![RunnerProfile {
                label: "jit".into(),
                image: "runner:test".into(),
            }],
            runner_group_id: 1,
            runner_memory_mb: 512,
            runner_work_tmpfs_size: "1G".into(),
            runner_timeout_minutes: 10,
        }
    }

    type Manager = Arc<RunnerManager<Arc<MockRuntime>, Arc<MockRegistry>>>;

    fn manager(runtime: &Arc<MockRuntime>, registry: &Arc<MockRegistry>, slots: u32) -> Manager {
        let cfg = config(slots);
        let profiles = cfg.profiles().unwrap();
        Arc::new(RunnerManager::new(
            Arc::clone(runtime),
            Arc::clone(registry),
            cfg,
            profiles,
        ))
    }

    /// Laisse les tâches tokio avancer jusqu'à ce que `cond` soit vraie.
    async fn until(cond: impl Fn() -> bool) {
        for _ in 0..1000 {
            if cond() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition jamais atteinte");
    }

    #[tokio::test]
    async fn runs_job_to_completion_and_removes_container() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        let task = tokio::spawn(Arc::clone(&mgr).run_job(job(42)));
        until(|| !runtime.started().is_empty()).await;

        let spec = runtime.started.lock().unwrap()[0].clone();
        assert_eq!(spec.name, "gh-runner-42");
        assert_eq!(spec.image, "runner:test");
        assert_eq!(spec.cmd, ["./run.sh", "--jitconfig", "cfg-7"]);
        assert_eq!(spec.labels[JOB_ID_LABEL], "42");
        assert_eq!(spec.labels[REPO_LABEL], "octo/repo");
        assert_eq!(spec.memory_bytes, 512 * 1024 * 1024);
        assert_eq!(runtime.removed(), Vec::<String>::new());

        runtime.finish("gh-runner-42", 0);
        task.await.unwrap();
        assert_eq!(runtime.removed(), ["gh-runner-42"]);
        // Un runner JIT terminé se désenregistre seul : rien à supprimer côté GitHub.
        assert_eq!(registry.deleted(), Vec::<(String, u64)>::new());
    }

    #[tokio::test]
    async fn failed_runner_is_still_removed() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        runtime.finish("gh-runner-1", 1);
        mgr.run_job(job(1)).await;

        assert_eq!(runtime.removed(), ["gh-runner-1"]);
        assert_eq!(registry.deleted(), Vec::<(String, u64)>::new());
    }

    #[tokio::test]
    async fn start_failure_cleans_container_and_registration() {
        let runtime = Arc::new(MockRuntime {
            fail_start: true,
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        mgr.run_job(job(1)).await;

        assert_eq!(runtime.removed(), ["gh-runner-1"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_runner_is_destroyed_and_unregistered() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        // Le conteneur ne se termine jamais : le temps (virtuel) avance jusqu'au timeout.
        mgr.run_job(job(1)).await;

        assert_eq!(runtime.removed(), ["gh-runner-1"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test]
    async fn redelivered_job_is_ignored() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![Err(JitConfigError::AlreadyExists)]);
        let mgr = manager(&runtime, &registry, 1);

        mgr.run_job(job(1)).await;

        assert_eq!(runtime.started(), Vec::<String>::new());
        assert_eq!(runtime.removed(), Vec::<String>::new());
        assert_eq!(registry.deleted(), Vec::<(String, u64)>::new());
    }

    #[tokio::test]
    async fn concurrency_is_limited_by_slots() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1), jit(2)]);
        let mgr = manager(&runtime, &registry, 1);
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(Arc::clone(&mgr).dispatch(rx));

        tx.send(job(1)).unwrap();
        tx.send(job(2)).unwrap();
        until(|| !runtime.started().is_empty()).await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(runtime.started(), ["gh-runner-1"]);

        runtime.finish("gh-runner-1", 0);
        until(|| runtime.started().len() == 2).await;
        assert_eq!(runtime.started(), ["gh-runner-1", "gh-runner-2"]);
    }

    #[tokio::test]
    async fn recovers_running_and_removes_stopped_containers() {
        let labels = |id: &str| {
            HashMap::from([
                (JOB_ID_LABEL.to_owned(), id.to_owned()),
                (REPO_LABEL.to_owned(), "octo/repo".to_owned()),
            ])
        };
        let runtime = Arc::new(MockRuntime {
            existing: vec![
                ContainerInfo {
                    id: "running".into(),
                    labels: labels("1"),
                    running: true,
                },
                ContainerInfo {
                    id: "stopped".into(),
                    labels: labels("2"),
                    running: false,
                },
            ],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);

        let supervisors = mgr.recover_containers().await.unwrap();
        assert_eq!(supervisors.len(), 1);
        assert_eq!(runtime.removed(), ["stopped"]);
        // Le runner repris occupe le seul slot disponible.
        assert_eq!(mgr.slots.available_permits(), 0);

        runtime.finish("running", 0);
        for handle in supervisors {
            handle.await.unwrap();
        }
        assert_eq!(runtime.removed(), ["stopped", "running"]);
        assert_eq!(mgr.slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn ensure_image_pulls_only_when_missing() {
        let registry = MockRegistry::with(vec![]);

        let present = Arc::new(MockRuntime {
            image_present: true,
            ..Default::default()
        });
        manager(&present, &registry, 1)
            .ensure_images()
            .await
            .unwrap();
        assert!(present.pulled.lock().unwrap().is_empty());

        let missing = Arc::new(MockRuntime::default());
        manager(&missing, &registry, 1)
            .ensure_images()
            .await
            .unwrap();
        assert_eq!(*missing.pulled.lock().unwrap(), ["runner:test"]);
    }

    #[tokio::test]
    async fn profile_image_and_labels_are_isolated() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1)]);
        let mut cfg = config(1);
        cfg.runner_images = vec![
            RunnerProfile {
                label: "jit".into(),
                image: "runner:default".into(),
            },
            RunnerProfile {
                label: "jit-rust".into(),
                image: "runner:rust".into(),
            },
        ];
        let profiles = cfg.profiles().unwrap();
        let manager = Arc::new(RunnerManager::new(
            runtime.clone(),
            registry.clone(),
            cfg,
            profiles,
        ));
        manager.ensure_images().await.unwrap();
        assert_eq!(
            *runtime.pulled.lock().unwrap(),
            ["runner:default", "runner:rust"]
        );

        let mut rust_job = job(1);
        rust_job.profile = RunnerProfile {
            label: "jit-rust".into(),
            image: "runner:rust".into(),
        };
        runtime.finish("gh-runner-1", 0);
        manager.run_job(rust_job).await;
        let specs = runtime.started.lock().unwrap();
        assert_eq!(specs[0].image, "runner:rust");
        assert_eq!(specs[0].labels[PROFILE_LABEL], "jit-rust");
        assert_eq!(
            *registry.labels.lock().unwrap(),
            [vec!["self-hosted", "linux", "jit-rust"]]
        );
    }
}
