use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::Utc;
use tokio::{
    sync::{Notify, RwLock, mpsc},
    task::JoinHandle,
};
use tracing::{Instrument, error, info, info_span, warn};

use crate::config::{RunnerConfig, RunnerProfile, parse_refresh_cron};

const MANAGED_LABEL: &str = "io.github.gh-jit-orchestrator.managed";
const JOB_ID_LABEL: &str = "io.github.gh-jit-orchestrator.job-id";
const REPO_LABEL: &str = "io.github.gh-jit-orchestrator.repository";
const PROFILE_LABEL: &str = "io.github.gh-jit-orchestrator.profile";
const IMAGE_LABEL: &str = "io.github.gh-jit-orchestrator.image";
const EXCLUSIVE_LABEL: &str = "io.github.gh-jit-orchestrator.exclusive";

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
    pub work_tmpfs_size: Option<String>,
}

/// Conteneur existant, tel que vu par le runtime.
#[derive(Debug, Clone)]
pub struct ContainerInfo {
    pub id: String,
    pub labels: HashMap<String, String>,
    pub image: Option<String>,
    pub image_id: Option<String>,
    pub running: bool,
}

/// Opérations nécessaires sur le moteur de conteneurs (Docker en production).
pub trait ContainerRuntime: Send + Sync + 'static {
    fn image_exists(&self, image: &str) -> impl Future<Output = Result<bool>> + Send;
    fn image_id(&self, image: &str) -> impl Future<Output = Result<Option<String>>> + Send;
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

#[derive(Default)]
struct AdmissionState {
    active: usize,
    by_profile: HashMap<String, usize>,
    exclusive: usize,
    waiting_exclusive: usize,
}

#[derive(Default)]
struct Admission {
    state: Mutex<AdmissionState>,
    changed: Notify,
}

struct AdmissionPermit {
    admission: Arc<Admission>,
    profile: String,
    exclusive: bool,
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        let mut state = self.admission.state.lock().expect("admission verrouillée");
        state.active -= 1;
        if self.exclusive {
            state.exclusive -= 1;
        }
        let count = state
            .by_profile
            .get_mut(&self.profile)
            .expect("profil actif");
        *count -= 1;
        if *count == 0 {
            state.by_profile.remove(&self.profile);
        }
        drop(state);
        self.admission.changed.notify_waiters();
    }
}

struct ExclusiveWaiter {
    admission: Arc<Admission>,
    waiting: bool,
}

impl Drop for ExclusiveWaiter {
    fn drop(&mut self) {
        if self.waiting {
            let mut state = self.admission.state.lock().expect("admission verrouillée");
            state.waiting_exclusive -= 1;
            drop(state);
            self.admission.changed.notify_waiters();
        }
    }
}

impl Admission {
    fn restore(self: &Arc<Self>, profile: &str, exclusive: bool) -> AdmissionPermit {
        let mut state = self.state.lock().expect("admission verrouillée");
        state.active += 1;
        *state.by_profile.entry(profile.to_owned()).or_default() += 1;
        state.exclusive += usize::from(exclusive);
        AdmissionPermit {
            admission: Arc::clone(self),
            profile: profile.to_owned(),
            exclusive,
        }
    }

    async fn acquire(
        self: &Arc<Self>,
        profile: &RunnerProfile,
        global_limit: u32,
    ) -> AdmissionPermit {
        let mut waiter = if profile.exclusive {
            self.state
                .lock()
                .expect("admission verrouillée")
                .waiting_exclusive += 1;
            Some(ExclusiveWaiter {
                admission: Arc::clone(self),
                waiting: true,
            })
        } else {
            None
        };
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().expect("admission verrouillée");
                let available = if profile.exclusive {
                    state.active == 0
                } else {
                    state.exclusive == 0
                        && state.waiting_exclusive == 0
                        && state.active < global_limit as usize
                        && state.by_profile.get(&profile.label).copied().unwrap_or(0)
                            < profile.max_concurrent.unwrap_or(global_limit) as usize
                };
                if available {
                    if let Some(waiter) = &mut waiter {
                        waiter.waiting = false;
                        state.waiting_exclusive -= 1;
                    }
                    state.active += 1;
                    *state.by_profile.entry(profile.label.clone()).or_default() += 1;
                    state.exclusive += usize::from(profile.exclusive);
                    return AdmissionPermit {
                        admission: Arc::clone(self),
                        profile: profile.label.clone(),
                        exclusive: profile.exclusive,
                    };
                }
            }
            notified.await;
        }
    }
}

/// Cycle de vie des runners éphémères : config JIT, conteneur, supervision et nettoyage.
pub struct RunnerManager<C, R> {
    runtime: C,
    registry: R,
    cfg: RunnerConfig,
    profiles: Vec<RunnerProfile>,
    admission: Arc<Admission>,
    image_locks: HashMap<String, Arc<RwLock<()>>>,
    image_operations: RwLock<()>,
}

impl<C: ContainerRuntime, R: RunnerRegistry> RunnerManager<C, R> {
    pub fn new(runtime: C, registry: R, cfg: RunnerConfig, profiles: Vec<RunnerProfile>) -> Self {
        let image_locks = profiles
            .iter()
            .map(|profile| (profile.image.clone(), Arc::new(RwLock::new(()))))
            .collect();
        Self {
            runtime,
            registry,
            cfg,
            profiles,
            admission: Arc::new(Admission::default()),
            image_locks,
            image_operations: RwLock::new(()),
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

    /// Planifie les pulls en UTC ; les images partagées utilisent le même verrou.
    pub fn spawn_refresh_tasks(self: &Arc<Self>) -> Result<()> {
        let mut scheduled = HashSet::new();
        for profile in &self.profiles {
            let Some(expression) = &profile.refresh_cron else {
                continue;
            };
            if !scheduled.insert((profile.image.clone(), expression.clone())) {
                continue;
            }
            let cron = parse_refresh_cron(expression)?;
            let image = profile.image.clone();
            let this = Arc::clone(self);
            tokio::spawn(async move {
                loop {
                    let next = match cron.find_next_occurrence(&Utc::now(), false) {
                        Ok(next) => next,
                        Err(e) => {
                            error!(
                                image,
                                "Impossible de calculer le prochain rafraîchissement : {e}"
                            );
                            return;
                        }
                    };
                    loop {
                        let remaining = next.signed_duration_since(Utc::now());
                        if remaining <= chrono::Duration::zero() {
                            break;
                        }
                        let Ok(sleep) = remaining.to_std() else {
                            error!(image, "Durée du prochain rafraîchissement invalide");
                            return;
                        };
                        tokio::time::sleep(sleep.min(Duration::from_secs(60))).await;
                    }
                    if let Err(e) = this.refresh_image_when_idle(&image).await {
                        error!(image, "Rafraîchissement de l'image échoué : {e:#}");
                    }
                }
            });
        }
        Ok(())
    }

    async fn refresh_image_when_idle(&self, image: &str) -> Result<()> {
        let image_lock = self
            .image_locks
            .get(image)
            .context("Image non configurée")?;
        info!(
            image,
            "Rafraîchissement planifié : attente de la fin des runners"
        );
        let _guard = image_lock.write().await;
        loop {
            let admission = self.image_operations.write().await;
            let image_id = self.runtime.image_id(image).await?;
            let containers = self.runtime.list_containers(MANAGED_LABEL).await?;
            let busy = containers.iter().any(|container| {
                if !container.running {
                    return false;
                }
                let reference = container
                    .labels
                    .get(IMAGE_LABEL)
                    .or(container.image.as_ref());
                reference.is_none()
                    || container.image_id.is_none()
                    || reference.is_some_and(|reference| reference == image)
                    || image_id
                        .as_ref()
                        .is_some_and(|id| container.image_id.as_ref() == Some(id))
            });
            if !busy {
                info!(image, "Téléchargement de la dernière image");
                self.runtime.pull_image(image).await?;
                info!(image, "Image mise à jour");
                return Ok(());
            }
            drop(admission);
            warn!(
                image,
                "Un runner existant utilise encore l'image ; nouvelle vérification dans 10 secondes"
            );
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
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
                let profile = container.labels.get(PROFILE_LABEL).and_then(|label| {
                    self.profiles
                        .iter()
                        .find(|profile| profile.label.eq_ignore_ascii_case(label))
                });
                let saved_exclusive = match container
                    .labels
                    .get(EXCLUSIVE_LABEL)
                    .map(String::as_str)
                {
                    Some("true") => true,
                    Some("false") | None => false,
                    Some(value) => {
                        span.in_scope(|| warn!(container = %id, value, "Indicateur d'exclusivité inconnu, reprise exclusive"));
                        true
                    }
                };
                let exclusive = profile.is_none_or(|profile| profile.exclusive) || saved_exclusive;
                let profile_name = profile.map_or("", |profile| profile.label.as_str());
                if profile.is_none() {
                    span.in_scope(
                        || warn!(container = %id, "Profil du runner inconnu, reprise exclusive"),
                    );
                }
                let permit = self.admission.restore(profile_name, exclusive);
                let reference = container
                    .labels
                    .get(IMAGE_LABEL)
                    .or(container.image.as_ref());
                let locks: Vec<_> = match reference.and_then(|image| self.image_locks.get(image)) {
                    Some(lock) => vec![Arc::clone(lock)],
                    None => self.image_locks.values().cloned().collect(),
                };
                let mut image_guards = Vec::with_capacity(locks.len());
                for lock in locks {
                    image_guards.push(lock.read_owned().await);
                }
                let this = Arc::clone(self);
                supervisors.push(tokio::spawn(
                    async move {
                        let _permit = permit;
                        let _image_guards = image_guards;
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
            let Some(image_lock) = self.image_locks.get(&job.profile.image) else {
                error!(image = %job.profile.image, "Image du job absente de la configuration");
                return;
            };
            let (_permit, _image_guard) = loop {
                let permit = self
                    .admission
                    .acquire(&job.profile, self.cfg.max_concurrent_runners)
                    .await;
                match Arc::clone(image_lock).try_read_owned() {
                    Ok(guard) => break (permit, guard),
                    Err(_) if job.profile.exclusive => {
                        let guard = Arc::clone(image_lock).read_owned().await;
                        break (permit, guard);
                    }
                    Err(_) => {
                        drop(permit);
                        drop(Arc::clone(image_lock).read_owned().await);
                    }
                }
            };
            if let Err(e) = self.execute(&job).await {
                error!("{e:#}");
            }
        }
        .instrument(span)
        .await;
    }

    async fn execute(&self, job: &QueuedJob) -> Result<()> {
        let admission = self.image_operations.read().await;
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
            self.remove_container_until_gone(&spec.name).await;
            self.discard_runner(&job.repo, jit.runner_id).await;
            return Err(e);
        }
        drop(admission);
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
                (IMAGE_LABEL.into(), job.profile.image.clone()),
                (EXCLUSIVE_LABEL.into(), job.profile.exclusive.to_string()),
            ]),
            memory_bytes: self.cfg.profile_memory_bytes(&job.profile),
            work_tmpfs_size: self
                .cfg
                .profile_work_tmpfs_size(&job.profile)
                .map(str::to_owned),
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
        self.remove_container_until_gone(container).await;
        outcome
    }

    async fn remove_container(&self, container: &str) -> bool {
        match self.runtime.remove(container).await {
            Ok(true) => {
                info!(container, "Conteneur supprimé");
                true
            }
            Ok(false) => true,
            Err(e) => {
                warn!(container, "{e:#}");
                false
            }
        }
    }

    async fn remove_container_until_gone(&self, container: &str) {
        while !self.remove_container(container).await {
            warn!(
                container,
                "La place du runner reste occupée ; nouvelle tentative de suppression dans 10 secondes"
            );
            tokio::time::sleep(Duration::from_secs(10)).await;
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
    use tokio::sync::{Notify, Semaphore};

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
        pull_gate: Option<Arc<Semaphore>>,
        fail_pull: bool,
        image_ids: HashMap<String, String>,
        listed: Mutex<usize>,
        fail_removals: Mutex<usize>,
        remove_attempts: Mutex<usize>,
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
        async fn image_id(&self, image: &str) -> Result<Option<String>> {
            Ok(Some(
                self.image_ids
                    .get(image)
                    .cloned()
                    .unwrap_or_else(|| image.into()),
            ))
        }
        async fn pull_image(&self, image: &str) -> Result<()> {
            self.pulled.lock().unwrap().push(image.into());
            if let Some(gate) = &self.pull_gate {
                gate.acquire().await.unwrap().forget();
            }
            if self.fail_pull {
                anyhow::bail!("échec du pull simulé");
            }
            Ok(())
        }
        async fn list_containers(&self, label: &str) -> Result<Vec<ContainerInfo>> {
            assert_eq!(label, MANAGED_LABEL);
            *self.listed.lock().unwrap() += 1;
            let removed = self.removed.lock().unwrap();
            Ok(self
                .existing
                .iter()
                .filter(|c| !removed.contains(&c.id))
                .cloned()
                .collect())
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
            *self.remove_attempts.lock().unwrap() += 1;
            let mut failures = self.fail_removals.lock().unwrap();
            if *failures > 0 {
                *failures -= 1;
                return Err(anyhow!("suppression simulée impossible"));
            }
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
                ..Default::default()
            },
        }
    }

    fn config(max_concurrent_runners: u32) -> RunnerConfig {
        RunnerConfig {
            max_concurrent_runners,
            runner_images: vec![RunnerProfile {
                label: "jit".into(),
                image: "runner:test".into(),
                ..Default::default()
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
    async fn zero_work_tmpfs_size_disables_mount_for_runner() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1)]);
        let mut cfg = config(1);
        cfg.runner_work_tmpfs_size = "0".into();
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(runtime.clone(), registry, cfg, profiles));
        runtime.finish("gh-runner-1", 0);
        mgr.run_job(job(1)).await;
        assert_eq!(runtime.started.lock().unwrap()[0].work_tmpfs_size, None);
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
                    image: Some("runner:test".into()),
                    image_id: Some("runner:test".into()),
                    running: true,
                },
                ContainerInfo {
                    id: "stopped".into(),
                    labels: labels("2"),
                    image: Some("runner:test".into()),
                    image_id: Some("runner:test".into()),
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
        assert_eq!(mgr.admission.state.lock().unwrap().active, 1);

        runtime.finish("running", 0);
        for handle in supervisors {
            handle.await.unwrap();
        }
        assert_eq!(runtime.removed(), ["stopped", "running"]);
        assert_eq!(mgr.admission.state.lock().unwrap().active, 0);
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
                ..Default::default()
            },
            RunnerProfile {
                label: "jit-rust".into(),
                image: "runner:rust".into(),
                aliases: vec!["rust-build".into()],
                ..Default::default()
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
            aliases: vec!["rust-build".into()],
            ..Default::default()
        };
        runtime.finish("gh-runner-1", 0);
        manager.run_job(rust_job).await;
        let specs = runtime.started.lock().unwrap();
        assert_eq!(specs[0].image, "runner:rust");
        assert_eq!(specs[0].labels[PROFILE_LABEL], "jit-rust");
        assert_eq!(
            *registry.labels.lock().unwrap(),
            [vec!["self-hosted", "linux", "jit-rust", "rust-build"]]
        );
    }

    #[tokio::test]
    async fn refresh_waits_for_running_jobs_and_blocks_new_jobs_until_pull_finishes() {
        let gate = Arc::new(Semaphore::new(0));
        let runtime = Arc::new(MockRuntime {
            pull_gate: Some(gate.clone()),
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1), jit(2)]);
        let mgr = manager(&runtime, &registry, 2);

        let first = tokio::spawn(Arc::clone(&mgr).run_job(job(1)));
        until(|| runtime.started().len() == 1).await;
        let refreshing = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move { mgr.refresh_image_when_idle("runner:test").await })
        };
        until(|| mgr.image_locks["runner:test"].try_read().is_err()).await;
        let second = tokio::spawn(Arc::clone(&mgr).run_job(job(2)));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(runtime.pulled.lock().unwrap().is_empty());
        assert_eq!(runtime.started(), ["gh-runner-1"]);

        runtime.finish("gh-runner-1", 0);
        first.await.unwrap();
        until(|| !runtime.pulled.lock().unwrap().is_empty()).await;
        assert_eq!(runtime.started(), ["gh-runner-1"]);
        gate.add_permits(1);
        refreshing.await.unwrap().unwrap();
        until(|| runtime.started().len() == 2).await;
        runtime.finish("gh-runner-2", 0);
        second.await.unwrap();
    }

    #[tokio::test]
    async fn refresh_waits_for_recovered_runner() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "recovered".into(),
                labels: HashMap::new(),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: true,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        let supervisors = mgr.recover_containers().await.unwrap();
        let refreshing = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move { mgr.refresh_image_when_idle("runner:test").await })
        };
        until(|| mgr.image_locks["runner:test"].try_read().is_err()).await;
        assert!(runtime.pulled.lock().unwrap().is_empty());
        runtime.finish("recovered", 0);
        for supervisor in supervisors {
            supervisor.await.unwrap();
        }
        refreshing.await.unwrap().unwrap();
        assert_eq!(*runtime.pulled.lock().unwrap(), ["runner:test"]);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_waits_for_same_image_under_another_tag() {
        let runtime = Arc::new(MockRuntime {
            image_ids: HashMap::from([("runner:test".into(), "sha256:same".into())]),
            existing: vec![ContainerInfo {
                id: "other-tag".into(),
                labels: HashMap::new(),
                image: Some("runner:other".into()),
                image_id: Some("sha256:same".into()),
                running: true,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        let mut cfg = config(1);
        cfg.runner_images.push(RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(runtime.clone(), registry, cfg, profiles));
        let supervisors = mgr.recover_containers().await.unwrap();
        let refreshing = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move { mgr.refresh_image_when_idle("runner:test").await })
        };
        until(|| *runtime.listed.lock().unwrap() >= 2).await;
        assert!(runtime.pulled.lock().unwrap().is_empty());
        runtime.finish("other-tag", 0);
        for supervisor in supervisors {
            supervisor.await.unwrap();
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        refreshing.await.unwrap().unwrap();
        assert_eq!(*runtime.pulled.lock().unwrap(), ["runner:test"]);
    }

    #[tokio::test]
    async fn waiting_refresh_does_not_consume_slots_for_other_images() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1), jit(2), jit(3)]);
        let mut cfg = config(2);
        cfg.runner_images.push(RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(runtime.clone(), registry, cfg, profiles));
        let first = tokio::spawn(Arc::clone(&mgr).run_job(job(1)));
        until(|| runtime.started().len() == 1).await;
        let refreshing = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move { mgr.refresh_image_when_idle("runner:test").await })
        };
        until(|| mgr.image_locks["runner:test"].try_read().is_err()).await;
        let second = tokio::spawn(Arc::clone(&mgr).run_job(job(2)));
        let mut other = job(3);
        other.profile = RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        };
        let third = tokio::spawn(Arc::clone(&mgr).run_job(other));
        until(|| runtime.started().len() == 2).await;
        assert!(runtime.started().contains(&"gh-runner-3".to_owned()));
        runtime.finish("gh-runner-3", 0);
        third.await.unwrap();
        runtime.finish("gh-runner-1", 0);
        first.await.unwrap();
        refreshing.await.unwrap().unwrap();
        until(|| runtime.started().len() == 3).await;
        runtime.finish("gh-runner-2", 0);
        second.await.unwrap();
    }

    #[tokio::test]
    async fn failed_refresh_releases_lock_for_jobs() {
        let runtime = Arc::new(MockRuntime {
            fail_pull: true,
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1)]);
        let mgr = manager(&runtime, &registry, 1);
        assert!(mgr.refresh_image_when_idle("runner:test").await.is_err());
        runtime.finish("gh-runner-1", 0);
        mgr.run_job(job(1)).await;
        assert_eq!(runtime.started(), ["gh-runner-1"]);
    }

    #[tokio::test]
    async fn another_tag_cannot_start_during_pull() {
        let gate = Arc::new(Semaphore::new(0));
        let runtime = Arc::new(MockRuntime {
            pull_gate: Some(Arc::clone(&gate)),
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1)]);
        let mut cfg = config(1);
        cfg.runner_images.push(RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(
            runtime.clone(),
            registry.clone(),
            cfg,
            profiles,
        ));
        let refreshing = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move { mgr.refresh_image_when_idle("runner:test").await })
        };
        until(|| !runtime.pulled.lock().unwrap().is_empty()).await;
        let mut other = job(1);
        other.profile = RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        };
        let runner = tokio::spawn(Arc::clone(&mgr).run_job(other));
        until(|| mgr.admission.state.lock().unwrap().active == 1).await;
        assert!(registry.labels.lock().unwrap().is_empty());
        gate.add_permits(1);
        refreshing.await.unwrap().unwrap();
        until(|| runtime.started().len() == 1).await;
        runtime.finish("gh-runner-1", 0);
        runner.await.unwrap();
    }

    #[tokio::test]
    async fn profile_limit_does_not_block_other_profiles() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1), jit(2), jit(3)]);
        let mut cfg = config(2);
        cfg.runner_images[0].max_concurrent = Some(1);
        cfg.runner_images[0].memory_mb = Some(1024);
        cfg.runner_images[0].work_tmpfs_size = Some("0".into());
        cfg.runner_images.push(RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(
            runtime.clone(),
            registry,
            cfg,
            profiles.clone(),
        ));
        let mut first_job = job(1);
        first_job.profile = profiles[0].clone();
        let mut second_job = job(2);
        second_job.profile = profiles[0].clone();
        let mut other_job = job(3);
        other_job.profile = profiles[1].clone();
        let first = tokio::spawn(Arc::clone(&mgr).run_job(first_job));
        until(|| runtime.started().len() == 1).await;
        let second = tokio::spawn(Arc::clone(&mgr).run_job(second_job));
        let other = tokio::spawn(Arc::clone(&mgr).run_job(other_job));
        until(|| runtime.started().len() == 2).await;
        assert_eq!(runtime.started(), ["gh-runner-1", "gh-runner-3"]);
        {
            let specs = runtime.started.lock().unwrap();
            assert_eq!(specs[0].memory_bytes, 1024 * 1024 * 1024);
            assert_eq!(specs[0].work_tmpfs_size, None);
            assert_eq!(specs[1].memory_bytes, 512 * 1024 * 1024);
            assert_eq!(specs[1].work_tmpfs_size.as_deref(), Some("1G"));
        }
        runtime.finish("gh-runner-1", 0);
        first.await.unwrap();
        until(|| runtime.started().len() == 3).await;
        runtime.finish("gh-runner-2", 0);
        runtime.finish("gh-runner-3", 0);
        second.await.unwrap();
        other.await.unwrap();
    }

    #[tokio::test]
    async fn exclusive_job_waits_and_prevents_new_jobs() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1), jit(2), jit(3)]);
        let mut cfg = config(3);
        cfg.runner_images.push(RunnerProfile {
            label: "heavy".into(),
            image: "runner:heavy".into(),
            exclusive: true,
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(
            runtime.clone(),
            registry,
            cfg,
            profiles.clone(),
        ));
        let first = tokio::spawn(Arc::clone(&mgr).run_job(job(1)));
        until(|| runtime.started().len() == 1).await;
        let mut heavy_job = job(2);
        heavy_job.profile = profiles[1].clone();
        let heavy = tokio::spawn(Arc::clone(&mgr).run_job(heavy_job));
        until(|| mgr.admission.state.lock().unwrap().waiting_exclusive == 1).await;
        let other = tokio::spawn(Arc::clone(&mgr).run_job(job(3)));
        tokio::task::yield_now().await;
        assert_eq!(runtime.started(), ["gh-runner-1"]);
        runtime.finish("gh-runner-1", 0);
        first.await.unwrap();
        until(|| runtime.started().len() == 2).await;
        assert_eq!(runtime.started(), ["gh-runner-1", "gh-runner-2"]);
        assert_eq!(
            runtime.started.lock().unwrap()[1].labels[EXCLUSIVE_LABEL],
            "true"
        );
        runtime.finish("gh-runner-2", 0);
        heavy.await.unwrap();
        until(|| runtime.started().len() == 3).await;
        runtime.finish("gh-runner-3", 0);
        other.await.unwrap();
    }

    #[tokio::test]
    async fn cancelling_waiting_exclusive_releases_the_barrier() {
        let admission = Arc::new(Admission::default());
        let normal = job(1).profile;
        let active = admission.acquire(&normal, 2).await;
        let heavy = RunnerProfile {
            exclusive: true,
            ..normal.clone()
        };
        let waiting = {
            let admission = Arc::clone(&admission);
            tokio::spawn(async move { admission.acquire(&heavy, 2).await })
        };
        until(|| admission.state.lock().unwrap().waiting_exclusive == 1).await;
        waiting.abort();
        assert!(matches!(waiting.await, Err(e) if e.is_cancelled()));
        let second = admission.acquire(&normal, 2).await;
        drop((active, second));
    }

    #[tokio::test]
    async fn recovered_runners_over_global_limit_are_all_counted() {
        let existing = ["old-1", "old-2"]
            .into_iter()
            .map(|id| ContainerInfo {
                id: id.into(),
                labels: HashMap::from([(PROFILE_LABEL.into(), "jit".into())]),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: true,
            })
            .collect();
        let runtime = Arc::new(MockRuntime {
            existing,
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1)]);
        let mgr = manager(&runtime, &registry, 1);
        let supervisors = mgr.recover_containers().await.unwrap();
        assert_eq!(mgr.admission.state.lock().unwrap().active, 2);
        let runner = tokio::spawn(Arc::clone(&mgr).run_job(job(1)));
        runtime.finish("old-1", 0);
        until(|| mgr.admission.state.lock().unwrap().active == 1).await;
        assert!(runtime.started().is_empty());
        runtime.finish("old-2", 0);
        for supervisor in supervisors {
            supervisor.await.unwrap();
        }
        until(|| runtime.started().len() == 1).await;
        runtime.finish("gh-runner-1", 0);
        runner.await.unwrap();
    }

    #[tokio::test]
    async fn recovered_runner_counts_towards_profile_limit() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "old".into(),
                labels: HashMap::from([(PROFILE_LABEL.into(), "jit".into())]),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: true,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1), jit(2)]);
        let mut cfg = config(2);
        cfg.runner_images[0].max_concurrent = Some(1);
        cfg.runner_images.push(RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(
            runtime.clone(),
            registry,
            cfg,
            profiles.clone(),
        ));
        let supervisors = mgr.recover_containers().await.unwrap();
        let mut same_job = job(1);
        same_job.profile = profiles[0].clone();
        let mut other_job = job(2);
        other_job.profile = profiles[1].clone();
        let same = tokio::spawn(Arc::clone(&mgr).run_job(same_job));
        let other = tokio::spawn(Arc::clone(&mgr).run_job(other_job));
        until(|| runtime.started().len() == 1).await;
        assert_eq!(runtime.started(), ["gh-runner-2"]);
        runtime.finish("old", 0);
        for supervisor in supervisors {
            supervisor.await.unwrap();
        }
        until(|| runtime.started().len() == 2).await;
        runtime.finish("gh-runner-1", 0);
        runtime.finish("gh-runner-2", 0);
        same.await.unwrap();
        other.await.unwrap();
    }

    #[tokio::test]
    async fn recovered_exclusive_runner_blocks_other_profiles_after_config_change() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "exclusive-old".into(),
                labels: HashMap::from([
                    (PROFILE_LABEL.into(), "jit".into()),
                    (EXCLUSIVE_LABEL.into(), "true".into()),
                ]),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: true,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1)]);
        let mgr = manager(&runtime, &registry, 2);
        let supervisors = mgr.recover_containers().await.unwrap();
        let runner = tokio::spawn(Arc::clone(&mgr).run_job(job(1)));
        tokio::task::yield_now().await;
        assert!(runtime.started().is_empty());
        runtime.finish("exclusive-old", 0);
        for supervisor in supervisors {
            supervisor.await.unwrap();
        }
        until(|| runtime.started().len() == 1).await;
        runtime.finish("gh-runner-1", 0);
        runner.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn failed_removal_keeps_capacity_occupied_until_retry() {
        let runtime = Arc::new(MockRuntime {
            fail_removals: Mutex::new(1),
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(1), jit(2)]);
        let mut cfg = config(3);
        cfg.runner_images[0].exclusive = true;
        cfg.runner_images.push(RunnerProfile {
            label: "other".into(),
            image: "runner:other".into(),
            ..Default::default()
        });
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(
            runtime.clone(),
            registry,
            cfg,
            profiles.clone(),
        ));
        let mut first_job = job(1);
        first_job.profile = profiles[0].clone();
        let first = tokio::spawn(Arc::clone(&mgr).run_job(first_job));
        until(|| runtime.started().len() == 1).await;
        runtime.finish("gh-runner-1", 0);
        until(|| *runtime.remove_attempts.lock().unwrap() == 1).await;
        let mut second_job = job(2);
        second_job.profile = profiles[1].clone();
        let second = tokio::spawn(Arc::clone(&mgr).run_job(second_job));
        tokio::task::yield_now().await;
        assert_eq!(runtime.started(), ["gh-runner-1"]);
        tokio::time::advance(Duration::from_secs(10)).await;
        first.await.unwrap();
        until(|| runtime.started().len() == 2).await;
        runtime.finish("gh-runner-2", 0);
        second.await.unwrap();
    }
}
