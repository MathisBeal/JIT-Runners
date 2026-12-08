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

use crate::{
    config::{RunnerConfig, RunnerProfile, parse_refresh_cron},
    queue::JobStore,
};

const MANAGED_LABEL: &str = "io.github.yeet-runner.managed";
const JOB_ID_LABEL: &str = "io.github.yeet-runner.job-id";
const REPO_LABEL: &str = "io.github.yeet-runner.repository";
const PROFILE_LABEL: &str = "io.github.yeet-runner.profile";
const IMAGE_LABEL: &str = "io.github.yeet-runner.image";
const EXCLUSIVE_LABEL: &str = "io.github.yeet-runner.exclusive";
const RUNNER_ID_LABEL: &str = "io.github.yeet-runner.runner-id";
const DEADLINE_LABEL: &str = "io.github.yeet-runner.deadline";
const ATTEMPT_LABEL: &str = "io.github.yeet-runner.attempt";
const UNCERTAIN_RETENTION_SECONDS: i64 = 30 * 24 * 60 * 60;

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

#[derive(Debug, PartialEq, Eq)]
pub enum JobStatus {
    Queued,
    InProgress,
    Completed,
    Other,
}

pub struct JobDetails {
    pub status: JobStatus,
    pub labels: Vec<String>,
}

pub struct RegisteredRunner {
    pub id: u64,
    pub available: bool,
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

pub struct ContainerStartError {
    pub error: anyhow::Error,
    pub created_id: Option<String>,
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
    fn create_and_start(
        &self,
        spec: &ContainerSpec,
    ) -> impl Future<Output = Result<String, ContainerStartError>> + Send;
    /// Attend la fin du conteneur et retourne son code de sortie.
    fn wait(&self, name: &str) -> impl Future<Output = Result<i64>> + Send;
    /// Supprime le conteneur (de force). Retourne `false` s'il n'existait pas.
    fn remove(&self, name: &str) -> impl Future<Output = Result<bool>> + Send;
}

/// Opérations nécessaires sur l'API GitHub des runners.
pub trait RunnerRegistry: Send + Sync + 'static {
    fn job_status(
        &self,
        repo: &str,
        job_id: u64,
    ) -> impl Future<Output = Result<JobDetails>> + Send;
    fn find_runner(
        &self,
        repo: &str,
        name: &str,
    ) -> impl Future<Output = Result<Option<RegisteredRunner>>> + Send;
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

struct ActiveJob {
    active: Arc<Mutex<HashSet<(String, u64)>>>,
    key: (String, u64),
}

struct SupervisionGuard {
    supervised: Arc<Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for SupervisionGuard {
    fn drop(&mut self) {
        self.supervised
            .lock()
            .expect("supervision verrouillée")
            .remove(&self.id);
    }
}

impl Drop for ActiveJob {
    fn drop(&mut self) {
        self.active
            .lock()
            .expect("jobs verrouillés")
            .remove(&self.key);
    }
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
    recovery_operations: RwLock<()>,
    supervised: Arc<Mutex<HashSet<String>>>,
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
            recovery_operations: RwLock::new(()),
            supervised: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    async fn wait_until_finished(&self, store: &JobStore, repo: &str, job_id: u64) -> Result<()> {
        let mut next_check = tokio::time::Instant::now();
        loop {
            if store
                .get(repo, job_id)?
                .context("Job absent de la base")?
                .finished
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= next_check {
                match self.registry.job_status(repo, job_id).await?.status {
                    JobStatus::InProgress | JobStatus::Completed => {
                        store.finish(repo, job_id)?;
                        return Ok(());
                    }
                    JobStatus::Queued | JobStatus::Other => {}
                }
                next_check = tokio::time::Instant::now() + Duration::from_secs(10);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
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
    #[cfg(test)]
    pub async fn recover_containers(self: &Arc<Self>) -> Result<Vec<JoinHandle<()>>> {
        self.recover_containers_with_store(None).await
    }

    pub async fn recover_containers_with_store(
        self: &Arc<Self>,
        store: Option<&JobStore>,
    ) -> Result<Vec<JoinHandle<()>>> {
        let _recovery = self.recovery_operations.write().await;
        let mut supervisors = Vec::new();
        for container in self.runtime.list_containers(MANAGED_LABEL).await? {
            if !self
                .supervised
                .lock()
                .expect("supervision verrouillée")
                .insert(container.id.clone())
            {
                continue;
            }
            let supervision = SupervisionGuard {
                supervised: Arc::clone(&self.supervised),
                id: container.id.clone(),
            };
            let label = |key| container.labels.get(key).cloned().unwrap_or_default();
            let span = info_span!(
                "job",
                job_id = label(JOB_ID_LABEL),
                repo = label(REPO_LABEL),
                profile = label(PROFILE_LABEL)
            );
            let id = container.id;
            let repo = container.labels.get(REPO_LABEL).cloned();
            let runner_id = container
                .labels
                .get(RUNNER_ID_LABEL)
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|id| *id != 0);
            let remaining = container
                .labels
                .get(DEADLINE_LABEL)
                .and_then(|value| value.parse::<i64>().ok())
                .and_then(chrono::DateTime::from_timestamp_secs)
                .map(|deadline| {
                    deadline
                        .signed_duration_since(Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO)
                })
                .unwrap_or_else(|| {
                    span.in_scope(|| warn!(container = %id, "Échéance absente ou invalide : reprise avec le timeout configuré"));
                    self.cfg.timeout()
                });
            if repo.as_ref().is_none_or(String::is_empty) || runner_id.is_none() {
                span.in_scope(|| warn!(container = %id, "Métadonnées GitHub absentes ou invalides : désenregistrement automatique impossible"));
            }
            if let (Some(store), Some(repo), Some(runner_id)) = (store, &repo, runner_id) {
                store
                    .remember_cleanup(repo, runner_id)
                    .context("Impossible de sauvegarder le nettoyage du runner repris")?;
            }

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
                    if let Ok(guard) = lock.try_read_owned() {
                        image_guards.push(guard);
                    }
                }
                let this = Arc::clone(self);
                supervisors.push(tokio::spawn(
                    async move {
                        let _supervision = supervision;
                        let _permit = permit;
                        let _image_guards = image_guards;
                        if let Err(e) = this.supervise(&id, remaining).await {
                            error!("{e:#}");
                        }
                        if let (Some(repo), Some(runner_id)) = (repo, runner_id) {
                            this.discard_runner(&repo, runner_id).await;
                        }
                    }
                    .instrument(span),
                ));
            } else {
                span.in_scope(|| info!(container = %id, "Suppression d'un runner terminé"));
                self.remove_container_until_gone(&id).instrument(span).await;
                if let (Some(repo), Some(runner_id)) = (repo, runner_id) {
                    self.discard_runner(&repo, runner_id).await;
                }
                drop(supervision);
            }
        }
        Ok(supervisors)
    }

    /// Consomme la file des jobs et lance un runner pour chacun.
    #[cfg(test)]
    pub async fn dispatch(self: Arc<Self>, mut jobs: mpsc::UnboundedReceiver<QueuedJob>) {
        while let Some(job) = jobs.recv().await {
            tokio::spawn(Arc::clone(&self).run_job(job));
        }
    }

    pub async fn dispatch_persistent(
        self: Arc<Self>,
        mut jobs: mpsc::UnboundedReceiver<QueuedJob>,
        store: Arc<JobStore>,
    ) {
        let active = Arc::new(Mutex::new(HashSet::new()));
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        let mut maintenance = tokio::spawn(Arc::clone(&self).maintain_store(Arc::clone(&store)));
        loop {
            tokio::select! {
                job = jobs.recv() => {
                    if job.is_none() { return; }
                }
                _ = interval.tick() => {}
                result = &mut maintenance => {
                    error!("Tâche de maintenance de la file arrêtée : {result:?}");
                    return;
                }
            }
            let pending = match store.pending() {
                Ok(pending) => pending,
                Err(e) => {
                    error!("Lecture de la file SQLite impossible : {e:#}");
                    continue;
                }
            };
            for entry in pending {
                let key = (entry.repo.clone(), entry.job_id);
                if !active.lock().expect("jobs verrouillés").insert(key.clone()) {
                    continue;
                }
                let this = Arc::clone(&self);
                let store = Arc::clone(&store);
                let active = Arc::clone(&active);
                tokio::spawn(async move {
                    let _guard = ActiveJob { active, key };
                    this.process_stored_job(&store, &entry.repo, entry.job_id)
                        .await;
                });
            }
        }
    }

    async fn maintain_store(self: Arc<Self>, store: Arc<JobStore>) {
        let mut cleanup = tokio::time::interval(Duration::from_secs(10));
        let mut uncertain = tokio::time::interval(Duration::from_secs(5 * 60));
        let mut purge = tokio::time::interval(Duration::from_secs(24 * 60 * 60));
        cleanup.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        uncertain.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        purge.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cleanup.tick() => {
                    if let Err(e) = self.cleanup_recovered(&store).await {
                        warn!("Nettoyage des runners repris différé : {e:#}");
                    }
                }
                _ = uncertain.tick() => {
                    if let Err(e) = self.cleanup_uncertain(&store).await {
                        warn!("Recherche des créations incertaines différée : {e:#}");
                    }
                }
                _ = purge.tick() => {
                    match store.purge_finished(Utc::now().timestamp() - 30 * 24 * 60 * 60) {
                        Ok(0) => {}
                        Ok(count) => info!(count, "Anciens jobs terminés supprimés"),
                        Err(e) => warn!("Purge de la file impossible : {e:#}"),
                    }
                }
            }
        }
    }

    async fn cleanup_uncertain(self: &Arc<Self>, store: &JobStore) -> Result<()> {
        let attempts = store.uncertain_attempts()?;
        if attempts.is_empty() {
            return Ok(());
        }
        let containers = self.runtime.list_containers(MANAGED_LABEL).await?;
        for attempt in attempts {
            let now = Utc::now().timestamp();
            let age = now.saturating_sub(attempt.archived_at);
            let interval = if age < 60 * 60 {
                5 * 60
            } else if age < 24 * 60 * 60 {
                60 * 60
            } else {
                24 * 60 * 60
            };
            if attempt
                .last_checked
                .is_some_and(|last| now.saturating_sub(last) < interval)
            {
                continue;
            }
            let matching_container = containers.iter().any(|container| {
                container.labels.get(REPO_LABEL) == Some(&attempt.repo)
                    && container.labels.get(JOB_ID_LABEL) == Some(&attempt.job_id.to_string())
                    && (container.labels.get(ATTEMPT_LABEL) == Some(&attempt.runner_name)
                        || attempt.runner_id.is_some_and(|id| {
                            container.labels.get(RUNNER_ID_LABEL) == Some(&id.to_string())
                        }))
            });
            if matching_container {
                warn!(repo = %attempt.repo, job_id = attempt.job_id, runner = %attempt.runner_name,
                    "Conteneur d'une tentative incertaine retrouvé ; reprise de sa supervision");
                drop(self.recover_containers_with_store(Some(store)).await?);
                store.checked_uncertain(&attempt.repo, &attempt.runner_name, now)?;
                continue;
            }
            let runner = match self
                .registry
                .find_runner(&attempt.repo, &attempt.runner_name)
                .await
            {
                Ok(runner) => runner,
                Err(e) => {
                    warn!(repo = %attempt.repo, runner = %attempt.runner_name,
                        "Recherche d'une tentative incertaine échouée : {e:#}");
                    continue;
                }
            };
            match runner {
                Some(runner) if runner.available => {
                    warn!(repo = %attempt.repo, job_id = attempt.job_id, runner_id = runner.id,
                        "Runner d'une tentative incertaine retrouvé ; désenregistrement");
                    if let Err(e) = self.registry.delete_runner(&attempt.repo, runner.id).await {
                        warn!(repo = %attempt.repo, runner_id = runner.id,
                            "Désenregistrement différé : {e:#}");
                        continue;
                    }
                }
                Some(runner) => {
                    warn!(repo = %attempt.repo, job_id = attempt.job_id, runner_id = runner.id,
                    "Runner d'une tentative incertaine actif ; nettoyage différé")
                }
                None if age >= UNCERTAIN_RETENTION_SECONDS => {
                    warn!(repo = %attempt.repo, job_id = attempt.job_id, runner = %attempt.runner_name,
                        "Fin de surveillance d'une tentative incertaine après 30 jours");
                    if let Err(e) = store.clear_uncertain(&attempt.repo, &attempt.runner_name) {
                        warn!(repo = %attempt.repo, runner = %attempt.runner_name,
                            "Purge d'une tentative incertaine échouée : {e:#}");
                    }
                    continue;
                }
                None => {}
            }
            store.checked_uncertain(&attempt.repo, &attempt.runner_name, now)?;
        }
        Ok(())
    }

    async fn cleanup_recovered(&self, store: &JobStore) -> Result<()> {
        let cleanups = store.cleanups()?;
        if cleanups.is_empty() {
            return Ok(());
        }
        let containers = self.runtime.list_containers(MANAGED_LABEL).await?;
        for (repo, runner_id) in cleanups {
            if containers.iter().any(|container| {
                container.labels.get(REPO_LABEL) == Some(&repo)
                    && container.labels.get(RUNNER_ID_LABEL) == Some(&runner_id.to_string())
            }) {
                continue;
            }
            match self.registry.delete_runner(&repo, runner_id).await {
                Ok(()) => store.clear_cleanup(&repo, runner_id)?,
                Err(e) => warn!(repo, runner_id, "Désenregistrement différé : {e:#}"),
            }
        }
        Ok(())
    }

    async fn process_stored_job(self: &Arc<Self>, store: &JobStore, repo: &str, job_id: u64) {
        let span = info_span!("job", job_id, repo);
        async {
            loop {
                match self.process_stored_job_once(store, repo, job_id).await {
                    Ok(true) => return,
                    Ok(false) => {}
                    Err(e) => warn!("Job en attente d'une nouvelle tentative : {e:#}"),
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
        .instrument(span)
        .await;
    }

    async fn process_stored_job_once(
        self: &Arc<Self>,
        store: &JobStore,
        repo: &str,
        job_id: u64,
    ) -> Result<bool> {
        let entry = store.get(repo, job_id)?.context("Job absent de la base")?;
        let containers = self.runtime.list_containers(MANAGED_LABEL).await?;
        if containers.iter().any(|container| {
            container
                .labels
                .get(REPO_LABEL)
                .is_some_and(|value| value == repo)
                && container
                    .labels
                    .get(JOB_ID_LABEL)
                    .is_some_and(|value| value == &job_id.to_string())
        }) {
            drop(self.recover_containers_with_store(Some(store)).await?);
            if entry.container_since.is_some()
                && entry.runner_id.is_some_and(|runner_id| {
                    containers.iter().any(|container| {
                        container
                            .labels
                            .get(REPO_LABEL)
                            .is_some_and(|value| value == repo)
                            && container
                                .labels
                                .get(JOB_ID_LABEL)
                                .is_some_and(|value| value == &job_id.to_string())
                            && container
                                .labels
                                .get(RUNNER_ID_LABEL)
                                .is_some_and(|value| value == &runner_id.to_string())
                    })
                })
            {
                store.set_container_since(repo, job_id, None)?;
            }
            return Ok(false);
        }

        if let Some(since) = entry.container_since {
            if Utc::now().timestamp().saturating_sub(since) < 120 {
                return Ok(false);
            }
            warn!(runner = %entry.runner_name, "Création Docker incertaine archivée avant nouvelle tentative");
            store.archive_uncertain(&entry)?;
            return Ok(entry.finished);
        }
        if let Some(runner_id) = entry.runner_id {
            self.registry.delete_runner(repo, runner_id).await?;
            store.set_runner_id(repo, job_id, None)?;
        }
        if let Some(since) = entry.provisioning_since {
            if let Some(runner) = self.registry.find_runner(repo, &entry.runner_name).await? {
                if !runner.available {
                    warn!(runner_id = runner.id, "Runner JIT incertain encore actif");
                    return Ok(false);
                }
                self.registry.delete_runner(repo, runner.id).await?;
            } else if Utc::now().timestamp().saturating_sub(since) < 120 {
                return Ok(false);
            }
            warn!(runner = %entry.runner_name, "Création JIT incertaine archivée avant nouvelle tentative");
            store.archive_uncertain(&entry)?;
            return Ok(entry.finished);
        }
        if entry.finished {
            return Ok(true);
        }
        let details = self.registry.job_status(repo, job_id).await?;
        match details.status {
            JobStatus::Completed | JobStatus::InProgress => {
                store.finish(repo, job_id)?;
                return Ok(true);
            }
            JobStatus::Other => return Ok(false),
            JobStatus::Queued => {}
        }

        if let Some(runner) = self.registry.find_runner(repo, &entry.runner_name).await? {
            if !runner.available {
                warn!(
                    runner_id = runner.id,
                    "Runner existant encore actif ; nouvelle vérification différée"
                );
                return Ok(false);
            }
            self.registry.delete_runner(repo, runner.id).await?;
        }

        let job =
            crate::webhook::select_job(repo.to_owned(), job_id, &details.labels, &self.profiles)
                .with_context(|| {
                    format!(
                        "Labels du job incompatibles avec les profils (profil enregistré : {})",
                        entry.profile
                    )
                })?;
        let image_lock = self
            .image_locks
            .get(&job.profile.image)
            .context("Image du profil absente")?;
        let (_permit, _image_guard) = loop {
            let permit = tokio::select! {
                permit = self.admission.acquire(&job.profile, self.cfg.max_concurrent_runners) => permit,
                result = self.wait_until_finished(store, repo, job_id) => { result?; return Ok(true); }
            };
            match Arc::clone(image_lock).try_read_owned() {
                Ok(guard) => break (permit, guard),
                Err(_) if job.profile.exclusive => {
                    let guard = tokio::select! {
                        guard = Arc::clone(image_lock).read_owned() => guard,
                        result = self.wait_until_finished(store, repo, job_id) => { result?; return Ok(true); }
                    };
                    break (permit, guard);
                }
                Err(_) => {
                    drop(permit);
                    tokio::select! {
                        guard = Arc::clone(image_lock).read_owned() => drop(guard),
                        result = self.wait_until_finished(store, repo, job_id) => { result?; return Ok(true); }
                    }
                }
            }
        };
        if store
            .get(repo, job_id)?
            .context("Job absent de la base")?
            .finished
        {
            return Ok(true);
        }
        let details = self.registry.job_status(repo, job_id).await?;
        if details.status != JobStatus::Queued
            || crate::webhook::select_job(repo.to_owned(), job_id, &details.labels, &self.profiles)
                .as_ref()
                != Some(&job)
        {
            return Ok(false);
        }
        self.execute_stored(&job, &entry.runner_name, store).await?;
        Ok(false)
    }

    async fn execute_stored(
        &self,
        job: &QueuedJob,
        runner_name: &str,
        store: &JobStore,
    ) -> Result<()> {
        let recovery = self.recovery_operations.read().await;
        let admission = self.image_operations.read().await;
        let deadline = Utc::now()
            .checked_add_signed(chrono::Duration::from_std(self.cfg.timeout())?)
            .context("Échéance du runner hors limites")?;
        let labels = self.cfg.labels_for(&job.profile);
        store.set_provisioning(&job.repo, job.job_id, Some(Utc::now().timestamp()))?;
        let jit = self
            .registry
            .generate_jit_config(&job.repo, runner_name, self.cfg.runner_group_id, &labels)
            .await
            .map_err(|error| match error {
                JitConfigError::AlreadyExists => {
                    anyhow::anyhow!("Un runner portant le nom {runner_name} existe déjà")
                }
                JitConfigError::Other(error) => error,
            })?;
        if let Err(error) = store.set_runner_id(&job.repo, job.job_id, Some(jit.runner_id)) {
            self.discard_runner(&job.repo, jit.runner_id).await;
            return Err(error.context("Impossible de sauvegarder l'identifiant du runner"));
        }
        let details = self.registry.job_status(&job.repo, job.job_id).await?;
        if store
            .get(&job.repo, job.job_id)?
            .context("Job absent de la base")?
            .finished
            || details.status != JobStatus::Queued
            || crate::webhook::select_job(
                job.repo.clone(),
                job.job_id,
                &details.labels,
                &self.profiles,
            )
            .as_ref()
                != Some(job)
        {
            self.registry
                .delete_runner(&job.repo, jit.runner_id)
                .await?;
            store.set_runner_id(&job.repo, job.job_id, None)?;
            return Ok(());
        }
        let spec = self.container_spec(
            job,
            runner_name,
            jit.encoded_jit_config,
            jit.runner_id,
            deadline.timestamp(),
        );
        store.set_container_since(&job.repo, job.job_id, Some(Utc::now().timestamp()))?;
        let id = match self.runtime.create_and_start(&spec).await {
            Ok(id) => id,
            Err(error) => {
                if let Some(id) = error.created_id {
                    self.remove_container_until_gone(&id).await;
                    store.set_container_since(&job.repo, job.job_id, None)?;
                }
                return Err(error.error);
            }
        };
        anyhow::ensure!(
            self.supervised
                .lock()
                .expect("supervision verrouillée")
                .insert(id.clone()),
            "Conteneur déjà supervisé : {id}"
        );
        let _supervision = SupervisionGuard {
            supervised: Arc::clone(&self.supervised),
            id: id.clone(),
        };
        if let Err(e) = store.set_container_since(&job.repo, job.job_id, None) {
            error!("Impossible d'enregistrer le démarrage du conteneur : {e:#}");
        }
        drop(recovery);
        drop(admission);
        info!(
            container = id,
            runner_id = jit.runner_id,
            "Conteneur runner démarré"
        );
        let remaining = deadline
            .signed_duration_since(Utc::now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        let outcome = self.supervise(&id, remaining).await;
        self.registry
            .delete_runner(&job.repo, jit.runner_id)
            .await?;
        store.set_runner_id(&job.repo, job.job_id, None)?;
        outcome?;
        Ok(())
    }

    #[cfg(test)]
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
            let store = JobStore::memory().expect("stockage de test");
            store.enqueue(&job).expect("enregistrement du job");
            let runner_name = format!("yeet-runner-{}", job.job_id);
            store
                .set_provisioning(&job.repo, job.job_id, Some(Utc::now().timestamp()))
                .expect("enregistrement de l'intention");
            if let Err(e) = self.execute_stored(&job, &runner_name, &store).await {
                error!("{e:#}");
                store.finish(&job.repo, job.job_id).expect("fin du job");
                if let Err(e) = self
                    .process_stored_job_once(&store, &job.repo, job.job_id)
                    .await
                {
                    error!("Nettoyage du test : {e:#}");
                }
            }
        }
        .instrument(span)
        .await;
    }

    fn container_spec(
        &self,
        job: &QueuedJob,
        runner_name: &str,
        jit_config: String,
        runner_id: u64,
        deadline: i64,
    ) -> ContainerSpec {
        ContainerSpec {
            name: runner_name.to_owned(),
            image: job.profile.image.clone(),
            cmd: vec!["./run.sh".into(), "--jitconfig".into(), jit_config],
            labels: HashMap::from([
                (MANAGED_LABEL.into(), "true".into()),
                (JOB_ID_LABEL.into(), job.job_id.to_string()),
                (REPO_LABEL.into(), job.repo.clone()),
                (PROFILE_LABEL.into(), job.profile.label.clone()),
                (IMAGE_LABEL.into(), job.profile.image.clone()),
                (EXCLUSIVE_LABEL.into(), job.profile.exclusive.to_string()),
                (RUNNER_ID_LABEL.into(), runner_id.to_string()),
                (DEADLINE_LABEL.into(), deadline.to_string()),
                (ATTEMPT_LABEL.into(), runner_name.to_owned()),
            ]),
            memory_bytes: self.cfg.profile_memory_bytes(&job.profile),
            work_tmpfs_size: self
                .cfg
                .profile_work_tmpfs_size(&job.profile)
                .map(str::to_owned),
        }
    }

    /// Attend la fin du conteneur (dans la limite du timeout configuré) puis le supprime.
    async fn supervise(&self, container: &str, remaining: Duration) -> Result<Outcome> {
        let deadline = tokio::time::Instant::now()
            .checked_add(remaining)
            .context("Échéance de supervision invalide")?;
        let outcome = loop {
            if tokio::time::Instant::now() >= deadline {
                warn!(
                    container,
                    timeout_minutes = self.cfg.runner_timeout_minutes,
                    "Durée maximale dépassée, destruction forcée du runner"
                );
                break Outcome::TimedOut;
            }
            match tokio::time::timeout_at(deadline, self.runtime.wait(container)).await {
                Ok(Ok(0)) => {
                    info!(container, "Runner terminé avec succès");
                    break Outcome::Exited;
                }
                Ok(Ok(exit_code)) => {
                    warn!(container, exit_code, "Runner terminé avec un code d'erreur");
                    break Outcome::Exited;
                }
                Ok(Err(e)) => {
                    warn!(
                        container,
                        "Attente Docker échouée, nouvelle vérification : {e:#}"
                    );
                    match self.runtime.list_containers(MANAGED_LABEL).await {
                        Ok(containers) if !containers.iter().any(|c| c.id == container) => {
                            warn!(container, "Le conteneur n'existe plus");
                            break Outcome::Exited;
                        }
                        Ok(_) => {}
                        Err(e) => warn!(container, "Inspection Docker impossible : {e:#}"),
                    }
                    tokio::time::sleep_until(
                        (tokio::time::Instant::now() + Duration::from_secs(10)).min(deadline),
                    )
                    .await;
                }
                Err(_) => {
                    warn!(
                        container,
                        timeout_minutes = self.cfg.runner_timeout_minutes,
                        "Durée maximale dépassée, destruction forcée du runner"
                    );
                    break Outcome::TimedOut;
                }
            }
        };
        self.remove_container_until_gone(container).await;
        Ok(outcome)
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
        fail_create: bool,
        created_id: Option<String>,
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
        wait_failures: Mutex<usize>,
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
        async fn create_and_start(
            &self,
            spec: &ContainerSpec,
        ) -> Result<String, ContainerStartError> {
            if self.fail_create {
                return Err(ContainerStartError {
                    error: anyhow!("conflit de nom"),
                    created_id: None,
                });
            }
            if self.fail_start {
                return Err(ContainerStartError {
                    error: anyhow!("docker indisponible"),
                    created_id: Some(self.created_id.clone().unwrap_or_else(|| spec.name.clone())),
                });
            }
            self.started.lock().unwrap().push(spec.clone());
            Ok(self.created_id.clone().unwrap_or_else(|| spec.name.clone()))
        }
        async fn wait(&self, name: &str) -> Result<i64> {
            {
                let mut failures = self.wait_failures.lock().unwrap();
                if *failures > 0 {
                    *failures -= 1;
                    return Err(anyhow!("erreur d'attente temporaire"));
                }
            }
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
        existing: Mutex<VecDeque<Option<RegisteredRunner>>>,
        statuses: Mutex<VecDeque<JobStatus>>,
        job_labels: Mutex<HashMap<u64, Vec<String>>>,
        queries: Mutex<Vec<String>>,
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
        async fn job_status(&self, _repo: &str, job_id: u64) -> Result<JobDetails> {
            Ok(JobDetails {
                status: self
                    .statuses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or(JobStatus::Queued),
                labels: self
                    .job_labels
                    .lock()
                    .unwrap()
                    .get(&job_id)
                    .cloned()
                    .unwrap_or_else(|| vec!["yeet".into()]),
            })
        }
        async fn find_runner(&self, _repo: &str, name: &str) -> Result<Option<RegisteredRunner>> {
            self.queries.lock().unwrap().push(name.into());
            Ok(self.existing.lock().unwrap().pop_front().flatten())
        }
        async fn generate_jit_config(
            &self,
            _repo: &str,
            runner_name: &str,
            _runner_group_id: u64,
            labels: &[String],
        ) -> Result<JitConfig, JitConfigError> {
            self.labels.lock().unwrap().push(labels.to_vec());
            if let Some(job_id) = runner_name
                .strip_prefix("yeet-runner-")
                .and_then(|name| name.split('-').next())
                .and_then(|id| id.parse().ok())
            {
                self.job_labels
                    .lock()
                    .unwrap()
                    .insert(job_id, labels.to_vec());
            }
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
                label: "yeet".into(),
                image: "runner:test".into(),
                ..Default::default()
            },
        }
    }

    fn config(max_concurrent_runners: u32) -> RunnerConfig {
        RunnerConfig {
            max_concurrent_runners,
            runner_images: vec![RunnerProfile {
                label: "yeet".into(),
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
    async fn stored_job_retries_temporary_jit_failure_and_persists_registration() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![
            Err(JitConfigError::Other(anyhow!("erreur temporaire"))),
            jit(7),
        ]);
        let mgr = manager(&runtime, &registry, 1);
        let store = Arc::new(JobStore::memory().unwrap());
        store.enqueue(&job(42)).unwrap();
        assert!(
            mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .is_err()
        );
        assert_eq!(store.pending().unwrap().len(), 1);
        store
            .set_provisioning("octo/repo", 42, Some(Utc::now().timestamp() - 121))
            .unwrap();

        assert!(
            !mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .unwrap()
        );
        assert_eq!(store.uncertain_attempts().unwrap().len(), 1);
        let task = {
            let mgr = mgr.clone();
            let store = store.clone();
            tokio::spawn(async move { mgr.process_stored_job_once(&store, "octo/repo", 42).await })
        };
        until(|| !runtime.started().is_empty()).await;
        let entry = store.get("octo/repo", 42).unwrap().unwrap();
        assert!(entry.runner_name.starts_with("yeet-runner-"));
        assert_eq!(runtime.started()[0], entry.runner_name);
        assert_eq!(entry.runner_id, Some(7));
        runtime.finish(&runtime.started()[0], 0);
        assert!(!task.await.unwrap().unwrap());
        assert_eq!(store.get("octo/repo", 42).unwrap().unwrap().runner_id, None);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_job_waiting_for_capacity_never_starts() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        let store = Arc::new(JobStore::memory().unwrap());
        store.enqueue(&job(42)).unwrap();
        let _permit = mgr.admission.acquire(&job(1).profile, 1).await;
        let task = {
            let mgr = mgr.clone();
            let store = store.clone();
            tokio::spawn(async move { mgr.process_stored_job_once(&store, "octo/repo", 42).await })
        };
        tokio::task::yield_now().await;
        store.finish("octo/repo", 42).unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(task.await.unwrap().unwrap());
        assert!(runtime.started().is_empty());
        assert!(registry.labels.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn uncertain_jit_registration_is_reconciled_before_retry() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(8)]);
        registry
            .existing
            .lock()
            .unwrap()
            .push_back(Some(RegisteredRunner {
                id: 7,
                available: true,
            }));
        let mgr = manager(&runtime, &registry, 1);
        let store = Arc::new(JobStore::memory().unwrap());
        store.enqueue(&job(42)).unwrap();
        let task = {
            let mgr = mgr.clone();
            let store = store.clone();
            tokio::spawn(async move { mgr.process_stored_job_once(&store, "octo/repo", 42).await })
        };
        until(|| !runtime.started().is_empty()).await;
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
        runtime.finish(&runtime.started()[0], 0);
        task.await.unwrap().unwrap();
        assert_eq!(
            registry.deleted(),
            [("octo/repo".to_owned(), 7), ("octo/repo".to_owned(), 8)]
        );
    }

    #[tokio::test]
    async fn recovered_registration_cleanup_is_persisted_and_retried() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "orphan".into(),
                labels: HashMap::from([
                    (JOB_ID_LABEL.into(), "42".into()),
                    (REPO_LABEL.into(), "octo/repo".into()),
                    (RUNNER_ID_LABEL.into(), "7".into()),
                    (
                        DEADLINE_LABEL.into(),
                        (Utc::now().timestamp() - 1).to_string(),
                    ),
                ]),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: true,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        let store = JobStore::memory().unwrap();
        store.enqueue(&job(42)).unwrap();
        store.set_runner_id("octo/repo", 42, Some(7)).unwrap();
        store.finish("octo/repo", 42).unwrap();
        assert!(
            !mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .unwrap()
        );
        until(|| !runtime.removed().is_empty()).await;
        assert_eq!(store.cleanups().unwrap(), [("octo/repo".to_owned(), 7)]);
        mgr.cleanup_recovered(&store).await.unwrap();
        assert!(store.cleanups().unwrap().is_empty());
        assert!(
            mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .unwrap()
        );
        assert_eq!(store.get("octo/repo", 42).unwrap().unwrap().runner_id, None);
    }

    #[tokio::test]
    async fn finished_job_reconciles_a_lost_jit_response() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![]);
        registry
            .existing
            .lock()
            .unwrap()
            .push_back(Some(RegisteredRunner {
                id: 7,
                available: true,
            }));
        let mgr = manager(&runtime, &registry, 1);
        let store = JobStore::memory().unwrap();
        store.enqueue(&job(42)).unwrap();
        store
            .set_provisioning("octo/repo", 42, Some(Utc::now().timestamp()))
            .unwrap();
        store.finish("octo/repo", 42).unwrap();
        assert_eq!(store.pending().unwrap().len(), 1);
        assert!(
            mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .unwrap()
        );
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
        assert_eq!(store.uncertain_attempts().unwrap().len(), 1);
        assert!(store.pending().unwrap().is_empty());
    }

    #[tokio::test]
    async fn uncertain_container_creation_waits_before_discarding_registration() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        let store = JobStore::memory().unwrap();
        store.enqueue(&job(42)).unwrap();
        store.set_runner_id("octo/repo", 42, Some(7)).unwrap();
        store
            .set_container_since("octo/repo", 42, Some(Utc::now().timestamp()))
            .unwrap();
        store.finish("octo/repo", 42).unwrap();
        assert!(
            !mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .unwrap()
        );
        assert!(registry.deleted().is_empty());
        store
            .set_container_since("octo/repo", 42, Some(Utc::now().timestamp() - 121))
            .unwrap();
        assert!(
            mgr.process_stored_job_once(&store, "octo/repo", 42)
                .await
                .unwrap()
        );
        assert_eq!(store.uncertain_attempts().unwrap()[0].runner_id, Some(7));
        registry
            .existing
            .lock()
            .unwrap()
            .push_back(Some(RegisteredRunner {
                id: 7,
                available: true,
            }));
        mgr.cleanup_uncertain(&store).await.unwrap();
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test]
    async fn late_jit_runner_is_cleaned_without_touching_the_new_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.sqlite3");
        let store = JobStore::open(&path).unwrap();
        store.enqueue(&job(42)).unwrap();
        let old = store.get("octo/repo", 42).unwrap().unwrap();
        store.archive_uncertain(&old).unwrap();
        let new = store.get("octo/repo", 42).unwrap().unwrap();
        assert_ne!(old.runner_name, new.runner_name);
        store.set_runner_id("octo/repo", 42, Some(99)).unwrap();
        drop(store);

        let store = JobStore::open(&path).unwrap();
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        mgr.cleanup_uncertain(&store).await.unwrap();
        mgr.cleanup_uncertain(&store).await.unwrap();
        assert_eq!(registry.queries.lock().unwrap().len(), 1);
        store
            .checked_uncertain("octo/repo", &old.runner_name, Utc::now().timestamp() - 301)
            .unwrap();
        registry
            .existing
            .lock()
            .unwrap()
            .push_back(Some(RegisteredRunner {
                id: 7,
                available: true,
            }));
        mgr.cleanup_uncertain(&store).await.unwrap();
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
        assert_eq!(
            registry.queries.lock().unwrap().as_slice(),
            [old.runner_name.clone(), old.runner_name]
        );
        assert_eq!(
            store.get("octo/repo", 42).unwrap().unwrap().runner_id,
            Some(99)
        );
        assert_eq!(store.uncertain_attempts().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn late_container_is_recovered_before_its_runner_is_deleted() {
        let store = JobStore::memory().unwrap();
        store.enqueue(&job(42)).unwrap();
        store.set_runner_id("octo/repo", 42, Some(7)).unwrap();
        let old = store.get("octo/repo", 42).unwrap().unwrap();
        store.archive_uncertain(&old).unwrap();
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "late-container".into(),
                labels: HashMap::from([
                    (JOB_ID_LABEL.into(), "42".into()),
                    (REPO_LABEL.into(), "octo/repo".into()),
                    (RUNNER_ID_LABEL.into(), "7".into()),
                ]),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: false,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        manager(&runtime, &registry, 1)
            .cleanup_uncertain(&store)
            .await
            .unwrap();
        assert_eq!(runtime.removed(), ["late-container"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
        assert!(registry.queries.lock().unwrap().is_empty());
        assert_eq!(store.uncertain_attempts().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn late_active_runner_is_not_removed() {
        let store = JobStore::memory().unwrap();
        store.enqueue(&job(42)).unwrap();
        store
            .archive_uncertain(&store.get("octo/repo", 42).unwrap().unwrap())
            .unwrap();
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![]);
        registry
            .existing
            .lock()
            .unwrap()
            .push_back(Some(RegisteredRunner {
                id: 7,
                available: false,
            }));
        manager(&runtime, &registry, 1)
            .cleanup_uncertain(&store)
            .await
            .unwrap();
        assert!(registry.deleted().is_empty());
        assert_eq!(store.uncertain_attempts().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn runs_job_to_completion_and_removes_container() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        let task = tokio::spawn(Arc::clone(&mgr).run_job(job(42)));
        until(|| !runtime.started().is_empty()).await;

        let spec = runtime.started.lock().unwrap()[0].clone();
        assert_eq!(spec.name, "yeet-runner-42");
        assert_eq!(spec.image, "runner:test");
        assert_eq!(spec.cmd, ["./run.sh", "--jitconfig", "cfg-7"]);
        assert_eq!(spec.labels[JOB_ID_LABEL], "42");
        assert_eq!(spec.labels[REPO_LABEL], "octo/repo");
        assert_eq!(spec.memory_bytes, 512 * 1024 * 1024);
        assert_eq!(runtime.removed(), Vec::<String>::new());

        runtime.finish("yeet-runner-42", 0);
        task.await.unwrap();
        assert_eq!(runtime.removed(), ["yeet-runner-42"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test]
    async fn zero_work_tmpfs_size_disables_mount_for_runner() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(1)]);
        let mut cfg = config(1);
        cfg.runner_work_tmpfs_size = "0".into();
        let profiles = cfg.profiles().unwrap();
        let mgr = Arc::new(RunnerManager::new(runtime.clone(), registry, cfg, profiles));
        runtime.finish("yeet-runner-1", 0);
        mgr.run_job(job(1)).await;
        assert_eq!(runtime.started.lock().unwrap()[0].work_tmpfs_size, None);
    }

    #[tokio::test]
    async fn failed_runner_is_still_removed() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        runtime.finish("yeet-runner-1", 1);
        mgr.run_job(job(1)).await;

        assert_eq!(runtime.removed(), ["yeet-runner-1"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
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

        assert_eq!(runtime.removed(), ["yeet-runner-1"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test]
    async fn create_failure_never_removes_an_existing_container_by_name() {
        let runtime = Arc::new(MockRuntime {
            fail_create: true,
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(7)]);
        manager(&runtime, &registry, 1).run_job(job(1)).await;
        assert!(runtime.removed().is_empty());
        assert!(registry.deleted().is_empty());
    }

    #[tokio::test]
    async fn created_container_is_supervised_and_removed_by_id() {
        let runtime = Arc::new(MockRuntime {
            created_id: Some("docker-id".into()),
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(7)]);
        runtime.finish("docker-id", 0);
        manager(&runtime, &registry, 1).run_job(job(1)).await;
        assert_eq!(runtime.removed(), ["docker-id"]);

        let runtime = Arc::new(MockRuntime {
            fail_start: true,
            created_id: Some("docker-id".into()),
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![jit(8)]);
        manager(&runtime, &registry, 1).run_job(job(2)).await;
        assert_eq!(runtime.removed(), ["docker-id"]);
    }

    #[tokio::test]
    async fn recovered_runner_uses_persisted_deadline_and_registration() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "recovered".into(),
                labels: HashMap::from([
                    (REPO_LABEL.into(), "octo/repo".into()),
                    (RUNNER_ID_LABEL.into(), "7".into()),
                    (
                        DEADLINE_LABEL.into(),
                        (Utc::now().timestamp() - 1).to_string(),
                    ),
                ]),
                image: Some("runner:test".into()),
                image_id: Some("runner:test".into()),
                running: true,
            }],
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        for handle in mgr.recover_containers().await.unwrap() {
            handle.await.unwrap();
        }
        assert_eq!(runtime.removed(), ["recovered"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_runner_is_destroyed_and_unregistered() {
        let runtime = Arc::new(MockRuntime::default());
        let registry = MockRegistry::with(vec![jit(7)]);
        let mgr = manager(&runtime, &registry, 1);

        // Le conteneur ne se termine jamais : le temps (virtuel) avance jusqu'au timeout.
        mgr.run_job(job(1)).await;

        assert_eq!(runtime.removed(), ["yeet-runner-1"]);
        assert_eq!(registry.deleted(), [("octo/repo".to_owned(), 7)]);
    }

    #[tokio::test(start_paused = true)]
    async fn temporary_wait_error_does_not_destroy_a_running_container() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "runner".into(),
                labels: HashMap::new(),
                image: None,
                image_id: None,
                running: true,
            }],
            wait_failures: Mutex::new(1),
            ..Default::default()
        });
        let registry = MockRegistry::with(vec![]);
        let mgr = manager(&runtime, &registry, 1);
        let task = {
            let mgr = mgr.clone();
            tokio::spawn(async move { mgr.supervise("runner", Duration::from_secs(60)).await })
        };
        until(|| *runtime.listed.lock().unwrap() > 0).await;
        assert!(runtime.removed().is_empty());
        runtime.finish("runner", 0);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(matches!(task.await.unwrap().unwrap(), Outcome::Exited));
        assert_eq!(runtime.removed(), ["runner"]);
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
        assert_eq!(runtime.started(), ["yeet-runner-1"]);

        runtime.finish("yeet-runner-1", 0);
        until(|| runtime.started().len() == 2).await;
        assert_eq!(runtime.started(), ["yeet-runner-1", "yeet-runner-2"]);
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
                label: "yeet".into(),
                image: "runner:default".into(),
                ..Default::default()
            },
            RunnerProfile {
                label: "yeet-rust".into(),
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
            label: "yeet-rust".into(),
            image: "runner:rust".into(),
            aliases: vec!["rust-build".into()],
            ..Default::default()
        };
        runtime.finish("yeet-runner-1", 0);
        manager.run_job(rust_job).await;
        let specs = runtime.started.lock().unwrap();
        assert_eq!(specs[0].image, "runner:rust");
        assert_eq!(specs[0].labels[PROFILE_LABEL], "yeet-rust");
        assert_eq!(
            *registry.labels.lock().unwrap(),
            [vec!["self-hosted", "linux", "yeet-rust", "rust-build"]]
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
        assert_eq!(runtime.started(), ["yeet-runner-1"]);

        runtime.finish("yeet-runner-1", 0);
        first.await.unwrap();
        until(|| !runtime.pulled.lock().unwrap().is_empty()).await;
        assert_eq!(runtime.started(), ["yeet-runner-1"]);
        gate.add_permits(1);
        refreshing.await.unwrap().unwrap();
        until(|| runtime.started().len() == 2).await;
        runtime.finish("yeet-runner-2", 0);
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
        assert!(runtime.started().contains(&"yeet-runner-3".to_owned()));
        runtime.finish("yeet-runner-3", 0);
        third.await.unwrap();
        runtime.finish("yeet-runner-1", 0);
        first.await.unwrap();
        refreshing.await.unwrap().unwrap();
        until(|| runtime.started().len() == 3).await;
        runtime.finish("yeet-runner-2", 0);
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
        runtime.finish("yeet-runner-1", 0);
        mgr.run_job(job(1)).await;
        assert_eq!(runtime.started(), ["yeet-runner-1"]);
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
        runtime.finish("yeet-runner-1", 0);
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
        assert_eq!(runtime.started(), ["yeet-runner-1", "yeet-runner-3"]);
        {
            let specs = runtime.started.lock().unwrap();
            assert_eq!(specs[0].memory_bytes, 1024 * 1024 * 1024);
            assert_eq!(specs[0].work_tmpfs_size, None);
            assert_eq!(specs[1].memory_bytes, 512 * 1024 * 1024);
            assert_eq!(specs[1].work_tmpfs_size.as_deref(), Some("1G"));
        }
        runtime.finish("yeet-runner-1", 0);
        first.await.unwrap();
        until(|| runtime.started().len() == 3).await;
        runtime.finish("yeet-runner-2", 0);
        runtime.finish("yeet-runner-3", 0);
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
        assert_eq!(runtime.started(), ["yeet-runner-1"]);
        runtime.finish("yeet-runner-1", 0);
        first.await.unwrap();
        until(|| runtime.started().len() == 2).await;
        assert_eq!(runtime.started(), ["yeet-runner-1", "yeet-runner-2"]);
        assert_eq!(
            runtime.started.lock().unwrap()[1].labels[EXCLUSIVE_LABEL],
            "true"
        );
        runtime.finish("yeet-runner-2", 0);
        heavy.await.unwrap();
        until(|| runtime.started().len() == 3).await;
        runtime.finish("yeet-runner-3", 0);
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
                labels: HashMap::from([(PROFILE_LABEL.into(), "yeet".into())]),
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
        runtime.finish("yeet-runner-1", 0);
        runner.await.unwrap();
    }

    #[tokio::test]
    async fn recovered_runner_counts_towards_profile_limit() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "old".into(),
                labels: HashMap::from([(PROFILE_LABEL.into(), "yeet".into())]),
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
        assert_eq!(runtime.started(), ["yeet-runner-2"]);
        runtime.finish("old", 0);
        for supervisor in supervisors {
            supervisor.await.unwrap();
        }
        until(|| runtime.started().len() == 2).await;
        runtime.finish("yeet-runner-1", 0);
        runtime.finish("yeet-runner-2", 0);
        same.await.unwrap();
        other.await.unwrap();
    }

    #[tokio::test]
    async fn recovered_exclusive_runner_blocks_other_profiles_after_config_change() {
        let runtime = Arc::new(MockRuntime {
            existing: vec![ContainerInfo {
                id: "exclusive-old".into(),
                labels: HashMap::from([
                    (PROFILE_LABEL.into(), "yeet".into()),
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
        runtime.finish("yeet-runner-1", 0);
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
        runtime.finish("yeet-runner-1", 0);
        until(|| *runtime.remove_attempts.lock().unwrap() == 1).await;
        let mut second_job = job(2);
        second_job.profile = profiles[1].clone();
        let second = tokio::spawn(Arc::clone(&mgr).run_job(second_job));
        tokio::task::yield_now().await;
        assert_eq!(runtime.started(), ["yeet-runner-1"]);
        tokio::time::advance(Duration::from_secs(10)).await;
        first.await.unwrap();
        until(|| runtime.started().len() == 2).await;
        runtime.finish("yeet-runner-2", 0);
        second.await.unwrap();
    }
}
