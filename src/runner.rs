use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, bail};
use bollard::{
    Docker,
    errors::Error as DockerError,
    models::{ContainerCreateBody, ContainerSummaryStateEnum, HostConfig},
    query_parameters::{
        CreateContainerOptions, CreateImageOptions, InspectImageOptions,
        ListContainersOptionsBuilder, RemoveContainerOptions, StartContainerOptions,
        WaitContainerOptions,
    },
};
use futures_util::StreamExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tracing::{Instrument, error, info, info_span, warn};

use crate::{
    config::RunnerConfig,
    github::{GitHubClient, JitConfigError},
};

const MANAGED_LABEL: &str = "io.github.gh-jit-orchestrator.managed";
const JOB_ID_LABEL: &str = "io.github.gh-jit-orchestrator.job-id";
const REPO_LABEL: &str = "io.github.gh-jit-orchestrator.repository";

/// Job GitHub Actions en attente d'un runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedJob {
    pub repo: String,
    pub job_id: u64,
}

enum Outcome {
    Exited,
    TimedOut,
}

/// Cycle de vie des runners éphémères : config JIT, conteneur Docker, supervision et nettoyage.
pub struct RunnerManager {
    docker: Docker,
    github: GitHubClient,
    cfg: RunnerConfig,
    slots: Arc<Semaphore>,
}

impl RunnerManager {
    pub fn new(docker: Docker, github: GitHubClient, cfg: RunnerConfig) -> Self {
        let slots = Arc::new(Semaphore::new(cfg.max_concurrent_runners as usize));
        Self {
            docker,
            github,
            cfg,
            slots,
        }
    }

    /// Télécharge l'image du runner si elle n'est pas présente localement.
    pub async fn ensure_image(&self) -> Result<()> {
        let image = &self.cfg.runner_image;
        if self
            .docker
            .inspect_image(image, None::<InspectImageOptions>)
            .await
            .is_ok()
        {
            return Ok(());
        }

        info!(
            image,
            "Image runner absente localement, téléchargement en cours"
        );
        let options = CreateImageOptions {
            from_image: Some(image.clone()),
            ..Default::default()
        };
        let mut progress = self.docker.create_image(Some(options), None, None);
        while let Some(step) = progress.next().await {
            step.with_context(|| format!("Échec du téléchargement de l'image {image}"))?;
        }
        info!(image, "Image runner téléchargée");
        Ok(())
    }

    /// Reprend le suivi des runners laissés par une instance précédente de l'orchestrateur
    /// et supprime les conteneurs déjà terminés.
    pub async fn recover_containers(self: &Arc<Self>) -> Result<()> {
        let filters = HashMap::from([("label", vec![MANAGED_LABEL])]);
        let options = ListContainersOptionsBuilder::new()
            .all(true)
            .filters(&filters)
            .build();
        let containers = self
            .docker
            .list_containers(Some(options))
            .await
            .context("Impossible de lister les conteneurs runners existants")?;

        for container in containers {
            let Some(id) = container.id else { continue };
            let labels = container.labels.unwrap_or_default();
            let job_id = labels.get(JOB_ID_LABEL).cloned().unwrap_or_default();
            let repo = labels.get(REPO_LABEL).cloned().unwrap_or_default();
            let span = info_span!("job", job_id, repo);

            if container.state == Some(ContainerSummaryStateEnum::RUNNING) {
                span.in_scope(|| info!(container = %id, "Reprise du suivi d'un runner existant"));
                // Les runners repris occupent un slot, dans la limite de ceux disponibles.
                let permit = self.slots.clone().try_acquire_owned().ok();
                let this = Arc::clone(self);
                tokio::spawn(
                    async move {
                        let _permit: Option<OwnedSemaphorePermit> = permit;
                        if let Err(e) = this.supervise(&id).await {
                            error!("{e:#}");
                        }
                    }
                    .instrument(span),
                );
            } else {
                span.in_scope(|| info!(container = %id, "Suppression d'un runner terminé"));
                self.remove_container(&id).instrument(span).await;
            }
        }
        Ok(())
    }

    /// Consomme la file des jobs et lance un runner pour chacun.
    pub async fn dispatch(self: Arc<Self>, mut jobs: mpsc::UnboundedReceiver<QueuedJob>) {
        while let Some(job) = jobs.recv().await {
            tokio::spawn(Arc::clone(&self).run_job(job));
        }
    }

    async fn run_job(self: Arc<Self>, job: QueuedJob) {
        let span = info_span!("job", job_id = job.job_id, repo = %job.repo);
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
        let jit = match self
            .github
            .generate_jit_config(
                &job.repo,
                &runner_name,
                self.cfg.runner_group_id,
                &self.cfg.runner_labels,
            )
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

        let container = format!("gh-runner-{}", job.job_id);
        if let Err(e) = self
            .start_container(&container, job, jit.encoded_jit_config)
            .await
        {
            self.remove_container(&container).await;
            self.discard_runner(&job.repo, jit.runner_id).await;
            return Err(e);
        }
        info!(
            container,
            runner_id = jit.runner_id,
            "Conteneur runner démarré"
        );

        if let Outcome::TimedOut = self.supervise(&container).await? {
            self.discard_runner(&job.repo, jit.runner_id).await;
        }
        Ok(())
    }

    async fn start_container(&self, name: &str, job: &QueuedJob, jit_config: String) -> Result<()> {
        let memory = self.cfg.memory_bytes();
        let body = ContainerCreateBody {
            image: Some(self.cfg.runner_image.clone()),
            cmd: Some(vec!["./run.sh".into(), "--jitconfig".into(), jit_config]),
            labels: Some(HashMap::from([
                (MANAGED_LABEL.into(), "true".into()),
                (JOB_ID_LABEL.into(), job.job_id.to_string()),
                (REPO_LABEL.into(), job.repo.clone()),
            ])),
            host_config: Some(HostConfig {
                tmpfs: Some(HashMap::from([(
                    "/home/runner/_work".into(),
                    format!("size={},exec", self.cfg.runner_work_tmpfs_size),
                )])),
                memory: Some(memory),
                // Swap désactivé : la limite mémoire est stricte.
                memory_swap: Some(memory),
                security_opt: Some(vec!["no-new-privileges:true".into()]),
                cap_drop: Some(vec!["ALL".into()]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let options = CreateContainerOptions {
            name: Some(name.into()),
            ..Default::default()
        };

        self.docker
            .create_container(Some(options), body)
            .await
            .with_context(|| format!("Échec de création du conteneur {name}"))?;
        self.docker
            .start_container(name, None::<StartContainerOptions>)
            .await
            .with_context(|| format!("Échec de démarrage du conteneur {name}"))?;
        Ok(())
    }

    /// Attend la fin du conteneur (dans la limite du timeout configuré) puis le supprime.
    async fn supervise(&self, container: &str) -> Result<Outcome> {
        let waited = tokio::time::timeout(self.cfg.timeout(), self.wait_exit(container)).await;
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

    async fn wait_exit(&self, container: &str) -> Result<i64> {
        let mut stream = self
            .docker
            .wait_container(container, None::<WaitContainerOptions>);
        match stream.next().await {
            Some(Ok(response)) => Ok(response.status_code),
            // bollard remonte un code de sortie non nul sous forme d'erreur.
            Some(Err(DockerError::DockerContainerWaitError { code, .. })) => Ok(code),
            Some(Err(e)) => {
                Err(e).with_context(|| format!("Échec d'attente du conteneur {container}"))
            }
            None => bail!("Le démon Docker n'a renvoyé aucun statut pour {container}"),
        }
    }

    async fn remove_container(&self, container: &str) {
        let options = RemoveContainerOptions {
            force: true,
            v: true,
            ..Default::default()
        };
        match self.docker.remove_container(container, Some(options)).await {
            Ok(()) => info!(container, "Conteneur supprimé"),
            Err(DockerError::DockerResponseServerError {
                status_code: 404, ..
            }) => {}
            Err(e) => warn!(container, "Impossible de supprimer le conteneur : {e}"),
        }
    }

    async fn discard_runner(&self, repo: &str, runner_id: u64) {
        match self.github.delete_runner(repo, runner_id).await {
            Ok(()) => info!(runner_id, "Enregistrement du runner supprimé sur GitHub"),
            Err(e) => warn!(runner_id, "{e:#}"),
        }
    }
}
