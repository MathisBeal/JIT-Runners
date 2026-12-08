use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use bollard::{
    Docker,
    errors::Error as DockerError,
    models::{
        ContainerCreateBody, ContainerSummary, ContainerSummaryStateEnum, CreateImageInfo,
        HostConfig,
    },
    query_parameters::{
        CreateContainerOptions, CreateImageOptions, InspectImageOptions,
        ListContainersOptionsBuilder, RemoveContainerOptions, StartContainerOptions,
        WaitContainerOptions,
    },
};
use futures_util::StreamExt;

use crate::runner::{ContainerInfo, ContainerRuntime, ContainerSpec, ContainerStartError};

const WORK_DIR: &str = "/home/runner/_work";

/// Implémentation de [`ContainerRuntime`] via l'API du démon Docker.
pub struct DockerRuntime {
    docker: Docker,
}

impl DockerRuntime {
    pub fn new(docker: Docker) -> Self {
        Self { docker }
    }
}

fn is_not_found(err: &DockerError) -> bool {
    matches!(
        err,
        DockerError::DockerResponseServerError {
            status_code: 404,
            ..
        }
    )
}

fn check_pull_progress(image: &str, step: CreateImageInfo) -> Result<()> {
    if let Some(detail) = step.error_detail {
        bail!(
            "Échec du téléchargement de l'image {image} : {}",
            detail
                .message
                .unwrap_or_else(|| "erreur Docker sans détail".into())
        );
    }
    Ok(())
}

fn container_info(c: ContainerSummary) -> Result<ContainerInfo> {
    let id =
        c.id.context("Docker n'a pas renvoyé l'identifiant d'un conteneur")?;
    let state = c
        .state
        .context("Docker n'a pas renvoyé l'état d'un conteneur")?;
    let running = match state {
        ContainerSummaryStateEnum::RUNNING
        | ContainerSummaryStateEnum::PAUSED
        | ContainerSummaryStateEnum::RESTARTING
        | ContainerSummaryStateEnum::REMOVING
        | ContainerSummaryStateEnum::STOPPING => true,
        ContainerSummaryStateEnum::CREATED
        | ContainerSummaryStateEnum::EXITED
        | ContainerSummaryStateEnum::DEAD
        | ContainerSummaryStateEnum::STOPPED => false,
        ContainerSummaryStateEnum::EMPTY => bail!("État Docker inconnu pour le conteneur {id}"),
    };
    Ok(ContainerInfo {
        id,
        labels: c.labels.unwrap_or_default(),
        image: c.image,
        image_id: c.image_id,
        running,
    })
}

fn container_create_body(spec: &ContainerSpec) -> ContainerCreateBody {
    ContainerCreateBody {
        image: Some(spec.image.clone()),
        cmd: Some(spec.cmd.clone()),
        labels: Some(spec.labels.clone()),
        host_config: Some(HostConfig {
            tmpfs: spec
                .work_tmpfs_size
                .as_ref()
                .map(|size| HashMap::from([(WORK_DIR.into(), format!("size={size},exec"))])),
            memory: Some(spec.memory_bytes),
            // Swap désactivé : la limite mémoire est stricte.
            memory_swap: Some(spec.memory_bytes),
            security_opt: Some(vec!["no-new-privileges:true".into()]),
            cap_drop: Some(vec!["ALL".into()]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

impl ContainerRuntime for DockerRuntime {
    async fn image_exists(&self, image: &str) -> Result<bool> {
        match self
            .docker
            .inspect_image(image, None::<InspectImageOptions>)
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => Err(e).with_context(|| format!("Impossible d'inspecter l'image {image}")),
        }
    }

    async fn image_id(&self, image: &str) -> Result<Option<String>> {
        match self
            .docker
            .inspect_image(image, None::<InspectImageOptions>)
            .await
        {
            Ok(info) => Ok(Some(
                info.id
                    .context("Docker n'a pas renvoyé l'identifiant de l'image")?,
            )),
            Err(e) if is_not_found(&e) => Ok(None),
            Err(e) => Err(e).with_context(|| format!("Impossible d'inspecter l'image {image}")),
        }
    }

    async fn pull_image(&self, image: &str) -> Result<()> {
        let options = CreateImageOptions {
            from_image: Some(image.to_owned()),
            ..Default::default()
        };
        let mut progress = self.docker.create_image(Some(options), None, None);
        let mut received = false;
        while let Some(step) = progress.next().await {
            let step =
                step.with_context(|| format!("Échec du téléchargement de l'image {image}"))?;
            received = true;
            check_pull_progress(image, step)?;
        }
        if !received {
            bail!(
                "Le démon Docker n'a renvoyé aucun statut pour le téléchargement de l'image {image}"
            );
        }
        Ok(())
    }

    async fn list_containers(&self, label: &str) -> Result<Vec<ContainerInfo>> {
        let filters = HashMap::from([("label", vec![label])]);
        let options = ListContainersOptionsBuilder::new()
            .all(true)
            .filters(&filters)
            .build();
        let containers = self
            .docker
            .list_containers(Some(options))
            .await
            .context("Impossible de lister les conteneurs")?;

        containers.into_iter().map(container_info).collect()
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<String, ContainerStartError> {
        let body = container_create_body(spec);
        let options = CreateContainerOptions {
            name: Some(spec.name.clone()),
            ..Default::default()
        };

        let created = self
            .docker
            .create_container(Some(options), body)
            .await
            .map_err(|error| ContainerStartError {
                error: anyhow::Error::new(error)
                    .context(format!("Échec de création du conteneur {}", spec.name)),
                created_id: None,
            })?;
        self.docker
            .start_container(&created.id, None::<StartContainerOptions>)
            .await
            .map_err(|error| ContainerStartError {
                error: anyhow::Error::new(error)
                    .context(format!("Échec de démarrage du conteneur {}", spec.name)),
                created_id: Some(created.id.clone()),
            })?;
        Ok(created.id)
    }

    async fn wait(&self, name: &str) -> Result<i64> {
        let mut stream = self
            .docker
            .wait_container(name, None::<WaitContainerOptions>);
        match stream.next().await {
            Some(Ok(response)) => Ok(response.status_code),
            // bollard remonte un code de sortie non nul sous forme d'erreur.
            Some(Err(DockerError::DockerContainerWaitError { code, .. })) => Ok(code),
            Some(Err(e)) => Err(e).with_context(|| format!("Échec d'attente du conteneur {name}")),
            None => bail!("Le démon Docker n'a renvoyé aucun statut pour {name}"),
        }
    }

    async fn remove(&self, name: &str) -> Result<bool> {
        let options = RemoveContainerOptions {
            force: true,
            v: true,
            ..Default::default()
        };
        match self.docker.remove_container(name, Some(options)).await {
            Ok(()) => Ok(true),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => {
                Err(e).with_context(|| format!("Impossible de supprimer le conteneur {name}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bollard::models::ErrorDetail;

    #[test]
    fn work_tmpfs_is_omitted_when_disabled() {
        let mut spec = ContainerSpec {
            name: "test".into(),
            image: "runner:test".into(),
            cmd: vec![],
            labels: HashMap::new(),
            memory_bytes: 512 * 1024 * 1024,
            work_tmpfs_size: None,
        };
        let body = serde_json::to_value(container_create_body(&spec)).unwrap();
        assert!(body["HostConfig"].get("Tmpfs").is_none());
        assert_eq!(body["HostConfig"]["Memory"], spec.memory_bytes);
        assert_eq!(body["HostConfig"]["MemorySwap"], spec.memory_bytes);

        spec.work_tmpfs_size = Some("2G".into());
        let body = serde_json::to_value(container_create_body(&spec)).unwrap();
        assert_eq!(body["HostConfig"]["Tmpfs"][WORK_DIR], "size=2G,exec");
    }

    #[test]
    fn pull_errors_are_reported() {
        let progress = CreateImageInfo {
            error_detail: Some(ErrorDetail {
                message: Some("accès refusé".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            check_pull_progress("runner:test", progress)
                .unwrap_err()
                .to_string()
                .contains("accès refusé")
        );
    }

    #[test]
    fn active_and_incomplete_container_metadata_is_handled_conservatively() {
        let paused = ContainerSummary {
            id: Some("runner".into()),
            state: Some(ContainerSummaryStateEnum::PAUSED),
            ..Default::default()
        };
        assert!(container_info(paused).unwrap().running);
        assert!(container_info(ContainerSummary::default()).is_err());
    }
}
