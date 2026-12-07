use std::collections::HashMap;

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

use crate::runner::{ContainerInfo, ContainerRuntime, ContainerSpec};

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

    async fn pull_image(&self, image: &str) -> Result<()> {
        let options = CreateImageOptions {
            from_image: Some(image.to_owned()),
            ..Default::default()
        };
        let mut progress = self.docker.create_image(Some(options), None, None);
        while let Some(step) = progress.next().await {
            step.with_context(|| format!("Échec du téléchargement de l'image {image}"))?;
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

        Ok(containers
            .into_iter()
            .filter_map(|c| {
                Some(ContainerInfo {
                    id: c.id?,
                    labels: c.labels.unwrap_or_default(),
                    running: c.state == Some(ContainerSummaryStateEnum::RUNNING),
                })
            })
            .collect())
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<()> {
        let body = ContainerCreateBody {
            image: Some(spec.image.clone()),
            cmd: Some(spec.cmd.clone()),
            labels: Some(spec.labels.clone()),
            host_config: Some(HostConfig {
                tmpfs: Some(HashMap::from([(
                    WORK_DIR.into(),
                    format!("size={},exec", spec.work_tmpfs_size),
                )])),
                memory: Some(spec.memory_bytes),
                // Swap désactivé : la limite mémoire est stricte.
                memory_swap: Some(spec.memory_bytes),
                security_opt: Some(vec!["no-new-privileges:true".into()]),
                cap_drop: Some(vec!["ALL".into()]),
                ..Default::default()
            }),
            ..Default::default()
        };
        let options = CreateContainerOptions {
            name: Some(spec.name.clone()),
            ..Default::default()
        };

        self.docker
            .create_container(Some(options), body)
            .await
            .with_context(|| format!("Échec de création du conteneur {}", spec.name))?;
        self.docker
            .start_container(&spec.name, None::<StartContainerOptions>)
            .await
            .with_context(|| format!("Échec de démarrage du conteneur {}", spec.name))?;
        Ok(())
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
