use anyhow::{Context, Result};
use bollard::{Docker, query_parameters::InspectImageOptions};
use tracing::{info, warn};

use crate::{config::AppConfig, github::GitHubClient};

/// Vérifie la configuration, la clé privée, l'authentification GitHub App et l'accès à Docker.
pub async fn run(cfg: AppConfig) -> Result<()> {
    info!("Vérification de l'environnement gh-jit-orchestrator");
    info!(
        app_id = cfg.github_app_id,
        installation_id = cfg.github_installation_id,
        "Configuration chargée"
    );

    check_private_key_permissions(&cfg)?;

    let github = GitHubClient::new(&cfg)?;
    github.installation_token().await?;
    info!("Authentification GitHub App validée (token d'installation obtenu)");

    let docker =
        Docker::connect_with_local_defaults().context("Impossible de joindre le démon Docker")?;
    let version = docker
        .version()
        .await
        .context("Le démon Docker ne répond pas")?;
    info!(
        engine = version.version.unwrap_or_default(),
        "Connexion Docker OK"
    );

    let image = &cfg.runner.runner_image;
    if docker
        .inspect_image(image, None::<InspectImageOptions>)
        .await
        .is_ok()
    {
        info!(image, "Image runner présente localement");
    } else {
        warn!(
            image,
            "Image runner absente localement, elle sera téléchargée au démarrage du serveur"
        );
    }

    info!("Tout est prêt pour le démarrage");
    Ok(())
}

fn check_private_key_permissions(cfg: &AppConfig) -> Result<()> {
    let meta = std::fs::metadata(&cfg.private_key_path).with_context(|| {
        format!(
            "Clé privée introuvable : {}",
            cfg.private_key_path.display()
        )
    })?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            warn!(
                path = ?cfg.private_key_path,
                mode = format!("{mode:o}"),
                "Permissions de la clé privée trop larges, recommandé : 600"
            );
        } else {
            info!("Permissions de la clé privée conformes");
        }
    }
    #[cfg(not(unix))]
    let _ = meta;

    Ok(())
}
