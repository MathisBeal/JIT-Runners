use anyhow::{Context, Result};
use bollard::Docker;
use tracing::{info, warn};

use crate::{
    config::AppConfig, docker::DockerRuntime, github::GitHubClient, queue::JobStore,
    runner::ContainerRuntime,
};

/// Vérifie la configuration, la clé privée, l'authentification GitHub App et l'accès à Docker.
pub async fn run(cfg: AppConfig) -> Result<()> {
    let profiles = cfg
        .runner
        .profiles()
        .context("Configuration des profils invalide")?;
    info!("Vérification de l'environnement gh-jit-orchestrator");
    info!(
        app_id = cfg.github_app_id,
        installation_id = cfg.github_installation_id,
        "Configuration chargée"
    );

    check_private_key_permissions(&cfg)?;
    JobStore::verify_path(&cfg.queue_path)?;
    info!(path = %cfg.queue_path.display(), "Stockage de la file accessible");

    let github = GitHubClient::new(&cfg)?;
    github.installation_token().await?;
    info!("Authentification GitHub App validée (token d'installation obtenu)");
    let repos = github.repositories().await?;
    if repos.is_empty() {
        warn!("Aucun dépôt accessible à cette installation GitHub App");
    }
    for repo in &repos {
        github.check_actions_access(repo).await?;
        github.check_runner_access(repo).await?;
    }
    info!(
        count = repos.len(),
        "Accès en lecture aux workflows et runners des dépôts vérifié"
    );
    warn!(
        "La permission Administration en écriture ne peut pas être vérifiée sans créer de runner"
    );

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

    let runtime = DockerRuntime::new(docker);
    for profile in profiles {
        info!(
            profile = %profile.label,
            aliases = ?profile.aliases,
            refresh_cron = ?profile.refresh_cron,
            max_concurrent = profile.max_concurrent.unwrap_or(cfg.runner.max_concurrent_runners),
            memory_mb = profile.memory_mb.unwrap_or(cfg.runner.runner_memory_mb),
            work_tmpfs_size = profile.work_tmpfs_size.as_deref().unwrap_or(&cfg.runner.runner_work_tmpfs_size),
            exclusive = profile.exclusive,
            "Profil runner configuré (cron en UTC)"
        );
        if runtime.image_exists(&profile.image).await? {
            info!(profile = %profile.label, image = %profile.image, "Image runner présente localement");
        } else {
            warn!(
                profile = %profile.label,
                image = %profile.image,
                "Image runner absente localement, elle sera téléchargée au démarrage du serveur"
            );
        }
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
