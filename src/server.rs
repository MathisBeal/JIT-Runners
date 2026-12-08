use std::sync::Arc;

use anyhow::{Context, Result};
use bollard::Docker;
use tokio::{net::TcpListener, sync::mpsc};
use tracing::info;

use crate::{
    config::AppConfig,
    docker::DockerRuntime,
    github::GitHubClient,
    runner::RunnerManager,
    webhook::{self, AppState},
};

/// Démarre le serveur webhook et le dispatcher de runners jusqu'à réception d'un signal d'arrêt.
pub async fn run(cfg: AppConfig) -> Result<()> {
    let profiles = cfg
        .runner
        .profiles()
        .context("Configuration des profils invalide")?;
    let docker =
        Docker::connect_with_local_defaults().context("Impossible de joindre le démon Docker")?;
    docker
        .ping()
        .await
        .context("Le démon Docker ne répond pas")?;

    let github = GitHubClient::new(&cfg)?;
    let runners = Arc::new(RunnerManager::new(
        DockerRuntime::new(docker),
        github,
        cfg.runner.clone(),
        profiles.clone(),
    ));
    runners.ensure_images().await?;
    // Les tâches de supervision repartent en arrière-plan ; leurs handles ne sont pas nécessaires.
    drop(runners.recover_containers().await?);
    runners.spawn_refresh_tasks()?;

    let (jobs_tx, jobs_rx) = mpsc::unbounded_channel();
    tokio::spawn(Arc::clone(&runners).dispatch(jobs_rx));

    let state = Arc::new(AppState {
        webhook_secret: cfg.webhook_secret,
        profiles,
        jobs: jobs_tx,
    });

    let listener = TcpListener::bind(cfg.bind_addr)
        .await
        .with_context(|| format!("Impossible d'écouter sur {}", cfg.bind_addr))?;
    info!(
        addr = %cfg.bind_addr,
        max_runners = cfg.runner.max_concurrent_runners,
        "Orchestrateur JIT en écoute"
    );

    axum::serve(listener, webhook::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("Erreur du serveur HTTP")?;

    info!("Orchestrateur arrêté, les runners en cours seront repris au prochain démarrage");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("installation du handler Ctrl+C");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installation du handler SIGTERM")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    info!("Signal d'arrêt reçu");
}
