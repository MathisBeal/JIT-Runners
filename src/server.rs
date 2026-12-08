use std::sync::Arc;

use anyhow::{Context, Result};
use bollard::Docker;
use tokio::{net::TcpListener, sync::mpsc};
use tracing::{error, info};

use crate::{
    config::AppConfig,
    docker::DockerRuntime,
    github::GitHubClient,
    queue::JobStore,
    runner::RunnerManager,
    webhook::{self, AppState},
};

/// Démarre le serveur webhook et le dispatcher de runners jusqu'à réception d'un signal d'arrêt.
pub async fn run(cfg: AppConfig) -> Result<()> {
    let profiles = cfg
        .runner
        .profiles()
        .context("Configuration des profils invalide")?;
    let store =
        Arc::new(JobStore::open(&cfg.queue_path).context("Impossible d'ouvrir la file des jobs")?);
    let docker =
        Docker::connect_with_local_defaults().context("Impossible de joindre le démon Docker")?;
    docker
        .ping()
        .await
        .context("Le démon Docker ne répond pas")?;

    let github = GitHubClient::new(&cfg)?;
    let runners = Arc::new(RunnerManager::new(
        DockerRuntime::new(docker),
        github.clone(),
        cfg.runner.clone(),
        profiles.clone(),
    ));
    runners.ensure_images().await?;
    // Les tâches de supervision repartent en arrière-plan ; leurs handles ne sont pas nécessaires.
    drop(runners.recover_containers_with_store(Some(&store)).await?);
    runners.spawn_refresh_tasks()?;

    let (jobs_tx, jobs_rx) = mpsc::unbounded_channel();
    let dispatcher =
        tokio::spawn(Arc::clone(&runners).dispatch_persistent(jobs_rx, Arc::clone(&store)));

    let reconcile_interval = std::time::Duration::from_secs(cfg.reconcile_minutes * 60);
    let health = Arc::new(webhook::HealthState::new(reconcile_interval));
    let health_store = Arc::clone(&store);
    let sqlite_health = Arc::clone(&health);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let store = Arc::clone(&health_store);
            let result = tokio::task::spawn_blocking(move || store.check_writable()).await;
            match result {
                Ok(Ok(())) => sqlite_health.record_sqlite(true),
                Ok(Err(e)) => {
                    error!("Vérification d'écriture SQLite échouée : {e:#}");
                    sqlite_health.record_sqlite(false);
                }
                Err(e) => {
                    error!("Tâche de vérification SQLite arrêtée : {e}");
                    sqlite_health.record_sqlite(false);
                }
            }
        }
    });

    let reconcile_store = Arc::clone(&store);
    let reconcile_profiles = profiles.clone();
    let reconcile_tx = jobs_tx.clone();
    let reconcile_health = Arc::clone(&health);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(reconcile_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let mut healthy = true;
            match github.repositories().await {
                Ok(repos) => {
                    for repo in repos {
                        let jobs = match github.queued_jobs(&repo).await {
                            Ok(jobs) => jobs,
                            Err(e) => {
                                healthy = false;
                                error!(
                                    repo,
                                    "Réconciliation échouée, nouvelle tentative à la prochaine occurrence : {e:#}"
                                );
                                continue;
                            }
                        };
                        for discovered in jobs {
                            let Some(job) = webhook::select_job(
                                discovered.repo,
                                discovered.job_id,
                                &discovered.labels,
                                &reconcile_profiles,
                            ) else {
                                continue;
                            };
                            match reconcile_store.enqueue(&job) {
                                Ok(true) => {
                                    info!(job_id = job.job_id, repo = %job.repo, "Job retrouvé via GitHub");
                                    if reconcile_tx.send(job).is_err() {
                                        error!("Dispatcher indisponible pendant la réconciliation");
                                        reconcile_health.record_github(false);
                                        return;
                                    }
                                }
                                Ok(false) => {}
                                Err(e) => {
                                    healthy = false;
                                    error!("Enregistrement du job retrouvé impossible : {e:#}")
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    healthy = false;
                    error!(
                        "Liste des dépôts GitHub inaccessible, nouvelle tentative à la prochaine occurrence : {e:#}"
                    );
                }
            }
            reconcile_health.record_github(healthy);
        }
    });

    let state = Arc::new(AppState {
        webhook_secret: cfg.webhook_secret,
        profiles,
        jobs: jobs_tx,
        store,
        health,
    });

    let listener = TcpListener::bind(cfg.bind_addr)
        .await
        .with_context(|| format!("Impossible d'écouter sur {}", cfg.bind_addr))?;
    info!(
        addr = %cfg.bind_addr,
        max_runners = cfg.runner.max_concurrent_runners,
        "Orchestrateur JIT en écoute"
    );

    tokio::select! {
        result = async {
            axum::serve(listener, webhook::router(state))
                .with_graceful_shutdown(shutdown_signal())
                .await
        } => result.context("Erreur du serveur HTTP")?,
        result = dispatcher => anyhow::bail!("Dispatcher des jobs arrêté : {result:?}"),
    }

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
