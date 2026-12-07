use std::io::IsTerminal;

use anyhow::{Context, Result};
use tracing_appender::{
    non_blocking::WorkerGuard,
    rolling::{RollingFileAppender, Rotation},
};
use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};

use crate::config::LogConfig;

/// Initialise les logs vers la console et vers des fichiers à rotation quotidienne.
///
/// Seuls les `log_retention_days` fichiers les plus récents sont conservés.
/// Le `WorkerGuard` retourné doit rester en vie jusqu'à la fin du programme
/// pour garantir l'écriture des derniers logs sur disque.
pub fn init(cfg: &LogConfig) -> Result<WorkerGuard> {
    let filter = EnvFilter::try_new(&cfg.log_level)
        .with_context(|| format!("LOG_LEVEL invalide : {:?}", cfg.log_level))?;

    std::fs::create_dir_all(&cfg.log_dir).with_context(|| {
        format!(
            "Impossible de créer le répertoire de logs {}",
            cfg.log_dir.display()
        )
    })?;

    let file_appender = RollingFileAppender::builder()
        .rotation(Rotation::DAILY)
        .filename_prefix(env!("CARGO_PKG_NAME"))
        .filename_suffix("log")
        .max_log_files(cfg.log_retention_days.into())
        .build(&cfg.log_dir)
        .context("Impossible d'initialiser l'écriture des logs sur disque")?;
    let (file_writer, guard) = tracing_appender::non_blocking(file_appender);

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt::layer().with_ansi(std::io::stdout().is_terminal()))
        .with(fmt::layer().with_ansi(false).with_writer(file_writer))
        .try_init()
        .context("Le système de logs est déjà initialisé")?;

    Ok(guard)
}
