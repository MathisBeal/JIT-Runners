use std::{
    fs,
    io::{self, IsTerminal},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result};
use tracing::{debug, info, warn};
use tracing_appender::{
    non_blocking::WorkerGuard,
    rolling::{RollingFileAppender, Rotation},
};
use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};

use crate::config::LogConfig;

const FILE_PREFIX: &str = env!("CARGO_PKG_NAME");
const FILE_SUFFIX: &str = "log";
const PURGE_INTERVAL: Duration = Duration::from_hours(1);

/// Initialise les logs vers la console et, si `to_file` est vrai, vers des fichiers
/// à rotation quotidienne conservés au maximum `log_retention_days` jours.
///
/// Le `WorkerGuard` retourné doit rester en vie jusqu'à la fin du programme
/// pour garantir l'écriture des derniers logs sur disque.
pub fn init(cfg: &LogConfig, to_file: bool) -> Result<Option<WorkerGuard>> {
    let filter = EnvFilter::try_new(&cfg.log_level)
        .with_context(|| format!("logs.level invalide : {:?}", cfg.log_level))?;
    let console = fmt::layer().with_ansi(std::io::stdout().is_terminal());

    if !to_file {
        tracing_subscriber::registry()
            .with(filter)
            .with(console)
            .try_init()
            .context("Le système de logs est déjà initialisé")?;
        return Ok(None);
    }

    std::fs::create_dir_all(&cfg.log_dir).with_context(|| {
        format!(
            "Impossible de créer le répertoire de logs {}",
            cfg.log_dir.display()
        )
    })?;

    let file_appender = file_appender(cfg)?;
    let (file_writer, guard) = tracing_appender::non_blocking(file_appender);

    tracing_subscriber::registry()
        .with(filter)
        .with(console)
        .with(fmt::layer().with_ansi(false).with_writer(file_writer))
        .try_init()
        .context("Le système de logs est déjà initialisé")?;

    spawn_retention_task(cfg.log_dir.clone(), retention(cfg.log_retention_days));
    Ok(Some(guard))
}

fn file_appender(cfg: &LogConfig) -> Result<RollingFileAppender> {
    RollingFileAppender::builder()
        .rotation(Rotation::DAILY)
        .filename_prefix(FILE_PREFIX)
        .filename_suffix(FILE_SUFFIX)
        .build(&cfg.log_dir)
        .context("Impossible d'initialiser l'écriture des logs sur disque")
}

fn retention(days: u16) -> Duration {
    Duration::from_hours(u64::from(days) * 24)
}

/// Purge les fichiers de logs trop anciens au démarrage puis toutes les heures.
fn spawn_retention_task(dir: PathBuf, retention: Duration) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(PURGE_INTERVAL);
        loop {
            interval.tick().await;
            let dir = dir.clone();
            match tokio::task::spawn_blocking(move || purge_old_logs(&dir, retention)).await {
                Ok(Ok(0)) => {}
                Ok(Ok(removed)) => info!(removed, "Anciens fichiers de logs supprimés"),
                Ok(Err(e)) => warn!("Purge des anciens logs impossible : {e}"),
                Err(e) => warn!("Tâche de purge des logs interrompue : {e}"),
            }
        }
    });
}

/// Supprime les fichiers de logs de l'application non modifiés depuis plus de `retention`.
///
/// Se base sur la date de dernière écriture : un fichier n'est supprimé que si sa dernière
/// ligne a plus de `retention`, même si l'application a été arrêtée entre-temps.
pub fn purge_old_logs(dir: &Path, retention: Duration) -> io::Result<usize> {
    let Some(cutoff) = SystemTime::now().checked_sub(retention) else {
        return Ok(0);
    };
    let mut removed = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !is_log_file(&entry.file_name().to_string_lossy()) {
            continue;
        }
        let meta = entry.metadata()?;
        if !meta.is_file() || meta.modified()? >= cutoff {
            continue;
        }
        let path = entry.path();
        match fs::remove_file(&path) {
            Ok(()) => {
                debug!(path = %path.display(), "Fichier de logs expiré supprimé");
                removed += 1;
            }
            Err(e) => warn!(path = %path.display(), "Suppression impossible : {e}"),
        }
    }
    Ok(removed)
}

fn is_log_file(name: &str) -> bool {
    name.strip_prefix(FILE_PREFIX)
        .and_then(|rest| rest.strip_prefix('.'))
        .and_then(|rest| rest.strip_suffix(".log"))
        .is_some_and(|date| {
            let bytes = date.as_bytes();
            bytes.len() == 10
                && bytes[4] == b'-'
                && bytes[7] == b'-'
                && bytes
                    .iter()
                    .enumerate()
                    .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
                && chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok()
        })
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use super::*;

    const DAY: Duration = Duration::from_hours(24);

    fn touch(dir: &Path, name: &str, age: Duration) -> PathBuf {
        let path = dir.join(name);
        File::create(&path)
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
        path
    }

    #[test]
    fn purges_only_expired_application_logs() {
        let dir = tempfile::tempdir().unwrap();
        let today = touch(
            dir.path(),
            "gh-jit-orchestrator.2026-12-07.log",
            Duration::ZERO,
        );
        let recent = touch(dir.path(), "gh-jit-orchestrator.2026-12-01.log", 6 * DAY);
        let expired = touch(dir.path(), "gh-jit-orchestrator.2026-11-30.log", 8 * DAY);
        let foreign = touch(dir.path(), "other.2026-11-01.log", 30 * DAY);
        let backup = touch(dir.path(), "gh-jit-orchestrator.backup.log", 30 * DAY);

        assert_eq!(purge_old_logs(dir.path(), retention(7)).unwrap(), 1);
        assert!(today.exists() && recent.exists() && foreign.exists() && backup.exists());
        assert!(!expired.exists());
    }

    #[test]
    fn purges_logs_left_during_downtime() {
        // Service arrêté 3 semaines : peu de fichiers, mais tous trop vieux.
        let dir = tempfile::tempdir().unwrap();
        let old = [
            touch(dir.path(), "gh-jit-orchestrator.2026-11-10.log", 27 * DAY),
            touch(dir.path(), "gh-jit-orchestrator.2026-11-15.log", 22 * DAY),
        ];
        let current = touch(
            dir.path(),
            "gh-jit-orchestrator.2026-12-07.log",
            Duration::ZERO,
        );

        assert_eq!(purge_old_logs(dir.path(), retention(7)).unwrap(), 2);
        assert!(old.iter().all(|p| !p.exists()));
        assert!(current.exists());
    }

    #[test]
    fn recognizes_only_rotated_log_files() {
        assert!(is_log_file("gh-jit-orchestrator.2026-12-07.log"));
        assert!(!is_log_file("gh-jit-orchestrator.log.bak"));
        assert!(!is_log_file("gh-jit-orchestrator-other.2026-12-07.log"));
        assert!(!is_log_file("notes.log"));
        assert!(!is_log_file("gh-jit-orchestrator.backup.log"));
        assert!(!is_log_file("gh-jit-orchestrator.2026-02-31.log"));
    }

    #[test]
    fn appender_does_not_prune_unrelated_files() {
        let dir = tempfile::tempdir().unwrap();
        let backup = touch(dir.path(), "gh-jit-orchestrator.backup.log", 30 * DAY);
        let cfg = LogConfig {
            log_dir: dir.path().into(),
            log_retention_days: 1,
            ..Default::default()
        };
        let _appender = file_appender(&cfg).unwrap();
        assert!(backup.exists());
    }
}
