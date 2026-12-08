mod config;
mod docker;
mod github;
mod logging;
mod queue;
mod runner;
mod server;
mod verify;
mod webhook;

use std::{path::PathBuf, process::ExitCode};

use clap::{Parser, Subcommand};
use tracing::error;
#[cfg(unix)]
use tracing::warn;

use crate::config::Config;

#[derive(Parser)]
#[command(
    version,
    about = "YEET Runner - orchestrateur de runners GitHub Actions éphémères (JIT)"
)]
struct Cli {
    /// Chemin du fichier TOML (désactiver le tmpfs avec runners.work_tmpfs_size = "0")
    #[arg(long, default_value = "config.toml", global = true)]
    config: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Vérifie la configuration, la clé privée, Docker et l'authentification GitHub App
    Verify,
    /// Démarre le serveur webhook
    Serve,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let cfg = match Config::load(&cli.config) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("{e:#}");
            return ExitCode::FAILURE;
        }
    };

    // `verify` est un diagnostic ponctuel : inutile (et parfois impossible) d'écrire sur disque.
    let to_file = matches!(cli.command, Command::Serve);
    let _log_guard = match logging::init(&cfg.log, to_file) {
        Ok(guard) => guard,
        Err(e) => {
            eprintln!("Erreur d'initialisation des logs : {e:#}");
            return ExitCode::FAILURE;
        }
    };

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        match std::fs::metadata(&cli.config) {
            Ok(meta) if meta.permissions().mode() & 0o077 != 0 => {
                warn!(path = %cli.config.display(), "Configuration contenant le secret accessible à d'autres utilisateurs ; permissions recommandées : 600");
            }
            Err(e) => {
                warn!(path = %cli.config.display(), "Impossible de vérifier les permissions : {e}")
            }
            _ => {}
        }
    }

    let result = match cli.command {
        Command::Verify => verify::run(cfg.app).await,
        Command::Serve => server::run(cfg.app).await,
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}
