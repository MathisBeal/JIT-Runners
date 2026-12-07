mod config;
mod docker;
mod github;
mod logging;
mod runner;
mod server;
mod verify;
mod webhook;

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tracing::{error, warn};

use crate::config::{AppConfig, LogConfig};

#[derive(Parser)]
#[command(
    version,
    about = "Orchestrateur de runners GitHub Actions éphémères (JIT)"
)]
struct Cli {
    #[command(flatten)]
    log: LogConfig,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Vérifie la configuration, la clé privée, Docker et l'authentification GitHub App
    Verify(AppConfig),
    /// Démarre le serveur webhook
    Serve(AppConfig),
}

#[tokio::main]
async fn main() -> ExitCode {
    // Chargé avant le parsing pour que clap lise les variables du fichier `.env`.
    let dotenv = dotenvy::dotenv();
    let cli = Cli::parse();

    // `verify` est un diagnostic ponctuel : inutile (et parfois impossible) d'écrire sur disque.
    let to_file = matches!(cli.command, Command::Serve(_));
    let _log_guard = match logging::init(&cli.log, to_file) {
        Ok(guard) => guard,
        Err(e) => {
            eprintln!("Erreur d'initialisation des logs : {e:#}");
            return ExitCode::FAILURE;
        }
    };

    if let Err(e) = dotenv
        && !e.not_found()
    {
        warn!("Fichier .env ignoré : {e}");
    }

    let result = match cli.command {
        Command::Verify(cfg) => verify::run(cfg).await,
        Command::Serve(cfg) => server::run(cfg).await,
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}
