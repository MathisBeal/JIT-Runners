use std::{convert::Infallible, fmt, net::SocketAddr, path::PathBuf, str::FromStr, time::Duration};

use clap::Args;

/// Chaîne sensible qui n'apparaît jamais en clair dans les logs ou le `Debug`.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

impl FromStr for Secret {
    type Err = Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.to_owned()))
    }
}

#[derive(Debug, Clone, Args)]
#[allow(clippy::struct_field_names)]
pub struct LogConfig {
    /// Répertoire des fichiers de logs (rotation quotidienne)
    #[arg(long, env = "LOG_DIR", default_value = "logs", global = true)]
    pub log_dir: PathBuf,

    /// Nombre de jours de logs conservés sur disque
    #[arg(
        long,
        env = "LOG_RETENTION_DAYS",
        default_value_t = 7,
        value_parser = clap::value_parser!(u16).range(1..),
        global = true
    )]
    pub log_retention_days: u16,

    /// Filtre de logs au format `tracing_subscriber::EnvFilter` (ex: `info`, `gh_jit_orchestrator=debug`)
    #[arg(long, env = "LOG_LEVEL", default_value = "info", global = true)]
    pub log_level: String,
}

#[derive(Debug, Clone, Args)]
pub struct AppConfig {
    /// Secret partagé du webhook GitHub (vérification HMAC SHA-256)
    #[arg(long, env = "WEBHOOK_SECRET", hide_env_values = true)]
    pub webhook_secret: Secret,

    /// ID (ou Client ID) de la GitHub App
    #[arg(long, env = "GITHUB_APP_ID")]
    pub github_app_id: String,

    /// ID d'installation de la GitHub App
    #[arg(long, env = "GITHUB_INSTALLATION_ID")]
    pub github_installation_id: u64,

    /// Clé privée PEM de la GitHub App
    #[arg(
        long,
        env = "PRIVATE_KEY_PATH",
        default_value = "/opt/github-orchestrator/private-key.pem"
    )]
    pub private_key_path: PathBuf,

    /// URL de l'API GitHub (à changer pour GitHub Enterprise Server)
    #[arg(long, env = "GITHUB_API_URL", default_value = "https://api.github.com")]
    pub github_api_url: String,

    /// Adresse d'écoute du serveur webhook
    #[arg(long, env = "BIND_ADDR", default_value = "127.0.0.1:8000")]
    pub bind_addr: SocketAddr,

    #[command(flatten)]
    pub runner: RunnerConfig,
}

#[derive(Debug, Clone, Args)]
pub struct RunnerConfig {
    /// Nombre maximum de runners exécutés simultanément
    #[arg(
        long,
        env = "MAX_CONCURRENT_RUNNERS",
        default_value_t = 2,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub max_concurrent_runners: u32,

    /// Image Docker du runner
    #[arg(
        long,
        env = "RUNNER_IMAGE",
        default_value = "ghcr.io/actions/actions-runner:latest"
    )]
    pub runner_image: String,

    /// Label de job déclenchant la création d'un runner JIT
    #[arg(long, env = "JOB_LABEL", default_value = "jit")]
    pub job_label: String,

    /// Labels attribués aux runners créés (séparés par des virgules)
    #[arg(
        long,
        env = "RUNNER_LABELS",
        value_delimiter = ',',
        default_value = "self-hosted,linux,jit"
    )]
    pub runner_labels: Vec<String>,

    /// ID du groupe de runners
    #[arg(long, env = "RUNNER_GROUP_ID", default_value_t = 1)]
    pub runner_group_id: u64,

    /// Limite mémoire d'un runner, en Mio
    #[arg(
        long,
        env = "RUNNER_MEMORY_MB",
        default_value_t = 4096,
        value_parser = clap::value_parser!(i64).range(6..)
    )]
    pub runner_memory_mb: i64,

    /// Taille du tmpfs monté sur le répertoire de travail du runner
    #[arg(long, env = "RUNNER_WORK_TMPFS_SIZE", default_value = "2G")]
    pub runner_work_tmpfs_size: String,

    /// Durée maximale d'exécution d'un runner avant destruction forcée, en minutes
    #[arg(
        long,
        env = "RUNNER_TIMEOUT_MINUTES",
        default_value_t = 360,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub runner_timeout_minutes: u64,
}

impl RunnerConfig {
    pub fn memory_bytes(&self) -> i64 {
        self.runner_memory_mb * 1024 * 1024
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.runner_timeout_minutes * 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_is_redacted_in_debug() {
        let secret: Secret = "super-secret".parse().unwrap();
        assert_eq!(format!("{secret:?}"), "Secret(***)");
        assert_eq!(secret.expose(), "super-secret");
    }
}
