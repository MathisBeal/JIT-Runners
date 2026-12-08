use std::{convert::Infallible, fmt, net::SocketAddr, path::PathBuf, str::FromStr, time::Duration};

use anyhow::{Result, bail};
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

    /// Profils label=image séparés par des virgules (remplace JOB_LABEL et RUNNER_IMAGE)
    #[arg(long, env = "RUNNER_IMAGES", value_delimiter = ',')]
    pub runner_images: Option<Vec<RunnerProfile>>,

    /// Label de job déclenchant la création d'un runner JIT
    #[arg(long, env = "JOB_LABEL", default_value = "jit")]
    pub job_label: String,

    /// Labels des runners en mode image unique ; ignorés si RUNNER_IMAGES est défini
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
    pub fn profiles(&self) -> Result<Vec<RunnerProfile>> {
        let Some(profiles) = &self.runner_images else {
            return Ok(vec![RunnerProfile {
                label: self.job_label.clone(),
                image: self.runner_image.clone(),
            }]);
        };
        if profiles.is_empty() {
            bail!("RUNNER_IMAGES doit contenir au moins un profil label=image");
        }
        for (index, profile) in profiles.iter().enumerate() {
            profile.validate()?;
            if ["self-hosted", "linux"]
                .iter()
                .any(|label| profile.label.eq_ignore_ascii_case(label))
            {
                bail!("Label de profil réservé : {}", profile.label);
            }
            if profiles[..index]
                .iter()
                .any(|other| other.label.eq_ignore_ascii_case(&profile.label))
            {
                bail!("Label de profil dupliqué : {}", profile.label);
            }
        }
        Ok(profiles.clone())
    }

    pub fn labels_for(&self, profile: &RunnerProfile) -> Vec<String> {
        if self.runner_images.is_none() {
            return self.runner_labels.clone();
        }
        vec!["self-hosted".into(), "linux".into(), profile.label.clone()]
    }

    pub fn memory_bytes(&self) -> i64 {
        self.runner_memory_mb * 1024 * 1024
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.runner_timeout_minutes * 60)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerProfile {
    pub label: String,
    pub image: String,
}

impl RunnerProfile {
    fn validate(&self) -> Result<()> {
        if self.label.is_empty()
            || self.image.is_empty()
            || self.label.chars().any(char::is_whitespace)
            || self.image.chars().any(char::is_whitespace)
            || self.label.contains('=')
            || self.image.contains('=')
        {
            bail!("Profil invalide : utiliser label=image sans espaces ni champs vides");
        }
        Ok(())
    }
}

impl FromStr for RunnerProfile {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let (label, image) = value
            .split_once('=')
            .ok_or("Profil invalide : utiliser label=image")?;
        let profile = Self {
            label: label.to_owned(),
            image: image.to_owned(),
        };
        profile.validate().map_err(|e| e.to_string())?;
        Ok(profile)
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        runner: RunnerConfig,
    }

    fn runner_config() -> RunnerConfig {
        RunnerConfig {
            max_concurrent_runners: 2,
            runner_image: "runner:legacy".into(),
            runner_images: None,
            job_label: "custom".into(),
            runner_labels: vec!["self-hosted".into(), "custom".into()],
            runner_group_id: 1,
            runner_memory_mb: 4096,
            runner_work_tmpfs_size: "2G".into(),
            runner_timeout_minutes: 360,
        }
    }

    #[test]
    fn secret_is_redacted_in_debug() {
        let secret: Secret = "super-secret".parse().unwrap();
        assert_eq!(format!("{secret:?}"), "Secret(***)");
        assert_eq!(secret.expose(), "super-secret");
    }

    #[test]
    fn profiles_validate_and_preserve_legacy_configuration() {
        for invalid in [
            "",
            "jit",
            "=image",
            "jit=",
            "jit=bad image",
            "jit=image=other",
        ] {
            assert!(invalid.parse::<RunnerProfile>().is_err(), "{invalid}");
        }
        let mut cfg = runner_config();
        let profiles = cfg.profiles().unwrap();
        assert_eq!(profiles, ["custom=runner:legacy".parse().unwrap()]);
        assert_eq!(cfg.labels_for(&profiles[0]), cfg.runner_labels);
        cfg.runner_images = Some(vec!["jit=one".parse().unwrap(), "JIT=two".parse().unwrap()]);
        assert!(cfg.profiles().is_err());
        cfg.runner_images = Some(vec!["LINUX=one".parse().unwrap()]);
        assert!(cfg.profiles().is_err());
        cfg.runner_images = Some(vec!["Self-Hosted=one".parse().unwrap()]);
        assert!(cfg.profiles().is_err());
        cfg.runner_images = Some(vec![]);
        assert!(cfg.profiles().is_err());
    }

    #[test]
    fn clap_parses_profile_list_and_reports_invalid_entries() {
        let cli = TestCli::try_parse_from([
            "test",
            "--runner-images",
            "jit=example:1,jit-rust=example:2",
        ])
        .unwrap();
        let profiles = cli.runner.profiles().unwrap();
        assert_eq!(profiles.len(), 2);
        assert_eq!(profiles[1].label, "jit-rust");
        assert_eq!(profiles[1].image, "example:2");
        assert!(TestCli::try_parse_from(["test", "--runner-images", "jit=example:1,"]).is_err());
    }
}
