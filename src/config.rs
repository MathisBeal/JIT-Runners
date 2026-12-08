use std::{
    collections::BTreeMap,
    convert::Infallible,
    fmt, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

#[derive(Clone, Deserialize)]
#[serde(transparent)]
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

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogConfig {
    #[serde(rename = "directory")]
    pub log_dir: PathBuf,
    #[serde(rename = "retention_days")]
    pub log_retention_days: u16,
    #[serde(rename = "level")]
    pub log_level: String,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            log_dir: "logs".into(),
            log_retention_days: 7,
            log_level: "info".into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub webhook_secret: Secret,
    pub github_app_id: String,
    pub github_installation_id: u64,
    pub private_key_path: PathBuf,
    pub github_api_url: String,
    pub bind_addr: SocketAddr,
    pub runner: RunnerConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RunnerConfig {
    #[serde(rename = "max_concurrent")]
    pub max_concurrent_runners: u32,
    #[serde(rename = "group_id")]
    pub runner_group_id: u64,
    #[serde(rename = "memory_mb")]
    pub runner_memory_mb: i64,
    #[serde(rename = "work_tmpfs_size")]
    pub runner_work_tmpfs_size: String,
    #[serde(rename = "timeout_minutes")]
    pub runner_timeout_minutes: u64,
    #[serde(skip)]
    pub runner_images: Vec<RunnerProfile>,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_runners: 2,
            runner_group_id: 1,
            runner_memory_mb: 4096,
            runner_work_tmpfs_size: "2G".into(),
            runner_timeout_minutes: 360,
            runner_images: Vec::new(),
        }
    }
}

impl RunnerConfig {
    pub fn profiles(&self) -> Result<Vec<RunnerProfile>> {
        if self.runner_images.is_empty() {
            bail!("Définissez au moins un profil dans [profiles]");
        }
        for (index, profile) in self.runner_images.iter().enumerate() {
            if profile.label.is_empty()
                || profile.label.chars().any(char::is_whitespace)
                || profile.image.is_empty()
                || profile.image.chars().any(char::is_whitespace)
            {
                bail!("Les noms de profil et les images doivent être non vides et sans espaces");
            }
            if ["self-hosted", "linux"]
                .iter()
                .any(|label| profile.label.eq_ignore_ascii_case(label))
            {
                bail!("Label de profil réservé : {}", profile.label);
            }
            if self.runner_images[..index]
                .iter()
                .any(|other| other.label.eq_ignore_ascii_case(&profile.label))
            {
                bail!("Label de profil dupliqué : {}", profile.label);
            }
        }
        Ok(self.runner_images.clone())
    }

    pub fn labels_for(&self, profile: &RunnerProfile) -> Vec<String> {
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    image: String,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ServerFile {
    bind_addr: SocketAddr,
}

impl Default for ServerFile {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 8000)),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GitHubFile {
    webhook_secret: Secret,
    app_id: String,
    installation_id: u64,
    #[serde(default = "default_private_key_path")]
    private_key_path: PathBuf,
    #[serde(default = "default_github_api_url")]
    api_url: String,
}

fn default_private_key_path() -> PathBuf {
    "/opt/github-orchestrator/private-key.pem".into()
}

fn default_github_api_url() -> String {
    "https://api.github.com".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    github: GitHubFile,
    profiles: BTreeMap<String, ProfileFile>,
    #[serde(default)]
    server: ServerFile,
    #[serde(default)]
    runners: RunnerConfig,
    #[serde(default)]
    logs: LogConfig,
}

pub struct Config {
    pub app: AppConfig,
    pub log: LogConfig,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("Impossible de lire la configuration {}", path.display()))?;
        Self::parse(&contents)
            .with_context(|| format!("Configuration invalide dans {}", path.display()))
    }

    fn parse(contents: &str) -> Result<Self> {
        let file: ConfigFile = toml::from_str(contents).map_err(|error: toml::de::Error| {
            let position = error.span().map_or_else(String::new, |span| {
                let before = &contents[..span.start];
                let line = before.bytes().filter(|byte| *byte == b'\n').count() + 1;
                format!(" (ligne {line})")
            });
            let detail = if error.message().starts_with("missing field `") {
                format!(" : {}", error.message())
            } else {
                String::new()
            };
            anyhow::anyhow!("TOML invalide ou champs incorrects{position}{detail}")
        })?;

        if file.github.webhook_secret.expose().trim().is_empty()
            || file.github.app_id.trim().is_empty()
            || file.github.installation_id == 0
        {
            bail!(
                "github.webhook_secret, github.app_id et github.installation_id sont obligatoires"
            );
        }
        if file.runners.max_concurrent_runners == 0
            || file.runners.max_concurrent_runners as usize > tokio::sync::Semaphore::MAX_PERMITS
        {
            bail!(
                "runners.max_concurrent doit être supérieur à zéro et compatible avec le système"
            );
        }
        if !(6..=i64::MAX / (1024 * 1024)).contains(&file.runners.runner_memory_mb) {
            bail!(
                "runners.memory_mb doit être supérieur ou égal à 6 et ne pas dépasser la limite Docker"
            );
        }
        if file.runners.runner_timeout_minutes == 0
            || file.runners.runner_timeout_minutes > u64::MAX / 60
        {
            bail!("runners.timeout_minutes doit être une durée valide et non nulle");
        }
        if file.runners.runner_work_tmpfs_size.trim().is_empty() {
            bail!("runners.work_tmpfs_size ne peut pas être vide");
        }
        if file.logs.log_retention_days == 0 {
            bail!("logs.retention_days doit être supérieur à zéro");
        }
        tracing_subscriber::EnvFilter::try_new(&file.logs.log_level)
            .context("Filtre logs.level invalide")?;

        let mut runner = file.runners;
        runner.runner_images = file
            .profiles
            .into_iter()
            .map(|(label, profile)| RunnerProfile {
                label,
                image: profile.image,
            })
            .collect();
        runner.profiles()?;
        Ok(Self {
            app: AppConfig {
                webhook_secret: file.github.webhook_secret,
                github_app_id: file.github.app_id,
                github_installation_id: file.github.installation_id,
                private_key_path: file.github.private_key_path,
                github_api_url: file.github.api_url,
                bind_addr: file.server.bind_addr,
                runner,
            },
            log: file.logs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str = r#"
[github]
webhook_secret = "a-secret"
app_id = "123"
installation_id = 42
[profiles.jit]
image = "runner:latest"
[profiles.jit-rust]
image = "runner:rust"
"#;

    #[test]
    fn parses_profiles_defaults_and_redacts_secret() {
        let config = Config::parse(VALID).unwrap();
        assert_eq!(config.app.runner.profiles().unwrap().len(), 2);
        assert_eq!(config.app.runner.memory_bytes(), 4096 * 1024 * 1024);
        assert_eq!(config.log.log_retention_days, 7);
        assert_eq!(format!("{:?}", config.app.webhook_secret), "Secret(***)");
        let example = Config::parse(include_str!("../config.example.toml")).unwrap();
        assert_eq!(example.app.runner.profiles().unwrap()[0].label, "jit");
        assert_eq!(
            example.log.log_dir,
            PathBuf::from("/var/log/gh-jit-orchestrator")
        );
    }

    #[test]
    fn parses_explicit_server_runner_and_log_settings() {
        let contents = format!(
            "{VALID}\n[server]\nbind_addr = '127.0.0.1:8080'\n\
             [runners]\nmax_concurrent = 3\ngroup_id = 4\nmemory_mb = 8192\n\
             work_tmpfs_size = '4G'\ntimeout_minutes = 15\n\
             [logs]\ndirectory = '/tmp/jit-logs'\nretention_days = 4\nlevel = 'debug'\n"
        );
        let cfg = Config::parse(&contents).unwrap();
        assert_eq!(cfg.app.bind_addr.port(), 8080);
        assert_eq!(cfg.app.runner.max_concurrent_runners, 3);
        assert_eq!(cfg.app.runner.runner_group_id, 4);
        assert_eq!(cfg.app.runner.memory_bytes(), 8192 * 1024 * 1024);
        assert_eq!(cfg.app.runner.runner_work_tmpfs_size, "4G");
        assert_eq!(cfg.app.runner.timeout(), Duration::from_secs(900));
        assert_eq!(cfg.log.log_dir, PathBuf::from("/tmp/jit-logs"));
        assert_eq!(cfg.log.log_retention_days, 4);
        assert_eq!(cfg.log.log_level, "debug");
    }

    #[test]
    fn rejects_invalid_profiles_and_limits() {
        for invalid in [
            VALID.replace("[profiles.jit-rust]", "[profiles.JIT]"),
            VALID.replace("[profiles.jit-rust]", "[profiles.linux]"),
            VALID.replace("runner:rust", ""),
            format!("{VALID}\n[runners]\nmax_concurrent = 0\n"),
            format!("{VALID}\n[runners]\nmemory_mb = 9223372036854775807\n"),
            format!("{VALID}\n[runners]\ntimeout_minutes = 0\n"),
            format!("{VALID}\n[logs]\nretention_days = 0\n"),
            format!("{VALID}\n[logs]\nunknown = 1\n"),
            "[github]\nwebhook_secret = 'secret'\napp_id = '123'\ninstallation_id = 42\n[profiles]\n".to_string(),
        ] {
            assert!(Config::parse(&invalid).is_err());
        }
    }

    #[test]
    fn parse_errors_do_not_expose_secret() {
        let invalid = VALID.replace("installation_id = 42", "installation_id = \"a-secret\"");
        let error = Config::parse(&invalid).err().unwrap().to_string();
        assert!(!error.contains("a-secret"));
    }
}
