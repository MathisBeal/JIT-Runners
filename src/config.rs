use std::{
    collections::{BTreeMap, HashMap},
    convert::Infallible,
    fmt, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use croner::Cron;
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
        let mut names = std::collections::HashSet::new();
        let mut images = HashMap::new();
        for profile in &self.runner_images {
            if profile.image.is_empty() || profile.image.chars().any(char::is_whitespace) {
                bail!(
                    "L'image du profil {} doit être non vide et sans espaces",
                    profile.label
                );
            }
            if let Some(previous) = images.insert(&profile.image, &profile.label) {
                bail!(
                    "L'image {} est utilisée par les profils {} et {} ; utilisez des alias pour partager un profil",
                    profile.image,
                    previous,
                    profile.label
                );
            }
            if profile.aliases.len() > 97 {
                bail!(
                    "Le profil {} dépasse la limite de 100 labels GitHub",
                    profile.label
                );
            }
            if profile.max_concurrent == Some(0) {
                bail!(
                    "profiles.{}.max_concurrent doit être supérieur à zéro",
                    profile.label
                );
            }
            if profile
                .memory_mb
                .is_some_and(|memory| !(6..=i64::MAX / (1024 * 1024)).contains(&memory))
            {
                bail!(
                    "profiles.{}.memory_mb doit être une limite Docker valide d'au moins 6 Mio",
                    profile.label
                );
            }
            if profile
                .work_tmpfs_size
                .as_ref()
                .is_some_and(|size| size.trim().is_empty())
            {
                bail!(
                    "profiles.{}.work_tmpfs_size ne peut pas être vide",
                    profile.label
                );
            }
            for name in profile.names() {
                if name.is_empty() || name.chars().any(char::is_whitespace) {
                    bail!("Les noms de profil et alias doivent être non vides et sans espaces");
                }
                if ["self-hosted", "linux"]
                    .iter()
                    .any(|reserved| name.eq_ignore_ascii_case(reserved))
                {
                    bail!("Label de profil ou alias réservé : {name}");
                }
                if !names.insert(name.to_ascii_lowercase()) {
                    bail!("Label de profil ou alias dupliqué : {name}");
                }
            }
            if let Some(expression) = &profile.refresh_cron {
                parse_refresh_cron(expression)
                    .with_context(|| format!("Cron invalide pour le profil {}", profile.label))?;
            }
        }
        Ok(self.runner_images.clone())
    }

    pub fn labels_for(&self, profile: &RunnerProfile) -> Vec<String> {
        let mut labels = vec!["self-hosted".into(), "linux".into(), profile.label.clone()];
        labels.extend(profile.aliases.iter().cloned());
        labels
    }

    pub fn memory_bytes(&self) -> i64 {
        self.runner_memory_mb * 1024 * 1024
    }

    pub fn profile_memory_bytes(&self, profile: &RunnerProfile) -> i64 {
        profile
            .memory_mb
            .map_or_else(|| self.memory_bytes(), |memory| memory * 1024 * 1024)
    }

    pub fn profile_work_tmpfs_size<'a>(&'a self, profile: &'a RunnerProfile) -> Option<&'a str> {
        let size = profile
            .work_tmpfs_size
            .as_deref()
            .unwrap_or(&self.runner_work_tmpfs_size);
        (size != "0").then_some(size)
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.runner_timeout_minutes * 60)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunnerProfile {
    pub label: String,
    pub image: String,
    pub aliases: Vec<String>,
    pub refresh_cron: Option<String>,
    pub max_concurrent: Option<u32>,
    pub memory_mb: Option<i64>,
    pub work_tmpfs_size: Option<String>,
    pub exclusive: bool,
}

impl RunnerProfile {
    pub fn names(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.label.as_str()).chain(self.aliases.iter().map(String::as_str))
    }
}

pub fn parse_refresh_cron(expression: &str) -> Result<Cron> {
    if expression.split_whitespace().count() != 5 {
        bail!("Utilisez cinq champs cron : minute heure jour mois jour-de-semaine");
    }
    let cron: Cron = expression.parse().context("Expression cron invalide")?;
    cron.find_next_occurrence(&chrono::Utc::now(), false)
        .context("Expression cron sans prochaine occurrence")?;
    Ok(cron)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    image: String,
    #[serde(default)]
    aliases: Vec<String>,
    refresh_cron: Option<String>,
    max_concurrent: Option<u32>,
    memory_mb: Option<i64>,
    work_tmpfs_size: Option<String>,
    #[serde(default)]
    exclusive: bool,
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
                aliases: profile.aliases,
                refresh_cron: profile.refresh_cron,
                max_concurrent: profile.max_concurrent,
                memory_mb: profile.memory_mb,
                work_tmpfs_size: profile.work_tmpfs_size,
                exclusive: profile.exclusive,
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
    fn accepts_zero_to_disable_work_tmpfs() {
        let contents = format!("{VALID}\n[runners]\nwork_tmpfs_size = '0'\n");
        let cfg = Config::parse(&contents).unwrap();
        assert_eq!(cfg.app.runner.runner_work_tmpfs_size, "0");
    }

    #[test]
    fn profile_resources_override_global_defaults() {
        let contents = VALID.replace(
            "image = \"runner:rust\"",
            "image = \"runner:rust\"\nmax_concurrent = 1\nmemory_mb = 8192\nwork_tmpfs_size = '0'\nexclusive = true",
        );
        let cfg = Config::parse(&contents).unwrap();
        let profiles = cfg.app.runner.profiles().unwrap();
        assert_eq!(profiles[0].max_concurrent, None);
        assert_eq!(
            cfg.app.runner.profile_memory_bytes(&profiles[0]),
            4096 * 1024 * 1024
        );
        assert_eq!(
            cfg.app.runner.profile_work_tmpfs_size(&profiles[0]),
            Some("2G")
        );
        assert!(!profiles[0].exclusive);
        assert_eq!(profiles[1].max_concurrent, Some(1));
        assert_eq!(
            cfg.app.runner.profile_memory_bytes(&profiles[1]),
            8192 * 1024 * 1024
        );
        assert_eq!(cfg.app.runner.profile_work_tmpfs_size(&profiles[1]), None);
        assert!(profiles[1].exclusive);

        let reversed = VALID.replace(
            "image = \"runner:rust\"",
            "image = \"runner:rust\"\nwork_tmpfs_size = '4G'",
        );
        let reversed = format!("{reversed}\n[runners]\nwork_tmpfs_size = '0'\n");
        let cfg = Config::parse(&reversed).unwrap();
        let profiles = cfg.app.runner.profiles().unwrap();
        assert_eq!(cfg.app.runner.profile_work_tmpfs_size(&profiles[0]), None);
        assert_eq!(
            cfg.app.runner.profile_work_tmpfs_size(&profiles[1]),
            Some("4G")
        );
    }

    #[test]
    fn rejects_invalid_profile_resources() {
        for field in [
            "max_concurrent = 0",
            "memory_mb = 5",
            "memory_mb = 9223372036854775807",
            "work_tmpfs_size = ' '",
            "exclusive = 'true'",
        ] {
            let contents = VALID.replace(
                "image = \"runner:rust\"",
                &format!("image = \"runner:rust\"\n{field}"),
            );
            assert!(Config::parse(&contents).is_err(), "{field}");
        }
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

    #[test]
    fn validates_aliases_and_cron_across_profiles() {
        let valid = VALID.replace(
            "image = \"runner:latest\"",
            "image = \"runner:latest\"\naliases = [\"jit-prod\"]\nrefresh_cron = \"0 5 * * 1\"",
        );
        let cfg = Config::parse(&valid).unwrap();
        let profile = cfg.app.runner.profiles().unwrap().remove(0);
        assert_eq!(
            cfg.app.runner.labels_for(&profile),
            ["self-hosted", "linux", "jit", "jit-prod"]
        );
        for invalid in [
            valid.replace("jit-prod", "JIT"),
            valid.replace("jit-prod", "JIT-RUST"),
            valid.replace("jit-prod", "LINUX"),
            valid.replace("jit-prod", ""),
            valid.replace("aliases = [\"jit-prod\"]", "aliases = [\"same\", \"SAME\"]"),
            valid.replace(
                "image = \"runner:rust\"",
                "image = \"runner:rust\"\naliases = [\"JIT-PROD\"]",
            ),
            valid.replace("0 5 * * 1", "invalid"),
            valid.replace("0 5 * * 1", "0 0 5 * * 1"),
        ] {
            assert!(Config::parse(&invalid).is_err());
        }

        let aliases = (0..98)
            .map(|n| format!("\"alias-{n}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let too_many = VALID.replace(
            "image = \"runner:latest\"",
            &format!("image = \"runner:latest\"\naliases = [{aliases}]"),
        );
        assert!(Config::parse(&too_many).is_err());
    }

    #[test]
    fn rejects_shared_image_references_but_accepts_distinct_tags() {
        let shared = VALID.replace("runner:rust", "runner:latest");
        let error = Config::parse(&shared).err().unwrap().to_string();
        assert!(error.contains("runner:latest"));
        assert!(error.contains("jit") && error.contains("jit-rust"));
        assert!(error.contains("alias"));

        let scheduled = shared.replace(
            "image = \"runner:latest\"",
            "image = \"runner:latest\"\nrefresh_cron = \"0 3 * * *\"",
        );
        assert!(Config::parse(&scheduled).is_err());

        let distinct = VALID.replace("runner:rust", "runner:Latest");
        assert!(Config::parse(&distinct).is_ok());
    }

    #[test]
    fn cron_weekday_and_timezone_are_standard() {
        use chrono::TimeZone;
        let cron = parse_refresh_cron("0 5 * * 1").unwrap();
        let tuesday = chrono::Utc.with_ymd_and_hms(2026, 12, 8, 6, 0, 0).unwrap();
        let expected = chrono::Utc.with_ymd_and_hms(2026, 12, 14, 5, 0, 0).unwrap();
        assert_eq!(
            cron.find_next_occurrence(&tuesday, false).unwrap(),
            expected
        );
    }
}
