use std::{
    fs,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::{RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::debug;

use crate::config::AppConfig;

const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Les tokens d'installation sont valides 1 h : on les renouvelle avec de la marge.
const TOKEN_TTL: Duration = Duration::from_mins(50);

#[derive(Serialize)]
struct JwtClaims<'a> {
    iat: u64,
    exp: u64,
    iss: &'a str,
}

#[derive(Deserialize)]
struct AccessTokenResponse {
    token: String,
}

#[derive(Deserialize)]
struct JitConfigResponse {
    runner: JitRunner,
    encoded_jit_config: String,
}

#[derive(Deserialize)]
struct JitRunner {
    id: u64,
}

#[derive(Serialize)]
struct JitConfigRequest<'a> {
    name: &'a str,
    runner_group_id: u64,
    labels: &'a [String],
    work_folder: &'a str,
}

pub struct JitConfig {
    pub runner_id: u64,
    pub encoded_jit_config: String,
}

#[derive(Debug)]
pub enum JitConfigError {
    /// Un runner portant ce nom existe déjà (ex: webhook redélivré).
    AlreadyExists,
    Other(anyhow::Error),
}

struct CachedToken {
    value: String,
    expires_at: Instant,
}

pub struct GitHubClient {
    http: reqwest::Client,
    api_url: String,
    app_id: String,
    installation_id: u64,
    key: EncodingKey,
    token: Mutex<Option<CachedToken>>,
}

impl GitHubClient {
    pub fn new(cfg: &AppConfig) -> Result<Self> {
        let pem = fs::read(&cfg.private_key_path).with_context(|| {
            format!(
                "Impossible de lire la clé privée {}",
                cfg.private_key_path.display()
            )
        })?;
        let key = EncodingKey::from_rsa_pem(&pem).context("Clé privée RSA invalide")?;
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .timeout(HTTP_TIMEOUT)
            .build()
            .context("Impossible de construire le client HTTP")?;

        Ok(Self {
            http,
            api_url: cfg.github_api_url.trim_end_matches('/').to_owned(),
            app_id: cfg.github_app_id.clone(),
            installation_id: cfg.github_installation_id,
            key,
            token: Mutex::new(None),
        })
    }

    fn app_jwt(&self) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let claims = JwtClaims {
            // Recul de 60 s pour tolérer une dérive d'horloge avec GitHub.
            iat: now - 60,
            exp: now + 540,
            iss: &self.app_id,
        };
        jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, &self.key)
            .context("Impossible de signer le JWT de la GitHub App")
    }

    /// Retourne un token d'installation, mis en cache jusqu'à son expiration.
    pub async fn installation_token(&self) -> Result<String> {
        let mut cached = self.token.lock().await;
        if let Some(token) = cached.as_ref().filter(|t| t.expires_at > Instant::now()) {
            return Ok(token.value.clone());
        }

        debug!("Renouvellement du token d'installation GitHub");
        let url = format!(
            "{}/app/installations/{}/access_tokens",
            self.api_url, self.installation_id
        );
        let res: AccessTokenResponse = send(authed(self.http.post(url), &self.app_jwt()?))
            .await
            .context("Échec de récupération du token d'installation GitHub")?
            .json()
            .await?;

        *cached = Some(CachedToken {
            value: res.token.clone(),
            expires_at: Instant::now() + TOKEN_TTL,
        });
        Ok(res.token)
    }

    pub async fn generate_jit_config(
        &self,
        repo: &str,
        runner_name: &str,
        runner_group_id: u64,
        labels: &[String],
    ) -> Result<JitConfig, JitConfigError> {
        let token = self
            .installation_token()
            .await
            .map_err(JitConfigError::Other)?;
        let url = format!(
            "{}/repos/{repo}/actions/runners/generate-jitconfig",
            self.api_url
        );
        let body = JitConfigRequest {
            name: runner_name,
            runner_group_id,
            labels,
            work_folder: "_work",
        };

        let res = authed(self.http.post(url), &token)
            .json(&body)
            .send()
            .await
            .context("Requête generate-jitconfig échouée")
            .map_err(JitConfigError::Other)?;
        if res.status() == StatusCode::CONFLICT {
            return Err(JitConfigError::AlreadyExists);
        }

        let jit: JitConfigResponse = check_status(res)
            .await
            .context("Échec de génération de la configuration JIT")
            .map_err(JitConfigError::Other)?
            .json()
            .await
            .context("Réponse generate-jitconfig invalide")
            .map_err(JitConfigError::Other)?;

        Ok(JitConfig {
            runner_id: jit.runner.id,
            encoded_jit_config: jit.encoded_jit_config,
        })
    }

    /// Supprime l'enregistrement d'un runner (utilisé quand son conteneur n'a pas pu tourner).
    pub async fn delete_runner(&self, repo: &str, runner_id: u64) -> Result<()> {
        let token = self.installation_token().await?;
        let url = format!("{}/repos/{repo}/actions/runners/{runner_id}", self.api_url);
        send(authed(self.http.delete(url), &token))
            .await
            .with_context(|| format!("Échec de suppression du runner {runner_id}"))?;
        Ok(())
    }
}

fn authed(builder: RequestBuilder, bearer: &str) -> RequestBuilder {
    builder
        .bearer_auth(bearer)
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
}

async fn send(builder: RequestBuilder) -> Result<Response> {
    check_status(builder.send().await?).await
}

/// Comme `error_for_status`, mais inclut le corps de la réponse GitHub dans l'erreur.
async fn check_status(res: Response) -> Result<Response> {
    let status = res.status();
    if status.is_success() {
        return Ok(res);
    }
    let body = res.text().await.unwrap_or_default();
    let body: String = body.chars().take(500).collect();
    bail!("GitHub a répondu {status} : {body}")
}
