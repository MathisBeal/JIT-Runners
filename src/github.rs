use std::{
    collections::HashSet,
    fs,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::{RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::debug;

use crate::{
    config::AppConfig,
    runner::{JitConfig, JitConfigError, JobDetails, JobStatus, RegisteredRunner, RunnerRegistry},
};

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

struct CachedToken {
    value: String,
    expires_at: Instant,
}

#[derive(Clone)]
pub struct GitHubClient {
    http: reqwest::Client,
    api_url: String,
    app_id: String,
    installation_id: u64,
    key: EncodingKey,
    token: Arc<Mutex<Option<CachedToken>>>,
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
            token: Arc::new(Mutex::new(None)),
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

    async fn get_page<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        page: usize,
        extra: &[(&str, &str)],
    ) -> Result<T> {
        let token = self.installation_token().await?;
        let url = format!("{}{}", self.api_url, path);
        send(
            authed(self.http.get(url), &token)
                .query(&[("per_page", 100), ("page", page)])
                .query(extra),
        )
        .await?
        .json()
        .await
        .context("Réponse GitHub invalide")
    }

    pub async fn repositories(&self) -> Result<Vec<String>> {
        let mut repos = Vec::new();
        let mut repo_page = 1;
        loop {
            let response: RepositoryPage = self
                .get_page("/installation/repositories", repo_page, &[])
                .await?;
            let count = response.repositories.len();
            repos.extend(response.repositories.into_iter().map(|repo| repo.full_name));
            if count < 100 {
                break;
            }
            repo_page += 1;
        }
        Ok(repos)
    }

    pub async fn queued_jobs(&self, repo: &str) -> Result<Vec<DiscoveredJob>> {
        let mut jobs = Vec::new();
        let mut seen_jobs = HashSet::new();
        for status in ["queued", "in_progress", "waiting", "pending", "requested"] {
            let mut windows = vec![None];
            while let Some(window) = windows.pop() {
                let created = window
                    .map(|(start, end): (i64, i64)| -> Result<String> {
                        let start = chrono::DateTime::from_timestamp(start, 0)
                            .context("Date de début invalide")?;
                        let end = chrono::DateTime::from_timestamp(end, 0)
                            .context("Date de fin invalide")?;
                        Ok(format!(
                            "{}..{}",
                            start.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                            end.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                        ))
                    })
                    .transpose()?;
                let mut filters = vec![("status", status)];
                if let Some(created) = created.as_deref() {
                    filters.push(("created", created));
                }
                let path = format!("/repos/{repo}/actions/runs");
                let first: RunPage = self
                    .get_page(&path, 1, &filters)
                    .await
                    .with_context(|| format!("Impossible de lister les workflows de {repo}"))?;
                if first.total_count >= 1000 {
                    let (start, end) =
                        window.unwrap_or((0, chrono::Utc::now().timestamp() + 86400));
                    anyhow::ensure!(
                        end - start > 1,
                        "Trop de workflows {status} créés à la même seconde dans {repo} : réconciliation incomplète"
                    );
                    let middle = start + (end - start) / 2;
                    windows.push(Some((start, middle)));
                    windows.push(Some((middle, end)));
                    continue;
                }
                let mut run_page = 1;
                let mut runs = first;
                loop {
                    let count = runs.workflow_runs.len();
                    for run in runs.workflow_runs {
                        let mut job_page = 1;
                        loop {
                            let path = format!("/repos/{repo}/actions/runs/{}/jobs", run.id);
                            let page: JobPage = self
                                .get_page(&path, job_page, &[("filter", "latest")])
                                .await?;
                            let count = page.jobs.len();
                            jobs.extend(
                                page.jobs
                                    .into_iter()
                                    .filter(|job| {
                                        job.status == "queued" && seen_jobs.insert(job.id)
                                    })
                                    .map(|job| DiscoveredJob {
                                        repo: repo.to_owned(),
                                        job_id: job.id,
                                        labels: job.labels,
                                    }),
                            );
                            if count < 100 {
                                break;
                            }
                            job_page += 1;
                        }
                    }
                    if count < 100 {
                        break;
                    }
                    run_page += 1;
                    runs = self.get_page(&path, run_page, &filters).await?;
                }
            }
        }
        Ok(jobs)
    }

    pub async fn check_actions_access(&self, repo: &str) -> Result<()> {
        let path = format!("/repos/{repo}/actions/runs");
        let _: RunPage = self
            .get_page(&path, 1, &[("status", "queued")])
            .await
            .with_context(|| format!("Lecture Actions impossible pour {repo}"))?;
        Ok(())
    }

    pub async fn check_runner_access(&self, repo: &str) -> Result<()> {
        let path = format!("/repos/{repo}/actions/runners");
        let _: RunnerPage = self
            .get_page(&path, 1, &[])
            .await
            .with_context(|| format!("Lecture des runners impossible pour {repo}"))?;
        Ok(())
    }
}

#[derive(Deserialize)]
struct RepositoryPage {
    repositories: Vec<Repository>,
}
#[derive(Deserialize)]
struct Repository {
    full_name: String,
}
#[derive(Deserialize)]
struct RunPage {
    total_count: u64,
    workflow_runs: Vec<WorkflowRun>,
}
#[derive(Deserialize)]
struct WorkflowRun {
    id: u64,
}
#[derive(Deserialize)]
struct JobPage {
    jobs: Vec<WorkflowJob>,
}
#[derive(Deserialize)]
struct WorkflowJob {
    id: u64,
    status: String,
    labels: Vec<String>,
}
#[derive(Deserialize)]
struct RunnerPage {
    runners: Vec<RunnerInfo>,
}
#[derive(Deserialize)]
struct RunnerInfo {
    id: u64,
    name: String,
    status: String,
    busy: bool,
}
pub struct DiscoveredJob {
    pub repo: String,
    pub job_id: u64,
    pub labels: Vec<String>,
}

impl RunnerRegistry for GitHubClient {
    async fn job_status(&self, repo: &str, job_id: u64) -> Result<JobDetails> {
        let token = self.installation_token().await?;
        let url = format!("{}/repos/{repo}/actions/jobs/{job_id}", self.api_url);
        let job: WorkflowJob = send(authed(self.http.get(url), &token))
            .await?
            .json()
            .await?;
        let status = match job.status.as_str() {
            "queued" => JobStatus::Queued,
            "in_progress" => JobStatus::InProgress,
            "completed" => JobStatus::Completed,
            _ => JobStatus::Other,
        };
        Ok(JobDetails {
            status,
            labels: job.labels,
        })
    }

    async fn find_runner(&self, repo: &str, name: &str) -> Result<Option<RegisteredRunner>> {
        let mut page = 1;
        loop {
            let path = format!("/repos/{repo}/actions/runners");
            let response: RunnerPage = self.get_page(&path, page, &[]).await?;
            let count = response.runners.len();
            if let Some(runner) = response
                .runners
                .into_iter()
                .find(|runner| runner.name == name)
            {
                return Ok(Some(RegisteredRunner {
                    id: runner.id,
                    available: runner.status == "offline" && !runner.busy,
                }));
            }
            if count < 100 {
                return Ok(None);
            }
            page += 1;
        }
    }

    async fn generate_jit_config(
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
    async fn delete_runner(&self, repo: &str, runner_id: u64) -> Result<()> {
        let token = self.installation_token().await?;
        let url = format!("{}/repos/{repo}/actions/runners/{runner_id}", self.api_url);
        let response = authed(self.http.delete(url), &token).send().await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        check_status(response)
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

#[cfg(test)]
mod tests {
    use axum::{Json, Router, http::Uri};
    use serde_json::{Value, json};

    use super::*;

    #[tokio::test]
    async fn reconciliation_paginates_repositories_runs_jobs_and_runners() {
        async fn handler(uri: Uri) -> Json<Value> {
            let query = uri.query().unwrap_or_default();
            let second = query.split('&').any(|value| value == "page=2");
            let body = match uri.path() {
                "/installation/repositories" if !second => json!({
                    "repositories": (0..100).map(|i| json!({"full_name": format!("org/repo{i}")})).collect::<Vec<_>>()
                }),
                "/installation/repositories" => {
                    json!({"repositories": [{"full_name": "org/repo100"}]})
                }
                "/repos/org/repo/actions/runs" if query.contains("status=queued") && !second => {
                    json!({
                        "total_count": 101,
                        "workflow_runs": (0..100).map(|i| json!({"id": i})).collect::<Vec<_>>()
                    })
                }
                "/repos/org/repo/actions/runs" if query.contains("status=queued") => json!({
                    "total_count": 101, "workflow_runs": [{"id": 100}]
                }),
                "/repos/org/repo/actions/runs" => json!({"total_count": 0, "workflow_runs": []}),
                "/repos/org/overflow/actions/runs"
                    if query.contains("status=queued") && !query.contains("created=") =>
                {
                    json!({"total_count": 1000, "workflow_runs": []})
                }
                "/repos/org/overflow/actions/runs" if query.contains("status=queued") => {
                    json!({"total_count": 1, "workflow_runs": [{"id": 5}]})
                }
                "/repos/org/overflow/actions/runs" => {
                    json!({"total_count": 0, "workflow_runs": []})
                }
                "/repos/org/overflow/actions/runs/5/jobs" => json!({
                    "jobs": [{"id": 99, "status": "queued", "labels": ["yeet"]}]
                }),
                path if path.starts_with("/repos/org/repo/actions/runs/") => json!({
                    "jobs": if path.ends_with("/100/jobs") && !second {
                        (0..100).map(|i| json!({"id": i, "status": "completed", "labels": ["yeet"]})).collect::<Vec<_>>()
                    } else if path.ends_with("/100/jobs") {
                        vec![json!({"id": 42, "status": "queued", "labels": ["yeet"]})]
                    } else { vec![] }
                }),
                "/repos/org/repo/actions/runners" if !second => json!({
                    "runners": (0..100).map(|i| json!({"id": i, "name": format!("other{i}"), "status": "offline", "busy": false})).collect::<Vec<_>>()
                }),
                "/repos/org/repo/actions/runners" => json!({
                    "runners": [{"id": 123, "name": "target", "status": "offline", "busy": false}]
                }),
                _ => panic!("Requête inattendue : {uri}"),
            };
            Json(body)
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(handler))
                .await
                .unwrap();
        });
        let github = GitHubClient {
            http: reqwest::Client::new(),
            api_url: format!("http://{address}"),
            app_id: "1".into(),
            installation_id: 1,
            key: EncodingKey::from_secret(b"unused").unwrap(),
            token: Arc::new(Mutex::new(Some(CachedToken {
                value: "test".into(),
                expires_at: Instant::now() + Duration::from_secs(60),
            }))),
        };
        assert_eq!(github.repositories().await.unwrap().len(), 101);
        github.check_actions_access("org/repo").await.unwrap();
        github.check_runner_access("org/repo").await.unwrap();
        let jobs = github.queued_jobs("org/repo").await.unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].job_id, 42);
        assert_eq!(jobs[0].labels, ["yeet"]);
        let overflow = github.queued_jobs("org/overflow").await.unwrap();
        assert_eq!(overflow.len(), 1);
        assert_eq!(overflow[0].job_id, 99);
        let runner = github
            .find_runner("org/repo", "target")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(runner.id, 123);
        assert!(runner.available);
        server.abort();
        let _ = server.await;
    }
}
