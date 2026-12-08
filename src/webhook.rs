use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::sync::mpsc;
use tower_http::trace::TraceLayer;
use tracing::{debug, error, info, warn};

use crate::{
    config::{RunnerProfile, Secret},
    queue::JobStore,
    runner::QueuedJob,
};

type HmacSha256 = Hmac<Sha256>;

pub struct AppState {
    pub webhook_secret: Secret,
    pub profiles: Vec<RunnerProfile>,
    pub jobs: mpsc::UnboundedSender<QueuedJob>,
    pub store: Arc<JobStore>,
    pub health: Arc<HealthState>,
}

#[derive(Default)]
struct Checks {
    sqlite: Option<(bool, Instant)>,
    github: Option<(bool, Instant)>,
}

pub struct HealthState {
    checks: Mutex<Checks>,
    github_max_age: Duration,
}

impl HealthState {
    pub fn new(reconcile_interval: Duration) -> Self {
        Self {
            checks: Mutex::new(Checks::default()),
            github_max_age: reconcile_interval
                .saturating_mul(2)
                .saturating_add(Duration::from_secs(60)),
        }
    }

    pub fn record_sqlite(&self, healthy: bool) {
        self.checks.lock().expect("état de santé verrouillé").sqlite =
            Some((healthy, Instant::now()));
    }

    pub fn record_github(&self, healthy: bool) {
        self.checks.lock().expect("état de santé verrouillé").github =
            Some((healthy, Instant::now()));
    }
}

#[derive(Serialize)]
struct Readiness {
    status: &'static str,
    sqlite: &'static str,
    dispatcher: &'static str,
    github_reconciliation: &'static str,
}

fn check_status(check: Option<(bool, Instant)>, max_age: Duration) -> &'static str {
    match check {
        None => "unknown",
        Some((_, time)) if time.elapsed() > max_age => "stale",
        Some((true, _)) => "ok",
        Some((false, _)) => "error",
    }
}

async fn readiness(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Readiness>) {
    let checks = state
        .health
        .checks
        .lock()
        .expect("état de santé verrouillé");
    let sqlite = check_status(checks.sqlite, Duration::from_secs(90));
    let github = check_status(checks.github, state.health.github_max_age);
    let dispatcher = if state.jobs.is_closed() {
        "error"
    } else {
        "ok"
    };
    let healthy = sqlite == "ok" && github == "ok" && dispatcher == "ok";
    (
        if healthy {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(Readiness {
            status: if healthy { "ok" } else { "degraded" },
            sqlite,
            dispatcher,
            github_reconciliation: github,
        }),
    )
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/webhook", post(webhook))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readiness))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

#[derive(Debug, PartialEq, Eq)]
enum SignatureError {
    Missing,
    Malformed,
    Mismatch,
}

impl SignatureError {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Missing => "missing_signature",
            Self::Malformed => "malformed_signature",
            Self::Mismatch => "invalid_signature",
        }
    }
}

/// Vérifie l'en-tête `X-Hub-Signature-256` (HMAC SHA-256 du corps, comparaison en temps constant).
fn verify_signature(
    secret: &[u8],
    header: Option<&str>,
    body: &[u8],
) -> Result<(), SignatureError> {
    let hex_sig = header
        .and_then(|h| h.strip_prefix("sha256="))
        .ok_or(SignatureError::Missing)?;
    let signature = hex::decode(hex_sig).map_err(|_| SignatureError::Malformed)?;
    let mut mac = HmacSha256::new_from_slice(secret).map_err(|_| SignatureError::Mismatch)?;
    mac.update(body);
    mac.verify_slice(&signature)
        .map_err(|_| SignatureError::Mismatch)
}

#[derive(Deserialize)]
struct WorkflowJobEvent {
    action: String,
    workflow_job: WorkflowJob,
    repository: Repository,
}

#[derive(Deserialize)]
struct WorkflowJob {
    id: u64,
    labels: Vec<String>,
}

#[derive(Deserialize)]
struct Repository {
    full_name: String,
}

impl WorkflowJobEvent {
    fn into_queued_job(self, profiles: &[RunnerProfile]) -> Option<QueuedJob> {
        if self.action != "queued" {
            return None;
        }
        select_job(
            self.repository.full_name,
            self.workflow_job.id,
            &self.workflow_job.labels,
            profiles,
        )
    }
}

pub fn select_job(
    repo: String,
    job_id: u64,
    labels: &[String],
    profiles: &[RunnerProfile],
) -> Option<QueuedJob> {
    let mut matches = profiles.iter().filter(|profile| {
        labels
            .iter()
            .any(|label| profile.names().any(|name| label.eq_ignore_ascii_case(name)))
    });
    let profile = matches.next()?;
    if matches.next().is_some() {
        warn!(
            job_id,
            repo = %repo,
            "Job ignoré : plusieurs profils de runner demandés"
        );
        return None;
    }
    let unknown: Vec<_> = labels
        .iter()
        .filter(|label| {
            !["self-hosted", "linux"]
                .iter()
                .any(|known| label.eq_ignore_ascii_case(known))
                && !profile.names().any(|name| label.eq_ignore_ascii_case(name))
        })
        .collect();
    if !unknown.is_empty() {
        warn!(job_id, repo = %repo, ?unknown, "Job ignoré : labels non déclarés par le profil");
        return None;
    }
    Some(QueuedJob {
        repo,
        job_id,
        profile: profile.clone(),
    })
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

async fn webhook(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, &'static str) {
    let delivery = header(&headers, "x-github-delivery").unwrap_or("-");

    if let Err(e) = verify_signature(
        state.webhook_secret.expose().as_bytes(),
        header(&headers, "x-hub-signature-256"),
        &body,
    ) {
        warn!(delivery, reason = e.as_str(), "Webhook rejeté");
        return (StatusCode::UNAUTHORIZED, e.as_str());
    }

    match header(&headers, "x-github-event") {
        Some("ping") => {
            info!(delivery, "Ping webhook GitHub reçu et authentifié");
            return (StatusCode::OK, "pong");
        }
        Some("workflow_job") => {}
        event => {
            debug!(delivery, event, "Événement ignoré");
            return (StatusCode::ACCEPTED, "ignored_event");
        }
    }

    let event: WorkflowJobEvent = match serde_json::from_slice(&body) {
        Ok(event) => event,
        Err(e) => {
            warn!(delivery, "Payload workflow_job invalide : {e}");
            return (StatusCode::BAD_REQUEST, "invalid_payload");
        }
    };

    if matches!(event.action.as_str(), "in_progress" | "completed") {
        if let Err(e) = state
            .store
            .finish(&event.repository.full_name, event.workflow_job.id)
        {
            error!(delivery, "Impossible d'enregistrer l'état du job : {e:#}");
            return (StatusCode::SERVICE_UNAVAILABLE, "unavailable");
        }
        return (StatusCode::ACCEPTED, "accepted");
    }
    let Some(job) = event.into_queued_job(&state.profiles) else {
        return (StatusCode::ACCEPTED, "ignored_job");
    };

    match state.store.enqueue(&job) {
        Ok(true) => {
            info!(delivery, job_id = job.job_id, repo = %job.repo, profile = %job.profile.label, "Job enregistré");
            if state.jobs.send(job).is_err() {
                error!(
                    delivery,
                    "Dispatcher indisponible : le job reste enregistré"
                );
                return (StatusCode::SERVICE_UNAVAILABLE, "unavailable");
            }
        }
        Ok(false) => debug!(delivery, job_id = job.job_id, "Job déjà connu"),
        Err(e) => {
            error!(delivery, "Impossible d'enregistrer le job : {e:#}");
            return (StatusCode::SERVICE_UNAVAILABLE, "unavailable");
        }
    }
    (StatusCode::ACCEPTED, "accepted")
}

#[cfg(test)]
mod tests {
    use std::{
        io::{self, Write},
        sync::Mutex,
    };

    use axum::{body::Body, http::Request};
    use serde_json::json;
    use tower::ServiceExt;

    use super::*;

    const SECRET: &str = "test-secret";

    fn profile(label: &str, image: &str) -> RunnerProfile {
        RunnerProfile {
            label: label.into(),
            image: image.into(),
            ..Default::default()
        }
    }

    fn sign(body: &[u8]) -> String {
        let mut mac = HmacSha256::new_from_slice(SECRET.as_bytes()).unwrap();
        mac.update(body);
        format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
    }

    fn app() -> (Router, mpsc::UnboundedReceiver<QueuedJob>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let state = AppState {
            webhook_secret: SECRET.parse().unwrap(),
            profiles: vec![
                profile("yeet", "runner:default"),
                profile("yeet-rust", "runner:rust"),
            ],
            jobs: tx,
            store: Arc::new(JobStore::memory().unwrap()),
            health: Arc::new(HealthState::new(Duration::from_secs(300))),
        };
        (router(Arc::new(state)), rx)
    }

    async fn post(app: Router, event: &str, body: &[u8], signature: Option<String>) -> StatusCode {
        let mut req = Request::post("/webhook").header("x-github-event", event);
        if let Some(sig) = signature {
            req = req.header("x-hub-signature-256", sig);
        }
        let res = app
            .oneshot(req.body(Body::from(body.to_vec())).unwrap())
            .await
            .unwrap();
        res.status()
    }

    fn job_payload(action: &str, labels: &[&str]) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "action": action,
            "workflow_job": { "id": 42, "labels": labels },
            "repository": { "full_name": "octo/repo" }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn readiness_reports_components_without_blocking_webhooks() {
        let (tx, rx) = mpsc::unbounded_channel();
        let health = Arc::new(HealthState::new(Duration::from_secs(300)));
        let router = router(Arc::new(AppState {
            webhook_secret: SECRET.parse().unwrap(),
            profiles: vec![profile("yeet", "runner:default")],
            jobs: tx,
            store: Arc::new(JobStore::memory().unwrap()),
            health: Arc::clone(&health),
        }));
        let request = || Request::get("/readyz").body(Body::empty()).unwrap();
        let response = router.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        health.record_sqlite(true);
        health.record_github(true);
        let response = router.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        health.record_sqlite(false);
        let response = router.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["sqlite"], "error");
        health.record_sqlite(true);
        health.record_github(false);
        let response = router.clone().oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["github_reconciliation"], "error");
        assert_eq!(body["sqlite"], "ok");
        let live = router
            .clone()
            .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(live.status(), StatusCode::OK);
        let payload = job_payload("queued", &["yeet"]);
        assert_eq!(
            post(
                router.clone(),
                "workflow_job",
                &payload,
                Some(sign(&payload))
            )
            .await,
            StatusCode::ACCEPTED
        );
        drop(rx);
        health.record_github(true);
        let response = router.oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["dispatcher"], "error");
    }

    #[test]
    fn readiness_checks_become_stale() {
        let old = Instant::now() - Duration::from_secs(91);
        assert_eq!(
            check_status(Some((true, old)), Duration::from_secs(90)),
            "stale"
        );
        assert_eq!(check_status(None, Duration::from_secs(90)), "unknown");
    }

    #[test]
    fn signature_verification() {
        let body = b"payload";
        let valid = sign(body);
        assert_eq!(
            verify_signature(SECRET.as_bytes(), Some(&valid), body),
            Ok(())
        );
        assert_eq!(
            verify_signature(SECRET.as_bytes(), Some(&valid), b"tampered"),
            Err(SignatureError::Mismatch)
        );
        assert_eq!(
            verify_signature(SECRET.as_bytes(), None, body),
            Err(SignatureError::Missing)
        );
        assert_eq!(
            verify_signature(SECRET.as_bytes(), Some("sha1=abcd"), body),
            Err(SignatureError::Missing)
        );
        assert_eq!(
            verify_signature(SECRET.as_bytes(), Some("sha256=zz"), body),
            Err(SignatureError::Malformed)
        );
    }

    #[tokio::test]
    async fn queued_yeet_job_is_dispatched() {
        let (app, mut rx) = app();
        let body = job_payload("queued", &["self-hosted", "yeet"]);
        let status = post(app, "workflow_job", &body, Some(sign(&body))).await;

        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(
            rx.try_recv().unwrap(),
            QueuedJob {
                repo: "octo/repo".into(),
                job_id: 42,
                profile: profile("yeet", "runner:default"),
            }
        );
    }

    #[tokio::test]
    async fn non_matching_jobs_are_ignored() {
        for body in [
            job_payload("queued", &["ubuntu-latest"]),
            job_payload("completed", &["yeet"]),
        ] {
            let (app, mut rx) = app();
            let status = post(app, "workflow_job", &body, Some(sign(&body))).await;
            assert_eq!(status, StatusCode::ACCEPTED);
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn selects_profile_case_insensitively_and_rejects_ambiguous_jobs() {
        let (router, mut rx) = app();
        let body = job_payload("queued", &["self-hosted", "YEET-Rust"]);
        assert_eq!(
            post(router, "workflow_job", &body, Some(sign(&body))).await,
            StatusCode::ACCEPTED
        );
        assert_eq!(
            rx.try_recv().unwrap().profile,
            profile("yeet-rust", "runner:rust")
        );

        let (app, mut rx) = app();
        let body = job_payload("queued", &["yeet", "yeet-rust"]);
        assert_eq!(
            post(app, "workflow_job", &body, Some(sign(&body))).await,
            StatusCode::ACCEPTED
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn job_with_undeclared_label_is_not_dispatched() {
        let (app, mut rx) = app();
        let body = job_payload("queued", &["yeet", "gpu"]);
        assert_eq!(
            post(app, "workflow_job", &body, Some(sign(&body))).await,
            StatusCode::ACCEPTED
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn alias_selects_same_profile_and_distinct_profiles_remain_ambiguous() {
        let mut default = profile("yeet", "runner:default");
        default.aliases.push("yeet-prod".into());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let router = router(Arc::new(AppState {
            webhook_secret: SECRET.parse().unwrap(),
            profiles: vec![default.clone(), profile("yeet-rust", "runner:rust")],
            jobs: tx,
            store: Arc::new(JobStore::memory().unwrap()),
            health: Arc::new(HealthState::new(Duration::from_secs(300))),
        }));
        let body = job_payload("queued", &["YEET-PROD"]);
        assert_eq!(
            post(router.clone(), "workflow_job", &body, Some(sign(&body))).await,
            StatusCode::ACCEPTED
        );
        assert_eq!(rx.try_recv().unwrap().profile, default);
        let body = serde_json::to_vec(&json!({
            "action": "queued",
            "workflow_job": { "id": 43, "labels": ["yeet", "YEET-PROD"] },
            "repository": { "full_name": "octo/repo" }
        }))
        .unwrap();
        assert_eq!(
            post(router.clone(), "workflow_job", &body, Some(sign(&body))).await,
            StatusCode::ACCEPTED
        );
        assert_eq!(rx.try_recv().unwrap().profile, default);
        let body = job_payload("queued", &["yeet-prod", "yeet-rust"]);
        assert_eq!(
            post(router, "workflow_job", &body, Some(sign(&body))).await,
            StatusCode::ACCEPTED
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn invalid_signature_is_rejected() {
        let (app, mut rx) = app();
        let body = job_payload("queued", &["yeet"]);
        let status = post(app, "workflow_job", &body, Some(sign(b"other"))).await;

        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn repeated_and_out_of_order_events_do_not_enqueue_duplicate_jobs() {
        let (router, mut rx) = app();
        let queued = job_payload("queued", &["yeet"]);
        assert_eq!(
            post(router.clone(), "workflow_job", &queued, Some(sign(&queued))).await,
            StatusCode::ACCEPTED
        );
        assert_eq!(
            post(router.clone(), "workflow_job", &queued, Some(sign(&queued))).await,
            StatusCode::ACCEPTED
        );
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());
        let completed = job_payload("completed", &["yeet"]);
        assert_eq!(
            post(
                router.clone(),
                "workflow_job",
                &completed,
                Some(sign(&completed))
            )
            .await,
            StatusCode::ACCEPTED
        );
        assert_eq!(
            post(router, "workflow_job", &queued, Some(sign(&queued))).await,
            StatusCode::ACCEPTED
        );
        assert!(rx.try_recv().is_err());

        let (router, mut rx) = app();
        assert_eq!(
            post(
                router.clone(),
                "workflow_job",
                &completed,
                Some(sign(&completed))
            )
            .await,
            StatusCode::ACCEPTED
        );
        assert_eq!(
            post(router, "workflow_job", &queued, Some(sign(&queued))).await,
            StatusCode::ACCEPTED
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn ping_returns_ok() {
        let (app, _rx) = app();
        let status = post(app, "ping", b"{}", Some(sign(b"{}"))).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn authenticated_ping_is_logged_at_info() {
        #[derive(Clone)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);

        impl Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let output = Buffer(Arc::new(Mutex::new(Vec::new())));
        let writer = output.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();

        tracing::subscriber::set_global_default(subscriber).unwrap();
        let (router, _rx) = app();
        let request = Request::post("/webhook")
            .header("x-github-event", "ping")
            .header("x-github-delivery", "delivery-123")
            .header("x-hub-signature-256", sign(b"{}"))
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(
            router.oneshot(request).await.unwrap().status(),
            StatusCode::OK
        );

        let (router, _rx) = app();
        let invalid = Request::post("/webhook")
            .header("x-github-event", "ping")
            .header("x-github-delivery", "invalid-delivery")
            .header("x-hub-signature-256", sign(b"wrong"))
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(
            router.oneshot(invalid).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        let logs = String::from_utf8(output.0.lock().unwrap().clone()).unwrap();
        assert!(logs.lines().any(|line| line.contains("delivery-123")
            && line.contains("Ping webhook GitHub reçu et authentifié")));
        assert!(!logs.lines().any(|line| line.contains("invalid-delivery")
            && line.contains("Ping webhook GitHub reçu et authentifié")));
    }
}
