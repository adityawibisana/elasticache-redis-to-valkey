mod config;
mod conn;
mod migrate;

use std::sync::{Arc, Mutex};

use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use serde_json::json;

use config::Config;
use conn::EndpointStatus;
use migrate::Migrator;

struct AppState {
    cfg: Config,
    migrator: Arc<Migrator>,
    last_check: Mutex<Option<(u64, Vec<EndpointStatus>)>>,
}

type Shared = Arc<AppState>;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("install TLS crypto provider");

    let cfg = Config::from_env();
    tracing::info!("source: {}", cfg.source.describe());
    tracing::info!("target: {}", cfg.target.describe());
    if cfg.admin_password.is_none() {
        tracing::warn!("ADMIN_PASSWORD is not set: the page and the migrate buttons are open to anyone who can reach it");
    }

    let migrator = Migrator::new(cfg.clone());
    {
        let m = migrator.clone();
        tokio::spawn(async move { m.load_checkpoint().await });
    }
    let state = Arc::new(AppState { cfg: cfg.clone(), migrator, last_check: Mutex::new(None) });

    let app = Router::new()
        .route("/", get(index))
        .route("/api/status", get(status))
        .route("/api/check", post(check))
        .route("/api/migrate/start", post(start))
        .route("/api/migrate/stop", post(stop))
        .route("/api/migrate/reset", post(reset))
        .layer(middleware::from_fn_with_state(state.clone(), basic_auth))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(state);

    let addr = format!("0.0.0.0:{}", cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind port");
    tracing::info!("listening on http://{addr}");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .expect("server");
}

/// Basic auth: any username, password must equal ADMIN_PASSWORD.
async fn basic_auth(State(s): State<Shared>, req: Request, next: Next) -> Response {
    let Some(expected) = &s.cfg.admin_password else { return next.run(req).await };
    let ok = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64).ok())
        .and_then(|raw| String::from_utf8(raw).ok())
        .and_then(|creds| creds.split_once(':').map(|(_, p)| p.to_string()))
        .is_some_and(|p| constant_time_eq(p.as_bytes(), expected.as_bytes()));
    if ok {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Basic realm=\"redis-migrator\"")],
            "password required",
        )
            .into_response()
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn status(State(s): State<Shared>) -> Json<serde_json::Value> {
    let check = s.last_check.lock().unwrap().clone();
    Json(json!({
        "migration": s.migrator.snapshot(),
        "running": s.migrator.is_running(),
        "connections": check.as_ref().map(|(_, c)| c),
        "checked_at": check.as_ref().map(|(t, _)| t),
        "settings": {
            "batch_mb": s.cfg.batch_bytes / 1048576,
            "max_mb_per_sec": s.cfg.max_bytes_per_sec / 1048576,
            "scan_count": s.cfg.scan_count,
            "concurrency": s.cfg.concurrency,
            "big_key_mb": s.cfg.big_key_bytes / 1048576,
        },
    }))
}

async fn check(State(s): State<Shared>) -> Json<Vec<EndpointStatus>> {
    let (src, dst) = tokio::join!(conn::source_status(&s.cfg.source), conn::target_status(&s.cfg.target));
    let result = vec![src, dst];
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    *s.last_check.lock().unwrap() = Some((now, result.clone()));
    Json(result)
}

fn reply(r: Result<(), String>) -> Response {
    match r {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "ok": false, "error": e }))).into_response(),
    }
}

async fn start(State(s): State<Shared>) -> Response {
    reply(s.migrator.start().await)
}

async fn stop(State(s): State<Shared>) -> Response {
    reply(s.migrator.request_stop())
}

async fn reset(State(s): State<Shared>) -> Response {
    reply(s.migrator.reset().await)
}
