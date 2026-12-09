//! The kubelet's own HTTP API (see `docs/API.md`, "Kubelet's own API"),
//! called by the API server's log proxy (`mkctl logs <pod>`):
//!
//! | Route | Answer |
//! |---|---|
//! | `GET /healthz` | `200 ok` |
//! | `GET /containers/{container_id}/logs?tail=N` | `200 text/plain`: stdout + stderr |
//!
//! Errors are `{"error": "..."}` (common's `ErrorResponse`), which the
//! proxy shows to the user: 404 for a container this kubelet doesn't manage,
//! 400 for a bad `tail`, 502 when Docker can't be reached.
//!
//! Only containers this kubelet manages (by label, on this node) are served,
//! so the endpoint can't be used to read other containers on the host.

use std::sync::Arc;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use common::ErrorResponse;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::heartbeat::wait_for_shutdown;
use crate::runtime::{ContainerRuntime, RuntimeError};

type AppState = Arc<dyn ContainerRuntime>;

/// The kubelet's routes, serving logs from `runtime`.
pub fn router(runtime: Arc<dyn ContainerRuntime>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/containers/{container_id}/logs", get(container_logs))
        .with_state(runtime)
}

/// Serves [`router`] on `listener` until shutdown is requested. Requests in
/// progress are allowed to finish.
pub async fn serve(
    listener: TcpListener,
    runtime: Arc<dyn ContainerRuntime>,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    axum::serve(listener, router(runtime))
        .with_graceful_shutdown(async move { wait_for_shutdown(&mut shutdown).await })
        .await
}

async fn healthz() -> &'static str {
    "ok"
}

#[derive(Debug, Deserialize)]
struct LogsQuery {
    tail: Option<usize>,
}

async fn container_logs(
    State(runtime): State<AppState>,
    Path(container_id): Path<String>,
    query: Result<Query<LogsQuery>, QueryRejection>,
) -> Response {
    let tail = match query {
        Ok(Query(LogsQuery { tail })) => tail,
        Err(rejection) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("invalid query: {}", rejection.body_text()),
            )
        }
    };

    // Only our own containers (exited ones included: their logs explain a crash).
    let managed = match runtime.list_managed().await {
        Ok(containers) => containers.iter().any(|c| c.container_id == container_id),
        Err(e) => return runtime_error(&container_id, e),
    };
    if !managed {
        return not_found(&container_id);
    }

    match runtime.logs(&container_id, tail).await {
        Ok(text) => ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], text).into_response(),
        Err(e) => runtime_error(&container_id, e),
    }
}

fn runtime_error(container_id: &str, e: RuntimeError) -> Response {
    match e {
        RuntimeError::NotFound(_) => not_found(container_id),
        other => {
            tracing::warn!(container_id, error = %other, "cannot read container logs");
            error(
                StatusCode::BAD_GATEWAY,
                format!("cannot read logs: {other}"),
            )
        }
    }
}

fn not_found(container_id: &str) -> Response {
    error(
        StatusCode::NOT_FOUND,
        format!("container '{container_id}' is not managed by this kubelet"),
    )
}

fn error(status: StatusCode, message: String) -> Response {
    (status, Json(ErrorResponse { error: message })).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{ContainerState, FakeRuntime};

    /// Serves the router on a random port; returns its base URL.
    async fn start(runtime: Arc<FakeRuntime>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(runtime)).await.unwrap() });
        base
    }

    async fn get(url: String) -> (StatusCode, String, String) {
        let response = reqwest::get(url).await.unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        (status, content_type, response.text().await.unwrap())
    }

    fn error_message(body: &str) -> String {
        serde_json::from_str::<ErrorResponse>(body)
            .expect("ErrorResponse JSON")
            .error
    }

    #[tokio::test]
    async fn healthz_says_ok() {
        let base = start(Arc::new(FakeRuntime::new())).await;
        let (status, _, body) = get(format!("{base}/healthz")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "ok");
    }

    #[tokio::test]
    async fn serves_logs_with_and_without_tail() {
        let rt = Arc::new(FakeRuntime::new());
        let id = rt.add_container("web-1", ContainerState::Running);
        rt.set_logs(&id, "one\ntwo\nthree\n");
        let base = start(rt).await;

        let (status, content_type, body) = get(format!("{base}/containers/{id}/logs")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/plain"), "{content_type}");
        assert_eq!(body, "one\ntwo\nthree\n");

        let (_, _, body) = get(format!("{base}/containers/{id}/logs?tail=2")).await;
        assert_eq!(body, "two\nthree\n");
    }

    #[tokio::test]
    async fn exited_containers_still_have_logs() {
        let rt = Arc::new(FakeRuntime::new());
        let id = rt.add_container("web-1", ContainerState::Running);
        rt.set_logs(&id, "panic: boom\n");
        rt.crash(&id, 2);
        let base = start(rt).await;

        let (status, _, body) = get(format!("{base}/containers/{id}/logs")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "panic: boom\n");
    }

    #[tokio::test]
    async fn unknown_container_is_a_json_404() {
        let base = start(Arc::new(FakeRuntime::new())).await;
        let (status, _, body) = get(format!("{base}/containers/nope/logs")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(error_message(&body).contains("not managed"), "{body}");
    }

    #[tokio::test]
    async fn bad_tail_is_a_json_400() {
        let rt = Arc::new(FakeRuntime::new());
        let id = rt.add_container("web-1", ContainerState::Running);
        let base = start(rt).await;
        let (status, _, body) = get(format!("{base}/containers/{id}/logs?tail=abc")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(error_message(&body).contains("tail"), "{body}");
    }

    #[tokio::test]
    async fn serve_stops_on_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(serve(listener, Arc::new(FakeRuntime::new()), rx));
        tx.send(true).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("server stopped")
            .unwrap()
            .unwrap();
    }
}
