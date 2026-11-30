//! REST API server and SQLite cluster state store.
//!
//! Owner: Member 1 (Control Plane API, State & CLI).
//! See docs/API.md for the endpoints this component serves.
//!
//! The library builds the HTTP app ([`router`]) so integration tests can call
//! it directly; `main.rs` only reads config, opens the database and serves.

pub mod error;
pub mod extract;
pub mod nodes;
pub mod store;

use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::http::Uri;
use axum::routing::{get, post, put};
use axum::Router;
use common::Timestamp;
use tower_http::trace::TraceLayer;

use crate::error::ApiError;
use crate::store::Store;

/// Shared state handed to every request handler.
///
/// Must be cheap to clone: axum clones it for each request.
#[derive(Clone)]
pub struct AppState {
    pub store: Store,
}

/// Builds the API server's router. Resource endpoints (nodes, pods,
/// deployments) are added here as they are implemented.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/nodes", get(nodes::list).post(nodes::register))
        .route("/nodes/{name}", get(nodes::get))
        .route("/nodes/{name}/heartbeat", post(nodes::heartbeat))
        .route("/nodes/{name}/status", put(nodes::update_status))
        .fallback(unknown_route)
        // Logs every request/response at DEBUG level. Enable with
        // RUST_LOG=info,tower_http=debug (off by default because heartbeats
        // and polling loops would flood the log).
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// `GET /healthz` — `200 "ok"` when the server is up and the database
/// answers a query.
async fn healthz(State(state): State<AppState>) -> Result<&'static str, ApiError> {
    state.store.ping().await?;
    Ok("ok")
}

/// The current time as Unix milliseconds — the format of every timestamp in
/// the API. All "now" values in the server come from here.
///
/// A system clock set before 1970 gives 0 instead of panicking.
pub fn now_ms() -> Timestamp {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Timestamp::try_from(since_epoch.as_millis()).unwrap_or(Timestamp::MAX)
}

/// Any path we don't serve gets a 404 with an `ErrorResponse` body,
/// instead of axum's default empty 404.
async fn unknown_route(uri: Uri) -> ApiError {
    ApiError::NotFound(format!("no route for {uri}"))
}
