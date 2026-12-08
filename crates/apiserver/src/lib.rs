//! REST API server and SQLite cluster state store
//!
//! Owner: Member 1 (Control Plane API, State & CLI)
//! See docs/API.md for the endpoints this component serves.
//!
//! Layout:
//! - [`store`]: the only code that touches SQLite.
//! - [`nodes`]: HTTP handlers for `/nodes`.
//! - [`pods`]: HTTP handlers for `/pods`.
//! - [`logs`]: `GET /pods/{id}/logs`, proxied from the pod's kubelet.
//! - [`deployments`]: HTTP handlers for `/apply` and `/deployments`.
//! - [`watch`]: `GET /watch`, a live stream of every change.
//! - [`error`]: turns failures into `ErrorResponse` JSON.

pub mod deployments;
pub mod error;
pub mod logs;
pub mod nodes;
pub mod pods;
pub mod store;
pub mod watch;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::routing::get;
use axum::Router;
use common::Timestamp;

use crate::error::ApiError;
use crate::store::Store;

/// State shared by every request handler.
pub type AppState = Arc<Store>;

/// Builds the full HTTP application around a store.
pub fn router(store: Store) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .merge(nodes::routes())
        .merge(pods::routes())
        .merge(logs::routes())
        .merge(deployments::routes())
        .merge(watch::routes())
        // Unknown paths and wrong methods still answer with ErrorResponse JSON.
        .fallback(|| async { ApiError::NotFound("no such endpoint".to_string()) })
        .method_not_allowed_fallback(|| async { ApiError::MethodNotAllowed })
        .with_state(Arc::new(store))
}

/// `GET /healthz`: `200 "ok"` when the server is up and the database answers.
async fn healthz(State(store): State<AppState>) -> Result<&'static str, ApiError> {
    store.ping()?;
    Ok("ok")
}

/// The current time as Unix milliseconds.
///
/// Every timestamp the server writes comes from here.
pub fn now_millis() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as Timestamp)
        // Only fails if the system clock is set before 1970.
        .unwrap_or(0)
}
