//! Node endpoints (see the "Nodes" section of docs/API.md).
//!
//! - `POST /nodes`                  kubelet registers (or re-registers)
//! - `POST /nodes/{name}/heartbeat` kubelet says "still alive"
//! - `GET  /nodes`, `/nodes/{name}` anyone reads node state
//! - `PUT  /nodes/{name}/status`    node monitor marks a node NotReady

use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use common::{HeartbeatRequest, Node, NodeStatusUpdate, RegisterNodeRequest};

use crate::error::ApiError;
use crate::extract::{ApiJson, ApiPath};
use crate::{now_ms, AppState};

/// `POST /nodes` → `201 Node`.
pub async fn register(
    State(state): State<AppState>,
    ApiJson(request): ApiJson<RegisterNodeRequest>,
) -> Result<(StatusCode, Json<Node>), ApiError> {
    validate_registration(&request)?;
    let node = state.store.register_node(request, now_ms()).await?;
    tracing::info!(node = %node.name, address = %node.address, "node registered");
    Ok((StatusCode::CREATED, Json(node)))
}

/// `POST /nodes/{name}/heartbeat` → `204`, or `404` if the node is unknown
/// (the kubelet should then register again).
pub async fn heartbeat(
    State(state): State<AppState>,
    ApiPath(name): ApiPath<String>,
    ApiJson(request): ApiJson<HeartbeatRequest>,
) -> Result<StatusCode, ApiError> {
    // `used` has no field on `Node` yet, so it is only logged.
    tracing::debug!(node = %name, used = ?request.used, "heartbeat");
    match state.store.heartbeat_node(name.clone(), now_ms()).await? {
        Some(_) => Ok(StatusCode::NO_CONTENT),
        None => Err(node_not_found(&name)),
    }
}

/// `GET /nodes` → `200 [Node]`, sorted by name.
pub async fn list(State(state): State<AppState>) -> Result<Json<Vec<Node>>, ApiError> {
    Ok(Json(state.store.list_nodes().await?))
}

/// `GET /nodes/{name}` → `200 Node`, or `404`.
pub async fn get(
    State(state): State<AppState>,
    ApiPath(name): ApiPath<String>,
) -> Result<Json<Node>, ApiError> {
    match state.store.get_node(name.clone()).await? {
        Some(node) => Ok(Json(node)),
        None => Err(node_not_found(&name)),
    }
}

/// `PUT /nodes/{name}/status` → `200 Node`, or `404`.
pub async fn update_status(
    State(state): State<AppState>,
    ApiPath(name): ApiPath<String>,
    ApiJson(update): ApiJson<NodeStatusUpdate>,
) -> Result<Json<Node>, ApiError> {
    match state.store.set_node_status(name.clone(), update.status).await? {
        Some(node) => {
            tracing::info!(node = %node.name, status = ?node.status, "node status changed");
            Ok(Json(node))
        }
        None => Err(node_not_found(&name)),
    }
}

/// Rejects registrations we could never serve correctly.
fn validate_registration(request: &RegisterNodeRequest) -> Result<(), ApiError> {
    if request.name.is_empty() {
        return Err(ApiError::BadRequest("node name must not be empty".into()));
    }
    // The name goes into URLs like /nodes/{name}/heartbeat.
    if request.name.contains('/') {
        return Err(ApiError::BadRequest(format!(
            "node name {:?} must not contain '/'",
            request.name
        )));
    }
    if request.address.is_empty() {
        return Err(ApiError::BadRequest("node address must not be empty".into()));
    }
    Ok(())
}

fn node_not_found(name: &str) -> ApiError {
    ApiError::NotFound(format!("node {name:?} not found"))
}
