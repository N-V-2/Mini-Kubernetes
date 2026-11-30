//! `/nodes` endpoints (see the "Nodes" section of docs/API.md).

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use common::{HeartbeatRequest, Node, NodeStatusUpdate, RegisterNodeRequest};

use crate::error::ApiError;
use crate::{now_millis, AppState};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/nodes", post(register_node).get(list_nodes))
        .route("/nodes/{name}", get(get_node))
        .route("/nodes/{name}/heartbeat", post(heartbeat))
        .route("/nodes/{name}/status", put(update_status))
}

/// `POST /nodes`: register a new node, or re-register an existing one.
async fn register_node(
    State(store): State<AppState>,
    body: Result<Json<RegisterNodeRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Node>), ApiError> {
    let Json(request) = body?;

    // The name ends up in URLs like /nodes/{name}, so it must be usable there.
    if request.name.trim().is_empty() || request.name.contains('/') {
        return Err(ApiError::BadRequest(
            "node name must be non-empty and must not contain '/'".to_string(),
        ));
    }
    if request.address.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "node address must not be empty".to_string(),
        ));
    }

    let node = store.register_node(&request, now_millis())?;
    Ok((StatusCode::CREATED, Json(node)))
}

/// `POST /nodes/{name}/heartbeat`: the kubelet is alive.
async fn heartbeat(
    State(store): State<AppState>,
    Path(name): Path<String>,
    body: Result<Json<HeartbeatRequest>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    // The body must be valid, but `Node` has no field for the reported usage,
    // so it is not stored.
    let Json(_request) = body?;

    if store.record_heartbeat(&name, now_millis())? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(node_not_found(&name))
    }
}

/// `GET /nodes`
async fn list_nodes(State(store): State<AppState>) -> Result<Json<Vec<Node>>, ApiError> {
    Ok(Json(store.list_nodes()?))
}

/// `GET /nodes/{name}`
async fn get_node(
    State(store): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Node>, ApiError> {
    match store.get_node(&name)? {
        Some(node) => Ok(Json(node)),
        None => Err(node_not_found(&name)),
    }
}

/// `PUT /nodes/{name}/status`: used by the node monitor to mark nodes `NotReady`.
async fn update_status(
    State(store): State<AppState>,
    Path(name): Path<String>,
    body: Result<Json<NodeStatusUpdate>, JsonRejection>,
) -> Result<Json<Node>, ApiError> {
    let Json(update) = body?;
    match store.set_node_status(&name, update.status)? {
        Some(node) => Ok(Json(node)),
        None => Err(node_not_found(&name)),
    }
}

fn node_not_found(name: &str) -> ApiError {
    ApiError::NotFound(format!("node '{name}' not found"))
}
