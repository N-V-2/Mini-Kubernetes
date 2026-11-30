//! `/pods` endpoints (see the "Pods" section of docs/API.md).
//!
//! The rules (what can be bound, when a pod is removed, how node resources
//! are tracked) live in `store/pods.rs`; these handlers check the request
//! and turn the result into HTTP.

use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, put};
use axum::{Json, Router};
use common::{BindingRequest, CreatePodRequest, Pod, PodStatusUpdate};

use crate::error::ApiError;
use crate::store::PodFilter;
use crate::{now_millis, AppState};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/pods", get(list_pods).post(create_pod))
        .route("/pods/{id}", get(get_pod).delete(delete_pod))
        .route("/pods/{id}/binding", put(bind_pod))
        .route("/pods/{id}/status", put(update_status))
}

/// `POST /pods`
async fn create_pod(
    State(store): State<AppState>,
    body: Result<Json<CreatePodRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Pod>), ApiError> {
    let Json(request) = body?;

    // The deployment name becomes the start of the pod id, which ends up in
    // URLs like /pods/{id}.
    if let Some(deployment) = &request.deployment {
        if deployment.trim().is_empty() || deployment.contains('/') {
            return Err(ApiError::BadRequest(
                "deployment name must be non-empty and must not contain '/'".to_string(),
            ));
        }
    }
    if request.spec.image.trim().is_empty() {
        return Err(ApiError::BadRequest("image must not be empty".to_string()));
    }

    let pod = store.create_pod(&request, now_millis())?;
    Ok((StatusCode::CREATED, Json(pod)))
}

/// `GET /pods?node=..&unscheduled=..&deployment=..` (all filters optional)
async fn list_pods(
    State(store): State<AppState>,
    query: Result<Query<PodFilter>, QueryRejection>,
) -> Result<Json<Vec<Pod>>, ApiError> {
    let Query(filter) = query?;
    Ok(Json(store.list_pods(&filter)?))
}

/// `GET /pods/{id}`
async fn get_pod(
    State(store): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Pod>, ApiError> {
    match store.get_pod(&id)? {
        Some(pod) => Ok(Json(pod)),
        None => Err(ApiError::NotFound(format!("pod '{id}' not found"))),
    }
}

/// `PUT /pods/{id}/binding`: used by the scheduler.
async fn bind_pod(
    State(store): State<AppState>,
    Path(id): Path<String>,
    body: Result<Json<BindingRequest>, JsonRejection>,
) -> Result<Json<Pod>, ApiError> {
    let Json(request) = body?;
    Ok(Json(store.bind_pod(&id, &request.node)?))
}

/// `PUT /pods/{id}/status`: used by the kubelet.
async fn update_status(
    State(store): State<AppState>,
    Path(id): Path<String>,
    body: Result<Json<PodStatusUpdate>, JsonRejection>,
) -> Result<Json<Pod>, ApiError> {
    let Json(update) = body?;
    Ok(Json(store.update_pod_status(&id, &update)?))
}

/// `DELETE /pods/{id}`
async fn delete_pod(
    State(store): State<AppState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    store.delete_pod(&id)?;
    Ok(StatusCode::NO_CONTENT)
}
