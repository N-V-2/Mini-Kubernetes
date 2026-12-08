//! `/apply` and `/deployments` endpoints (see the "Deployments" section of
//! docs/API.md).
//!
//! NOTE: the API server does NOT create pods for a deployment. It only
//! stores the desired state (`replicas` + pod `template`). Creating and
//! removing pods to match `replicas` is the controller manager's job
//! (Member 2, `crates/controlplane`): it polls `GET /deployments`, counts each
//! deployment's active pods and calls `POST /pods` / `DELETE /pods/{id}`.
//! The only pod change made here is on `DELETE /deployments/{name}`, which
//! deletes the deployment's pods (docs/API.md).

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use common::{Deployment, Manifest, ScaleRequest};

use crate::error::ApiError;
use crate::AppState;

/// The most replicas one deployment may ask for. A typo like `replicas: 1000`
/// would otherwise flood the cluster with pods that can never all fit.
pub const MAX_REPLICAS: u32 = 100;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/apply", post(apply))
        .route("/deployments", get(list_deployments))
        .route(
            "/deployments/{name}",
            get(get_deployment).delete(delete_deployment),
        )
        .route("/deployments/{name}/scale", put(scale))
}

/// `POST /apply`: create the deployment, or update its `replicas` and
/// `template` if the name already exists. Answers `200` in both cases.
async fn apply(
    State(store): State<AppState>,
    body: Result<Json<Manifest>, JsonRejection>,
) -> Result<Json<Deployment>, ApiError> {
    let Json(manifest) = body?;

    // The name ends up in URLs like /deployments/{name}, and the controller
    // manager uses it as the start of pod ids (which POST /pods also checks).
    if manifest.name.trim().is_empty() || manifest.name.contains('/') {
        return Err(ApiError::BadRequest(
            "deployment name must be non-empty and must not contain '/'".to_string(),
        ));
    }
    if manifest.image.trim().is_empty() {
        return Err(ApiError::BadRequest("image must not be empty".to_string()));
    }
    check_replicas(manifest.replicas)?;

    let deployment = store.apply_deployment(&manifest.into_deployment())?;
    Ok(Json(deployment))
}

/// `GET /deployments`
async fn list_deployments(
    State(store): State<AppState>,
) -> Result<Json<Vec<Deployment>>, ApiError> {
    Ok(Json(store.list_deployments()?))
}

/// `GET /deployments/{name}`
async fn get_deployment(
    State(store): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Deployment>, ApiError> {
    match store.get_deployment(&name)? {
        Some(deployment) => Ok(Json(deployment)),
        None => Err(deployment_not_found(&name)),
    }
}

/// `PUT /deployments/{name}/scale`: change only `replicas`.
async fn scale(
    State(store): State<AppState>,
    Path(name): Path<String>,
    body: Result<Json<ScaleRequest>, JsonRejection>,
) -> Result<Json<Deployment>, ApiError> {
    let Json(request) = body?;
    // Same limit as /apply, so scaling can't get around it.
    check_replicas(request.replicas)?;

    match store.scale_deployment(&name, request.replicas)? {
        Some(deployment) => Ok(Json(deployment)),
        None => Err(deployment_not_found(&name)),
    }
}

/// `DELETE /deployments/{name}`: delete the deployment and its pods (each
/// pod the same way as `DELETE /pods/{id}`).
async fn delete_deployment(
    State(store): State<AppState>,
    Path(name): Path<String>,
) -> Result<StatusCode, ApiError> {
    store.delete_deployment(&name)?;
    Ok(StatusCode::NO_CONTENT)
}

fn check_replicas(replicas: u32) -> Result<(), ApiError> {
    if replicas > MAX_REPLICAS {
        return Err(ApiError::BadRequest(format!(
            "replicas must be at most {MAX_REPLICAS}, got {replicas}"
        )));
    }
    Ok(())
}

fn deployment_not_found(name: &str) -> ApiError {
    ApiError::NotFound(format!("deployment '{name}' not found"))
}
