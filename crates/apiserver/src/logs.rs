//! `GET /pods/{id}/logs[?tail=N]`: a pod's container logs (see docs/API.md).
//!
//! The API server doesn't have the logs; the kubelet on the pod's node does.
//! So this handler finds the pod's node and container, asks that kubelet
//! (`GET http://<node.address>/containers/<container_id>/logs?tail=N`) and
//! streams its answer back to the caller as plain text.
//!
//! Errors:
//! - `404` the pod does not exist.
//! - `409` the pod has no logs yet: not scheduled, no container yet, or its
//!   node is no longer registered.
//! - `502` the kubelet could not be reached or answered with an error.

use std::error::Error;
use std::time::Duration;

use axum::body::Body;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use common::ErrorResponse;
use reqwest::Url;
use serde::Deserialize;

use crate::error::ApiError;
use crate::AppState;

/// How long to wait for a kubelet to accept the connection.
const KUBELET_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long to wait for the next piece of the kubelet's answer.
const KUBELET_READ_TIMEOUT: Duration = Duration::from_secs(30);

pub fn routes() -> Router<AppState> {
    Router::new().route("/pods/{id}/logs", get(pod_logs))
}

/// The query string of `GET /pods/{id}/logs`, e.g. `?tail=20`.
#[derive(Debug, Deserialize)]
struct LogsQuery {
    /// Only the last N lines. `None` = all of them.
    tail: Option<usize>,
}

/// `GET /pods/{id}/logs[?tail=N]`
async fn pod_logs(
    State(store): State<AppState>,
    Path(id): Path<String>,
    query: Result<Query<LogsQuery>, QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(LogsQuery { tail }) = query?;

    // 1. Find where the logs are: the pod's node and container.
    let pod = store
        .get_pod(&id)?
        .ok_or_else(|| ApiError::NotFound(format!("pod '{id}' not found")))?;
    let Some(node_name) = pod.node else {
        return Err(ApiError::Conflict(format!(
            "pod '{id}' is not scheduled yet, so it has no logs"
        )));
    };
    let Some(container_id) = pod.container_id else {
        return Err(ApiError::Conflict(format!(
            "pod '{id}' has no container yet (the kubelet on '{node_name}' has not started it)"
        )));
    };
    let node = store.get_node(&node_name)?.ok_or_else(|| {
        ApiError::Conflict(format!(
            "pod '{id}' is on node '{node_name}', which is no longer registered"
        ))
    })?;

    // 2. Ask that node's kubelet.
    let url = kubelet_logs_url(&node.address, &container_id, tail).ok_or_else(|| {
        ApiError::BadGateway(format!(
            "node '{node_name}' has an unusable address '{}'",
            node.address
        ))
    })?;
    let kubelet = reqwest::Client::builder()
        .connect_timeout(KUBELET_CONNECT_TIMEOUT)
        .read_timeout(KUBELET_READ_TIMEOUT)
        .build()
        .map_err(|err| ApiError::Internal(format!("cannot create HTTP client: {err}")))?;
    let response = kubelet.get(url).send().await.map_err(|err| {
        ApiError::BadGateway(format!(
            "cannot reach the kubelet on node '{node_name}' at {} ({})",
            node.address,
            root_cause(&err)
        ))
    })?;

    let status = response.status();
    if !status.is_success() {
        // Show the kubelet's own error message if it sent an ErrorResponse.
        let body = response.text().await.unwrap_or_default();
        let message = serde_json::from_str::<ErrorResponse>(&body)
            .map(|error| error.error)
            .unwrap_or_else(|_| body.trim().to_string());
        return Err(ApiError::BadGateway(format!(
            "the kubelet on node '{node_name}' answered {status}: {message}"
        )));
    }

    // 3. Pass the logs through as they arrive, without reading them all into
    //    memory first.
    let body = Body::from_stream(response.bytes_stream());
    Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response())
}

/// `http://<address>/containers/<container_id>/logs[?tail=N]`, or `None` if
/// the node's address can't be turned into a URL.
///
/// The container id is percent-encoded, so it can't change the path.
fn kubelet_logs_url(address: &str, container_id: &str, tail: Option<usize>) -> Option<Url> {
    // Node addresses are normally "host:port"; accept a full URL too.
    let base = if address.contains("://") {
        address.to_string()
    } else {
        format!("http://{address}")
    };
    let mut url = Url::parse(&base).ok()?;
    url.path_segments_mut()
        .ok()?
        .pop_if_empty()
        .extend(["containers", container_id, "logs"]);
    if let Some(lines) = tail {
        url.query_pairs_mut()
            .append_pair("tail", &lines.to_string());
    }
    Some(url)
}

/// The innermost error message, e.g. "Connection refused (os error 61)"
/// instead of reqwest's generic "error sending request for url (...)".
fn root_cause(err: &dyn Error) -> String {
    let mut current = err;
    while let Some(source) = current.source() {
        current = source;
    }
    current.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kubelet_url_is_built_from_the_node_address() {
        let url = kubelet_logs_url("10.0.0.11:10250", "a1b2c3", None).unwrap();
        assert_eq!(
            url.as_str(),
            "http://10.0.0.11:10250/containers/a1b2c3/logs"
        );

        let url = kubelet_logs_url("http://worker-1:10250/", "a1b2c3", Some(20)).unwrap();
        assert_eq!(
            url.as_str(),
            "http://worker-1:10250/containers/a1b2c3/logs?tail=20"
        );
    }

    #[test]
    fn container_id_cannot_change_the_path() {
        let url = kubelet_logs_url("10.0.0.11:10250", "../x?y", None).unwrap();
        assert_eq!(
            url.as_str(),
            "http://10.0.0.11:10250/containers/..%2Fx%3Fy/logs"
        );
    }

    #[test]
    fn unusable_address_gives_none() {
        assert!(kubelet_logs_url("", "a1b2c3", None).is_none());
        assert!(kubelet_logs_url("mailto:x", "a1b2c3", None).is_none());
    }
}
