//! HTTP client for the API server (see `docs/API.md`).
//!
//! This is the only file in the control plane that knows about URLs, status
//! codes and JSON. The loops in `main.rs` call these methods and hand the
//! typed results from `common` to the pure decision functions.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use common::{
    BindingRequest, CreatePodRequest, Deployment, ErrorResponse, Node, NodeStatus,
    NodeStatusUpdate, Pod, PodSpec,
};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;

/// How long to wait for one request. Shorter than a scheduler tick would be
/// too tight; much longer would stall the loops when the server hangs.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// What happened when the scheduler tried to bind a pod.
#[derive(Debug, PartialEq, Eq)]
pub enum BindOutcome {
    Bound,
    /// `409`: the pod was already bound, or the node is full or `NotReady`.
    /// Normal when our snapshot was a little out of date; retry next tick.
    Conflict(String),
}

#[derive(Clone)]
pub struct ApiClient {
    /// e.g. `http://127.0.0.1:6443`, without a trailing slash.
    base: String,
    http: Client,
}

impl ApiClient {
    /// `server` may be `10.0.0.10:6443` or `http://10.0.0.10:6443`.
    pub fn new(server: &str) -> Result<Self> {
        let base = if server.contains("://") {
            server.trim_end_matches('/').to_string()
        } else {
            format!("http://{}", server.trim_end_matches('/'))
        };
        let http = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("cannot create HTTP client")?;
        Ok(Self { base, http })
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    // --- Reads -------------------------------------------------------------

    /// `GET /nodes`
    pub async fn list_nodes(&self) -> Result<Vec<Node>> {
        self.get_json("/nodes").await
    }

    /// `GET /pods`
    pub async fn list_pods(&self) -> Result<Vec<Pod>> {
        self.get_json("/pods").await
    }

    /// `GET /pods?unscheduled=true`
    pub async fn list_unscheduled_pods(&self) -> Result<Vec<Pod>> {
        self.get_json("/pods?unscheduled=true").await
    }

    /// `GET /deployments`
    pub async fn list_deployments(&self) -> Result<Vec<Deployment>> {
        self.get_json("/deployments").await
    }

    // --- Writes ------------------------------------------------------------

    /// `PUT /pods/{id}/binding` (scheduler)
    pub async fn bind_pod(&self, pod_id: &str, node: &str) -> Result<BindOutcome> {
        let request = self
            .http
            .put(self.url(&format!("/pods/{pod_id}/binding")))
            .json(&BindingRequest { node: node.into() });
        match send(request).await {
            Ok(_) => Ok(BindOutcome::Bound),
            Err(ApiError::Status(StatusCode::CONFLICT, message)) => {
                Ok(BindOutcome::Conflict(message))
            }
            Err(err) => Err(err.into()),
        }
    }

    /// `POST /pods` (controller). Returns the new pod, with its id.
    pub async fn create_pod(&self, deployment: &str, spec: &PodSpec) -> Result<Pod> {
        let body = CreatePodRequest {
            deployment: Some(deployment.into()),
            spec: spec.clone(),
        };
        let request = self.http.post(self.url("/pods")).json(&body);
        Ok(send(request).await?.json().await?)
    }

    /// `DELETE /pods/{id}` (controller). A `404` counts as success: the pod
    /// is already gone, which is what we wanted.
    pub async fn delete_pod(&self, pod_id: &str) -> Result<()> {
        let request = self.http.delete(self.url(&format!("/pods/{pod_id}")));
        match send(request).await {
            Ok(_) | Err(ApiError::Status(StatusCode::NOT_FOUND, _)) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    /// `PUT /nodes/{name}/status` (node monitor)
    pub async fn set_node_status(&self, node: &str, status: NodeStatus) -> Result<()> {
        let request = self
            .http
            .put(self.url(&format!("/nodes/{node}/status")))
            .json(&NodeStatusUpdate { status });
        send(request).await?;
        Ok(())
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = send(self.http.get(self.url(path))).await?;
        response
            .json()
            .await
            .with_context(|| format!("GET {path}: unexpected response body"))
    }
}

/// A failed request: either we never got an answer, or a non-2xx one.
#[derive(Debug)]
enum ApiError {
    Transport(reqwest::Error),
    Status(StatusCode, String),
}

impl From<ApiError> for anyhow::Error {
    fn from(err: ApiError) -> Self {
        match err {
            ApiError::Transport(e) => anyhow!("cannot reach API server: {e}"),
            ApiError::Status(status, message) => anyhow!("API server answered {status}: {message}"),
        }
    }
}

/// Sends the request; any non-2xx answer becomes `ApiError::Status` with the
/// message from the `ErrorResponse` body (or the raw body if it isn't one).
async fn send(request: RequestBuilder) -> Result<reqwest::Response, ApiError> {
    let response = request.send().await.map_err(ApiError::Transport)?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    let message = serde_json::from_str::<ErrorResponse>(&body)
        .map(|e| e.error)
        .unwrap_or(body);
    Err(ApiError::Status(status, message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_http_scheme_when_missing() {
        let client = ApiClient::new("10.0.0.10:6443").unwrap();
        assert_eq!(client.base_url(), "http://10.0.0.10:6443");
    }

    #[test]
    fn keeps_scheme_and_drops_trailing_slash() {
        let client = ApiClient::new("http://localhost:6443/").unwrap();
        assert_eq!(client.base_url(), "http://localhost:6443");
        assert_eq!(client.url("/pods"), "http://localhost:6443/pods");
    }
}
