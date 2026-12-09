//! HTTP client for the API server (see docs/API.md).
//!
//! Every call the kubelet makes to the control plane goes through
//! [`ApiClient`]. Besides sending requests, it turns the HTTP status codes
//! that are part of the contract into results the loops can act on:
//!
//! | Response                         | Meaning for the kubelet                     |
//! |----------------------------------|---------------------------------------------|
//! | heartbeat → 404                  | [`HeartbeatOutcome::NodeUnknown`]: register again |
//! | status update → 404              | [`StatusOutcome::Gone`]: pod already deleted (fine for the stopped signal) |
//! | status update → 409              | [`StatusOutcome::Rejected`]: e.g. `Running` for a `Terminating` pod; don't retry |
//! | connection refused / timeout     | [`ApiError::Unreachable`]: warn, try again next tick |
//!
//! Every request has a timeout, so a hung API server can never freeze a loop.

use std::time::Duration;

use common::{ErrorResponse, HeartbeatRequest, Node, Pod, PodStatusUpdate, RegisterNodeRequest};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::de::DeserializeOwned;

/// Longest a whole request may take.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// Longest establishing the TCP connection may take.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// Connection refused, DNS failure or timeout: the server is down or slow.
    #[error("API server unreachable: {0}")]
    Unreachable(String),
    /// 404, with the server's message.
    #[error("not found: {0}")]
    NotFound(String),
    /// 409, with the server's message.
    #[error("conflict: {0}")]
    Conflict(String),
    /// Any other non-2xx status.
    #[error("HTTP {status}: {message}")]
    Http { status: u16, message: String },
    /// The response body was not the JSON we expected.
    #[error("unexpected response: {0}")]
    Decode(String),
    /// The configured API server URL is not a valid base URL.
    #[error("invalid API server URL '{0}'")]
    InvalidUrl(String),
}

pub type Result<T> = std::result::Result<T, ApiError>;

/// Result of a heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    Ok,
    /// The server has no node with this name (e.g. its database was reset):
    /// the kubelet must register again.
    NodeUnknown,
}

/// Result of `PUT /pods/{id}/status`.
#[derive(Debug, Clone, PartialEq)]
pub enum StatusOutcome {
    /// Accepted; the pod as the server now has it. For the stopped signal
    /// this is the pod's final state (the record is already deleted).
    Updated(Pod),
    /// 404: the pod no longer exists.
    Gone,
    /// 409: the server refused this transition (reason from the server).
    Rejected(String),
}

/// Client for the API server. Cheap to clone (shares one connection pool).
#[derive(Clone, Debug)]
pub struct ApiClient {
    http: Client,
    base: Url,
}

impl ApiClient {
    /// A client for `base_url` (e.g. `http://127.0.0.1:6443`) with the
    /// default timeouts.
    pub fn new(base_url: &str) -> Result<Self> {
        Self::with_timeouts(base_url, REQUEST_TIMEOUT, CONNECT_TIMEOUT)
    }

    pub fn with_timeouts(base_url: &str, request: Duration, connect: Duration) -> Result<Self> {
        let base = Url::parse(base_url).map_err(|_| ApiError::InvalidUrl(base_url.to_string()))?;
        if base.cannot_be_a_base() || !matches!(base.scheme(), "http" | "https") {
            return Err(ApiError::InvalidUrl(base_url.to_string()));
        }
        let http = Client::builder()
            .timeout(request)
            .connect_timeout(connect)
            .build()
            .map_err(|e| ApiError::Unreachable(e.to_string()))?;
        Ok(Self { http, base })
    }

    pub fn base_url(&self) -> &str {
        self.base.as_str()
    }

    /// `POST /nodes`: register this node, or re-register it after a restart.
    pub async fn register(&self, request: &RegisterNodeRequest) -> Result<Node> {
        let response = self
            .send(self.http.post(self.url(&["nodes"])).json(request))
            .await?;
        json(response).await
    }

    /// `POST /nodes/{name}/heartbeat`.
    pub async fn heartbeat(
        &self,
        node: &str,
        request: &HeartbeatRequest,
    ) -> Result<HeartbeatOutcome> {
        let url = self.url(&["nodes", node, "heartbeat"]);
        match self.send(self.http.post(url).json(request)).await {
            Ok(_) => Ok(HeartbeatOutcome::Ok),
            Err(ApiError::NotFound(_)) => Ok(HeartbeatOutcome::NodeUnknown),
            Err(e) => Err(e),
        }
    }

    /// `GET /pods?node={name}`: the pods bound to this node, in any phase.
    pub async fn pods_on_node(&self, node: &str) -> Result<Vec<Pod>> {
        let request = self.http.get(self.url(&["pods"])).query(&[("node", node)]);
        json(self.send(request).await?).await
    }

    /// `GET /pods/{id}`; `None` if the pod does not exist (anymore).
    pub async fn get_pod(&self, id: &str) -> Result<Option<Pod>> {
        match self.send(self.http.get(self.url(&["pods", id]))).await {
            Ok(response) => json(response).await.map(Some),
            Err(ApiError::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `PUT /pods/{id}/status`.
    pub async fn update_pod_status(
        &self,
        id: &str,
        update: &PodStatusUpdate,
    ) -> Result<StatusOutcome> {
        let url = self.url(&["pods", id, "status"]);
        match self.send(self.http.put(url).json(update)).await {
            Ok(response) => json(response).await.map(StatusOutcome::Updated),
            Err(ApiError::NotFound(_)) => Ok(StatusOutcome::Gone),
            Err(ApiError::Conflict(reason)) => Ok(StatusOutcome::Rejected(reason)),
            Err(e) => Err(e),
        }
    }

    /// Base URL plus path segments, each percent-encoded.
    fn url(&self, segments: &[&str]) -> Url {
        let mut url = self.base.clone();
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().extend(segments);
        }
        url
    }

    /// Sends the request; any non-2xx status becomes an [`ApiError`].
    async fn send(&self, request: RequestBuilder) -> Result<Response> {
        let response = request
            .send()
            .await
            .map_err(|e| ApiError::Unreachable(e.to_string()))?;
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(error_from(response).await)
        }
    }
}

async fn json<T: DeserializeOwned>(response: Response) -> Result<T> {
    response
        .json()
        .await
        .map_err(|e| ApiError::Decode(e.to_string()))
}

/// Builds an error from a non-2xx response, using the server's
/// `ErrorResponse { "error": "..." }` message when there is one.
async fn error_from(response: Response) -> ApiError {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let message = serde_json::from_str::<ErrorResponse>(&body)
        .map(|e| e.error)
        .unwrap_or_else(|_| {
            if body.is_empty() {
                status.canonical_reason().unwrap_or("").to_string()
            } else {
                body
            }
        });
    match status {
        StatusCode::NOT_FOUND => ApiError::NotFound(message),
        StatusCode::CONFLICT => ApiError::Conflict(message),
        _ => ApiError::Http {
            status: status.as_u16(),
            message,
        },
    }
}

/// Exponential backoff: each delay doubles, up to `max`, until [`reset`].
///
/// Used where the kubelet retries in a loop (e.g. registering at startup
/// while the API server is still down), so it neither gives up nor floods
/// the server.
///
/// [`reset`]: Backoff::reset
#[derive(Debug, Clone)]
pub struct Backoff {
    initial: Duration,
    max: Duration,
    next: Duration,
}

impl Backoff {
    pub fn new(initial: Duration, max: Duration) -> Self {
        Self {
            initial,
            max,
            next: initial.min(max),
        }
    }

    /// The delay to wait now; the following one will be twice as long.
    pub fn next_delay(&mut self) -> Duration {
        let delay = self.next;
        self.next = (self.next * 2).min(self.max);
        delay
    }

    /// Back to the initial delay (call after a success).
    pub fn reset(&mut self) {
        self.next = self.initial.min(self.max);
    }
}

impl Default for Backoff {
    /// 0.5 s, 1 s, 2 s, 4 s, 8 s, 10 s, 10 s, ...
    fn default() -> Self {
        Self::new(Duration::from_millis(500), Duration::from_secs(10))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_up_to_the_cap_and_resets() {
        let mut backoff = Backoff::default();
        let delays: Vec<u64> = (0..7)
            .map(|_| backoff.next_delay().as_millis() as u64)
            .collect();
        assert_eq!(delays, vec![500, 1000, 2000, 4000, 8000, 10000, 10000]);
        backoff.reset();
        assert_eq!(backoff.next_delay(), Duration::from_millis(500));
    }

    #[test]
    fn backoff_initial_above_max_is_capped() {
        let mut backoff = Backoff::new(Duration::from_secs(30), Duration::from_secs(5));
        assert_eq!(backoff.next_delay(), Duration::from_secs(5));
    }

    #[test]
    fn urls_are_built_and_encoded() {
        let client = ApiClient::new("http://10.0.0.1:6443/").unwrap();
        assert_eq!(
            client.url(&["nodes", "worker-1", "heartbeat"]).as_str(),
            "http://10.0.0.1:6443/nodes/worker-1/heartbeat"
        );
        assert_eq!(
            client.url(&["pods", "a b?c"]).as_str(),
            "http://10.0.0.1:6443/pods/a%20b%3Fc"
        );
        let no_slash = ApiClient::new("http://localhost:6443").unwrap();
        assert_eq!(
            no_slash.url(&["pods"]).as_str(),
            "http://localhost:6443/pods"
        );
    }

    #[test]
    fn invalid_base_urls_are_rejected() {
        for bad in ["", "localhost:6443", "ftp://host", "not a url"] {
            assert!(
                matches!(ApiClient::new(bad), Err(ApiError::InvalidUrl(_))),
                "{bad}"
            );
        }
    }
}
