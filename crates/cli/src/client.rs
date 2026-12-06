//! A small HTTP client for the API server (see docs/API.md).
//!
//! Every request `mkctl` makes goes through `ApiClient`, so the commands in
//! `commands.rs` only deal with typed values from `common` and never with
//! URLs, status codes or JSON.

use std::error::Error;
use std::fmt;
use std::time::Duration;

use common::{Deployment, ErrorResponse, Manifest, Node, Pod, ScaleRequest};
use reqwest::blocking::{Client, RequestBuilder};
use reqwest::{StatusCode, Url};
use serde::de::DeserializeOwned;

/// How long to wait for the API server before giving up.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a request failed.
#[derive(Debug)]
pub enum ClientError {
    /// `--server` / `MKCTL_SERVER` is not a usable URL.
    BadServerUrl(String),
    /// Nothing answered at the server address (not running, wrong address).
    Unreachable { server: String, cause: String },
    /// The server answered with a non-2xx status and this message.
    Api { status: StatusCode, message: String },
    /// Anything else: a timeout, a response we could not read, ...
    Other(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::BadServerUrl(server) => write!(
                f,
                "'{server}' is not a valid server address \
                 (expected something like http://127.0.0.1:{})",
                common::DEFAULT_API_PORT
            ),
            ClientError::Unreachable { server, cause } => write!(
                f,
                "cannot reach the API server at {server} ({cause}).\n\
                 Is the apiserver running? Point mkctl at it with --server or MKCTL_SERVER."
            ),
            ClientError::Api { status, message } => {
                write!(f, "server answered {status}: {message}")
            }
            ClientError::Other(message) => write!(f, "{message}"),
        }
    }
}

pub struct ApiClient {
    base_url: Url,
    http: Client,
}

impl ApiClient {
    /// A client for the API server at `server`, e.g. `http://10.0.0.10:6443`.
    /// `http://` is added if the address has no scheme.
    pub fn new(server: &str) -> Result<ApiClient, ClientError> {
        let with_scheme = if server.contains("://") {
            server.to_string()
        } else {
            format!("http://{server}")
        };
        let base_url = Url::parse(&with_scheme)
            .ok()
            // A URL like "mailto:x" parses but can't have paths added to it.
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| ClientError::BadServerUrl(server.to_string()))?;

        let http = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|err| ClientError::Other(format!("cannot create HTTP client: {err}")))?;

        Ok(ApiClient { base_url, http })
    }

    // -- Nodes --------------------------------------------------------------

    /// `GET /nodes`
    pub fn list_nodes(&self) -> Result<Vec<Node>, ClientError> {
        self.call_json(self.http.get(self.url(&["nodes"])))
    }

    // -- Pods ---------------------------------------------------------------

    /// `GET /pods`, or `GET /pods?deployment={name}` to list one
    /// deployment's pods.
    pub fn list_pods(&self, deployment: Option<&str>) -> Result<Vec<Pod>, ClientError> {
        let mut request = self.http.get(self.url(&["pods"]));
        if let Some(name) = deployment {
            request = request.query(&[("deployment", name)]);
        }
        self.call_json(request)
    }

    /// `DELETE /pods/{id}`
    pub fn delete_pod(&self, id: &str) -> Result<(), ClientError> {
        self.call(self.http.delete(self.url(&["pods", id])))
            .map(|_| ())
    }

    // -- Deployments --------------------------------------------------------

    /// `POST /apply`
    pub fn apply(&self, manifest: &Manifest) -> Result<Deployment, ClientError> {
        self.call_json(self.http.post(self.url(&["apply"])).json(manifest))
    }

    /// `GET /deployments`
    pub fn list_deployments(&self) -> Result<Vec<Deployment>, ClientError> {
        self.call_json(self.http.get(self.url(&["deployments"])))
    }

    /// `PUT /deployments/{name}/scale`
    pub fn scale(&self, name: &str, replicas: u32) -> Result<Deployment, ClientError> {
        let url = self.url(&["deployments", name, "scale"]);
        self.call_json(self.http.put(url).json(&ScaleRequest { replicas }))
    }

    /// `DELETE /deployments/{name}`
    pub fn delete_deployment(&self, name: &str) -> Result<(), ClientError> {
        self.call(self.http.delete(self.url(&["deployments", name])))
            .map(|_| ())
    }

    // -- Helpers ------------------------------------------------------------

    /// The server URL with `segments` added as path segments. Each segment is
    /// percent-encoded, so a name like `a b` can't change the path.
    fn url(&self, segments: &[&str]) -> Url {
        let mut url = self.base_url.clone();
        // `new` rejected URLs that can't have a path, so this always succeeds.
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().extend(segments);
        }
        url
    }

    /// Sends the request and returns the response if the status is 2xx.
    fn call(&self, request: RequestBuilder) -> Result<reqwest::blocking::Response, ClientError> {
        let response = request.send().map_err(|err| self.send_error(err))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }

        // Every non-2xx answer should be an `ErrorResponse`; show its message.
        // If it isn't (e.g. a proxy in between), show the raw body instead.
        let body = response.text().unwrap_or_default();
        let message = match serde_json::from_str::<ErrorResponse>(&body) {
            Ok(error) => error.error,
            Err(_) if body.trim().is_empty() => "(no details)".to_string(),
            Err(_) => body.trim().to_string(),
        };
        Err(ClientError::Api { status, message })
    }

    /// Like `call`, then reads the JSON body as `T`.
    fn call_json<T: DeserializeOwned>(&self, request: RequestBuilder) -> Result<T, ClientError> {
        self.call(request)?
            .json()
            .map_err(|err| ClientError::Other(format!("unexpected response from server: {err}")))
    }

    fn send_error(&self, err: reqwest::Error) -> ClientError {
        let server = self.base_url.as_str().trim_end_matches('/').to_string();
        if err.is_connect() {
            ClientError::Unreachable {
                server,
                cause: root_cause(&err),
            }
        } else if err.is_timeout() {
            ClientError::Other(format!(
                "the API server at {server} did not answer within {} seconds",
                REQUEST_TIMEOUT.as_secs()
            ))
        } else {
            ClientError::Other(format!("request to {server} failed: {}", root_cause(&err)))
        }
    }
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
    fn server_address_gets_http_scheme_and_paths_are_encoded() {
        let client = ApiClient::new("127.0.0.1:6443").unwrap();
        assert_eq!(
            client.url(&["deployments", "web", "scale"]).as_str(),
            "http://127.0.0.1:6443/deployments/web/scale"
        );
        assert_eq!(
            client.url(&["pods", "a b/c"]).as_str(),
            "http://127.0.0.1:6443/pods/a%20b%2Fc"
        );
    }

    #[test]
    fn trailing_slash_and_path_prefix_are_kept_correctly() {
        let client = ApiClient::new("http://example.com:6443/").unwrap();
        assert_eq!(
            client.url(&["nodes"]).as_str(),
            "http://example.com:6443/nodes"
        );
        let client = ApiClient::new("http://example.com/k8s/").unwrap();
        assert_eq!(
            client.url(&["nodes"]).as_str(),
            "http://example.com/k8s/nodes"
        );
    }

    #[test]
    fn bad_server_address_is_rejected() {
        for server in ["", "http://", "mailto:someone"] {
            assert!(
                matches!(ApiClient::new(server), Err(ClientError::BadServerUrl(_))),
                "{server:?} should be rejected"
            );
        }
    }
}
