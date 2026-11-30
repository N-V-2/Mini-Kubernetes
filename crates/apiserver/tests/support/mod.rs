//! Helpers shared by the integration test files.
//!
//! Each test file compiles this module separately and uses only some of the
//! helpers, so unused ones are not an error here.
#![allow(dead_code)]

use apiserver::store::Store;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use common::{ErrorResponse, Node, NodeStatus, NodeStatusUpdate, RegisterNodeRequest, Resources};
use http_body_util::BodyExt;
use serde::de::DeserializeOwned;
use serde::Serialize;
use tower::ServiceExt;

/// A router on a fresh in-memory database.
pub fn app() -> Router {
    apiserver::router(Store::open_in_memory().expect("in-memory database"))
}

/// Sends one request and returns the status code and raw body.
pub async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<String>,
) -> (StatusCode, Vec<u8>) {
    let builder = Request::builder().method(method).uri(uri);
    let request = match body {
        Some(json) => builder
            .header("content-type", "application/json")
            .body(Body::from(json)),
        None => builder.body(Body::empty()),
    }
    .expect("valid request");

    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, bytes.to_vec())
}

pub fn json<T: Serialize>(value: &T) -> Option<String> {
    Some(serde_json::to_string(value).expect("serializable"))
}

pub fn parse<T: DeserializeOwned>(body: &[u8]) -> T {
    serde_json::from_slice(body)
        .unwrap_or_else(|err| panic!("bad JSON body ({err}): {}", String::from_utf8_lossy(body)))
}

pub fn register_request(name: &str, address: &str, cpu: u32, mem: u32) -> RegisterNodeRequest {
    RegisterNodeRequest {
        name: name.into(),
        address: address.into(),
        capacity: Resources::new(cpu, mem),
    }
}

pub async fn register(app: &Router, name: &str) -> Node {
    let request = register_request(name, "10.0.0.11:10250", 2000, 2048);
    let (status, body) = send(app, Method::POST, "/nodes", json(&request)).await;
    assert_eq!(status, StatusCode::CREATED);
    parse(&body)
}

pub async fn get_node(app: &Router, name: &str) -> Node {
    let (status, body) = send(app, Method::GET, &format!("/nodes/{name}"), None).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

pub async fn set_node_status(
    app: &Router,
    name: &str,
    status: NodeStatus,
) -> (StatusCode, Vec<u8>) {
    let uri = format!("/nodes/{name}/status");
    send(app, Method::PUT, &uri, json(&NodeStatusUpdate { status })).await
}

/// Checks the status code and that the body is an `ErrorResponse`.
pub fn assert_error(response: (StatusCode, Vec<u8>), expected: StatusCode) {
    let (status, body) = response;
    assert_eq!(status, expected);
    let error: ErrorResponse = parse(&body);
    assert!(!error.error.is_empty());
}
