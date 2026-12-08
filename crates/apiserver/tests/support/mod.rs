//! Helpers shared by the integration test files.
//!
//! Each test file compiles this module separately and uses only some of the
//! helpers, so unused ones are not an error here.
#![allow(dead_code)]

use std::collections::BTreeMap;

use apiserver::store::Store;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use common::{
    BindingRequest, CreatePodRequest, ErrorResponse, Node, NodeStatus, NodeStatusUpdate, Pod,
    PodPhase, PodSpec, PodStatusUpdate, RegisterNodeRequest, Resources,
};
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

/// Registers a node with the given capacity.
pub async fn add_node(app: &Router, name: &str, cpu: u32, mem: u32) -> Node {
    let request = register_request(name, "10.0.0.11:10250", cpu, mem);
    let (status, body) = send(app, Method::POST, "/nodes", json(&request)).await;
    assert_eq!(status, StatusCode::CREATED);
    parse(&body)
}

pub async fn allocatable(app: &Router, node: &str) -> Resources {
    get_node(app, node).await.allocatable
}

// ---------------------------------------------------------------------------
// Pods
// ---------------------------------------------------------------------------

pub fn create_request(deployment: Option<&str>, cpu: u32, mem: u32) -> CreatePodRequest {
    CreatePodRequest {
        deployment: deployment.map(String::from),
        spec: PodSpec {
            image: "nginx:1.27".into(),
            resources: Resources::new(cpu, mem),
            ports: vec![80],
            env: BTreeMap::from([("MODE".to_string(), "test".to_string())]),
        },
    }
}

pub async fn create_pod(app: &Router, deployment: Option<&str>, cpu: u32, mem: u32) -> Pod {
    let request = create_request(deployment, cpu, mem);
    let (status, body) = send(app, Method::POST, "/pods", json(&request)).await;
    assert_eq!(status, StatusCode::CREATED);
    parse(&body)
}

pub async fn bind(app: &Router, id: &str, node: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/pods/{id}/binding");
    let request = BindingRequest { node: node.into() };
    send(app, Method::PUT, &uri, json(&request)).await
}

/// A status report, as the kubelet would send it.
pub async fn report(
    app: &Router,
    id: &str,
    phase: PodPhase,
    container_id: Option<&str>,
) -> (StatusCode, Vec<u8>) {
    let uri = format!("/pods/{id}/status");
    let update = PodStatusUpdate {
        phase,
        container_id: container_id.map(String::from),
        message: None,
    };
    send(app, Method::PUT, &uri, json(&update)).await
}

/// `Some(pod)` if it exists, `None` if the server answers 404.
pub async fn find_pod(app: &Router, id: &str) -> Option<Pod> {
    let (status, body) = send(app, Method::GET, &format!("/pods/{id}"), None).await;
    match status {
        StatusCode::OK => Some(parse(&body)),
        StatusCode::NOT_FOUND => None,
        other => panic!("unexpected status {other}"),
    }
}

/// Checks the status code and that the body is an `ErrorResponse`.
pub fn assert_error(response: (StatusCode, Vec<u8>), expected: StatusCode) {
    let (status, body) = response;
    assert_eq!(status, expected);
    let error: ErrorResponse = parse(&body);
    assert!(!error.error.is_empty());
}
