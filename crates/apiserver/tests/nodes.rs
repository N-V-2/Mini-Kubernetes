//! Integration tests for the `/nodes` endpoints.
//!
//! Each test builds the real router on an in-memory database and sends HTTP
//! requests to it directly (no network socket needed).

use std::time::Duration;

use apiserver::now_millis;
use apiserver::store::Store;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use common::{
    ErrorResponse, HeartbeatRequest, Node, NodeStatus, NodeStatusUpdate, RegisterNodeRequest,
    Resources,
};
use http_body_util::BodyExt;
use serde::de::DeserializeOwned;
use serde::Serialize;
use tower::ServiceExt;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn app() -> Router {
    apiserver::router(Store::open_in_memory().expect("in-memory database"))
}

/// Sends one request and returns the status code and raw body.
async fn send(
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

fn json<T: Serialize>(value: &T) -> Option<String> {
    Some(serde_json::to_string(value).expect("serializable"))
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> T {
    serde_json::from_slice(body)
        .unwrap_or_else(|err| panic!("bad JSON body ({err}): {}", String::from_utf8_lossy(body)))
}

fn register_request(name: &str, address: &str, cpu: u32, mem: u32) -> RegisterNodeRequest {
    RegisterNodeRequest {
        name: name.into(),
        address: address.into(),
        capacity: Resources::new(cpu, mem),
    }
}

async fn register(app: &Router, name: &str) -> Node {
    let request = register_request(name, "10.0.0.11:10250", 2000, 2048);
    let (status, body) = send(app, Method::POST, "/nodes", json(&request)).await;
    assert_eq!(status, StatusCode::CREATED);
    parse(&body)
}

async fn get_node(app: &Router, name: &str) -> Node {
    let (status, body) = send(app, Method::GET, &format!("/nodes/{name}"), None).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

async fn set_status(app: &Router, name: &str, status: NodeStatus) -> (StatusCode, Vec<u8>) {
    let uri = format!("/nodes/{name}/status");
    send(app, Method::PUT, &uri, json(&NodeStatusUpdate { status })).await
}

async fn heartbeat(app: &Router, name: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/nodes/{name}/heartbeat");
    let request = HeartbeatRequest {
        used: Resources::new(340, 610),
    };
    send(app, Method::POST, &uri, json(&request)).await
}

/// Checks the status code and that the body is an `ErrorResponse`.
fn assert_error(response: (StatusCode, Vec<u8>), expected: StatusCode) {
    let (status, body) = response;
    assert_eq!(status, expected);
    let error: ErrorResponse = parse(&body);
    assert!(!error.error.is_empty());
}

// ---------------------------------------------------------------------------
// POST /nodes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn register_creates_ready_node() {
    let app = app();
    let before = now_millis();
    let request = register_request("worker-1", "10.0.0.11:10250", 2000, 2048);

    let (status, body) = send(&app, Method::POST, "/nodes", json(&request)).await;

    assert_eq!(status, StatusCode::CREATED);
    let node: Node = parse(&body);
    assert_eq!(node.name, "worker-1");
    assert_eq!(node.address, "10.0.0.11:10250");
    assert_eq!(node.capacity, Resources::new(2000, 2048));
    assert_eq!(node.allocatable, Resources::new(2000, 2048));
    assert_eq!(node.status, NodeStatus::Ready);
    assert!(node.last_heartbeat >= before && node.last_heartbeat <= now_millis());

    // It was stored, not just echoed back.
    assert_eq!(get_node(&app, "worker-1").await, node);
}

#[tokio::test]
async fn reregister_updates_existing_node() {
    let app = app();
    let first = register(&app, "worker-1").await;
    let (status, _) = set_status(&app, "worker-1", NodeStatus::NotReady).await;
    assert_eq!(status, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(5)).await;

    // The kubelet restarts with a new address and a bigger machine.
    let request = register_request("worker-1", "10.0.0.99:10250", 4000, 8192);
    let (status, body) = send(&app, Method::POST, "/nodes", json(&request)).await;

    assert_eq!(status, StatusCode::CREATED);
    let node: Node = parse(&body);
    assert_eq!(node.address, "10.0.0.99:10250");
    assert_eq!(node.capacity, Resources::new(4000, 8192));
    assert_eq!(node.allocatable, Resources::new(4000, 8192));
    assert_eq!(node.status, NodeStatus::Ready);
    assert!(node.last_heartbeat > first.last_heartbeat);

    // Still one node, holding the new values.
    let (_, body) = send(&app, Method::GET, "/nodes", None).await;
    let nodes: Vec<Node> = parse(&body);
    assert_eq!(nodes, vec![node]);
}

#[tokio::test]
async fn register_rejects_invalid_names_and_addresses() {
    let app = app();
    for request in [
        register_request("", "10.0.0.11:10250", 2000, 2048),
        register_request("a/b", "10.0.0.11:10250", 2000, 2048),
        register_request("worker-1", "", 2000, 2048),
    ] {
        let response = send(&app, Method::POST, "/nodes", json(&request)).await;
        assert_error(response, StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn register_rejects_malformed_json() {
    let app = app();
    let bad_bodies = ["not json", r#"{ "name": "worker-1" }"#];
    for body in bad_bodies {
        let response = send(&app, Method::POST, "/nodes", Some(body.to_string())).await;
        assert_error(response, StatusCode::BAD_REQUEST);
    }
}

// ---------------------------------------------------------------------------
// POST /nodes/{name}/heartbeat
// ---------------------------------------------------------------------------

#[tokio::test]
async fn heartbeat_updates_last_heartbeat() {
    let app = app();
    let registered = register(&app, "worker-1").await;
    tokio::time::sleep(Duration::from_millis(5)).await;

    let (status, body) = heartbeat(&app, "worker-1").await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    let node = get_node(&app, "worker-1").await;
    assert!(node.last_heartbeat > registered.last_heartbeat);
    assert_eq!(node.status, NodeStatus::Ready);
}

#[tokio::test]
async fn heartbeat_makes_not_ready_node_ready() {
    let app = app();
    register(&app, "worker-1").await;
    set_status(&app, "worker-1", NodeStatus::NotReady).await;

    let (status, _) = heartbeat(&app, "worker-1").await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(get_node(&app, "worker-1").await.status, NodeStatus::Ready);
}

#[tokio::test]
async fn heartbeat_for_unknown_node_is_404() {
    let app = app();
    assert_error(heartbeat(&app, "ghost").await, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn heartbeat_rejects_malformed_json() {
    let app = app();
    register(&app, "worker-1").await;
    let uri = "/nodes/worker-1/heartbeat";
    let response = send(&app, Method::POST, uri, Some("{}".to_string())).await;
    assert_error(response, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// GET /nodes, GET /nodes/{name}
// ---------------------------------------------------------------------------

#[tokio::test]
async fn list_nodes_is_empty_at_first() {
    let app = app();
    let (status, body) = send(&app, Method::GET, "/nodes", None).await;
    assert_eq!(status, StatusCode::OK);
    let nodes: Vec<Node> = parse(&body);
    assert!(nodes.is_empty());
}

#[tokio::test]
async fn list_nodes_returns_all_sorted_by_name() {
    let app = app();
    for name in ["worker-3", "worker-1", "worker-2"] {
        register(&app, name).await;
    }

    let (status, body) = send(&app, Method::GET, "/nodes", None).await;

    assert_eq!(status, StatusCode::OK);
    let nodes: Vec<Node> = parse(&body);
    let names: Vec<&str> = nodes.iter().map(|n| n.name.as_str()).collect();
    assert_eq!(names, ["worker-1", "worker-2", "worker-3"]);
}

#[tokio::test]
async fn get_node_returns_the_node() {
    let app = app();
    let registered = register(&app, "worker-1").await;
    register(&app, "worker-2").await;

    assert_eq!(get_node(&app, "worker-1").await, registered);
}

#[tokio::test]
async fn get_unknown_node_is_404() {
    let app = app();
    let response = send(&app, Method::GET, "/nodes/ghost", None).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------
// PUT /nodes/{name}/status
// ---------------------------------------------------------------------------

#[tokio::test]
async fn update_status_marks_node_not_ready() {
    let app = app();
    let registered = register(&app, "worker-1").await;

    let (status, body) = set_status(&app, "worker-1", NodeStatus::NotReady).await;

    assert_eq!(status, StatusCode::OK);
    let node: Node = parse(&body);
    assert_eq!(node.status, NodeStatus::NotReady);
    // Only the status changes.
    assert_eq!(
        node,
        Node {
            status: NodeStatus::NotReady,
            ..registered
        }
    );
    assert_eq!(get_node(&app, "worker-1").await, node);
}

#[tokio::test]
async fn update_status_for_unknown_node_is_404() {
    let app = app();
    let response = set_status(&app, "ghost", NodeStatus::NotReady).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn update_status_rejects_unknown_status() {
    let app = app();
    register(&app, "worker-1").await;
    let body = r#"{ "status": "Sleeping" }"#.to_string();
    let response = send(&app, Method::PUT, "/nodes/worker-1/status", Some(body)).await;
    assert_error(response, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// Errors outside the node handlers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unknown_paths_and_methods_return_error_json() {
    let app = app();
    let response = send(&app, Method::GET, "/no-such-thing", None).await;
    assert_error(response, StatusCode::NOT_FOUND);

    let response = send(&app, Method::DELETE, "/nodes", None).await;
    assert_error(response, StatusCode::METHOD_NOT_ALLOWED);
}
