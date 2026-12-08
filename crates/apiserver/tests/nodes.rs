//! Integration tests for the `/nodes` endpoints.
//!
//! Each test builds the real router on an in-memory database and sends HTTP
//! requests to it directly (no network socket needed).

mod support;

use std::time::Duration;

use apiserver::now_millis;
use axum::http::{Method, StatusCode};
use axum::Router;
use common::{HeartbeatRequest, Node, NodeStatus, Resources};
use support::{
    app, assert_error, get_node, json, parse, register, register_request, send, set_node_status,
};

async fn heartbeat(app: &Router, name: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/nodes/{name}/heartbeat");
    let request = HeartbeatRequest {
        used: Resources::new(340, 610),
    };
    send(app, Method::POST, &uri, json(&request)).await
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
    let (status, _) = set_node_status(&app, "worker-1", NodeStatus::NotReady).await;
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
    set_node_status(&app, "worker-1", NodeStatus::NotReady).await;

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

    let (status, body) = set_node_status(&app, "worker-1", NodeStatus::NotReady).await;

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
    let response = set_node_status(&app, "ghost", NodeStatus::NotReady).await;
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
