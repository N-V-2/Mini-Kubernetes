//! `GET /pods/{id}/logs`: the API server asks the pod's kubelet. These tests
//! start a tiny fake kubelet HTTP server and point a node at it.

mod support;

use axum::body::Body;
use axum::extract::{Path, RawQuery};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use common::{ErrorResponse, PodPhase};
use http_body_util::BodyExt;
use support::*;
use tower::ServiceExt;

/// Starts a fake kubelet on a free local port and returns its address
/// ("127.0.0.1:<port>", the form a node registers with).
///
/// `GET /containers/{id}/logs` answers with the container id and the query
/// string it received, so tests can check what was asked. The container id
/// `missing` gets a 404 `ErrorResponse`, like a real kubelet would send.
async fn start_fake_kubelet() -> String {
    async fn logs(
        Path(container_id): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
        if container_id == "missing" {
            let error = ErrorResponse {
                error: "no such container".into(),
            };
            return Err((StatusCode::NOT_FOUND, Json(error)));
        }
        Ok(format!(
            "logs of {container_id}\nquery: {}\n",
            query.unwrap_or_default()
        ))
    }

    let kubelet = Router::new().route("/containers/{id}/logs", get(logs));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("free port");
    let address = listener.local_addr().expect("local address").to_string();
    tokio::spawn(async move { axum::serve(listener, kubelet).await });
    address
}

/// A local address where nothing is listening.
fn closed_port() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let address = listener.local_addr().expect("local address").to_string();
    drop(listener);
    address
}

/// Registers `worker-1` at `kubelet_address`, then creates a pod, binds it
/// there and reports it Running in container `container_id`.
async fn running_pod(app: &Router, kubelet_address: &str, container_id: &str) -> String {
    let request = register_request("worker-1", kubelet_address, 2000, 2048);
    let (status, _) = send(app, Method::POST, "/nodes", json(&request)).await;
    assert_eq!(status, StatusCode::CREATED);

    let pod = create_pod(app, Some("web"), 250, 128).await;
    assert_eq!(bind(app, &pod.id, "worker-1").await.0, StatusCode::OK);
    let (status, _) = report(app, &pod.id, PodPhase::Running, Some(container_id)).await;
    assert_eq!(status, StatusCode::OK);
    pod.id
}

fn text(body: &[u8]) -> String {
    String::from_utf8_lossy(body).into_owned()
}

#[tokio::test]
async fn logs_come_from_the_pods_kubelet() {
    let app = app();
    let kubelet = start_fake_kubelet().await;
    let id = running_pod(&app, &kubelet, "c0ffee").await;

    let request = Request::builder()
        .uri(format!("/pods/{id}/logs"))
        .body(Body::empty())
        .expect("valid request");
    let response = app.clone().oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response.headers().get(header::CONTENT_TYPE);
    assert_eq!(
        content_type.and_then(|value| value.to_str().ok()),
        Some("text/plain; charset=utf-8")
    );
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    assert_eq!(text(&body), "logs of c0ffee\nquery: \n");
}

#[tokio::test]
async fn tail_is_passed_to_the_kubelet() {
    let app = app();
    let kubelet = start_fake_kubelet().await;
    let id = running_pod(&app, &kubelet, "c0ffee").await;

    let (status, body) = send(&app, Method::GET, &format!("/pods/{id}/logs?tail=20"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(text(&body), "logs of c0ffee\nquery: tail=20\n");
}

#[tokio::test]
async fn bad_tail_is_a_bad_request() {
    let app = app();
    let kubelet = start_fake_kubelet().await;
    let id = running_pod(&app, &kubelet, "c0ffee").await;

    for tail in ["abc", "-1"] {
        let uri = format!("/pods/{id}/logs?tail={tail}");
        assert_error(
            send(&app, Method::GET, &uri, None).await,
            StatusCode::BAD_REQUEST,
        );
    }
}

#[tokio::test]
async fn unknown_pod_is_not_found() {
    let app = app();
    let response = send(&app, Method::GET, "/pods/web-000000/logs", None).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn pod_without_a_container_is_a_conflict() {
    let app = app();
    register(&app, "worker-1").await;
    let pod = create_pod(&app, Some("web"), 250, 128).await;
    let uri = format!("/pods/{}/logs", pod.id);

    // Not scheduled yet.
    assert_error(
        send(&app, Method::GET, &uri, None).await,
        StatusCode::CONFLICT,
    );

    // Scheduled, but the kubelet has not started the container yet.
    assert_eq!(bind(&app, &pod.id, "worker-1").await.0, StatusCode::OK);
    assert_error(
        send(&app, Method::GET, &uri, None).await,
        StatusCode::CONFLICT,
    );
}

#[tokio::test]
async fn unreachable_kubelet_is_a_bad_gateway() {
    let app = app();
    let id = running_pod(&app, &closed_port(), "c0ffee").await;

    let response = send(&app, Method::GET, &format!("/pods/{id}/logs"), None).await;
    let error: ErrorResponse = parse(&response.1);
    assert!(
        error.error.contains("cannot reach the kubelet"),
        "{error:?}"
    );
    assert_error(response, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn kubelet_error_is_a_bad_gateway_with_its_message() {
    let app = app();
    let kubelet = start_fake_kubelet().await;
    let id = running_pod(&app, &kubelet, "missing").await;

    let response = send(&app, Method::GET, &format!("/pods/{id}/logs"), None).await;
    let error: ErrorResponse = parse(&response.1);
    assert!(
        error.error.contains("404") && error.error.contains("no such container"),
        "{error:?}"
    );
    assert_error(response, StatusCode::BAD_GATEWAY);
}
