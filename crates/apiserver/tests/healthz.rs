//! Integration tests: build the real router on an in-memory database and
//! send it requests directly (no network socket, no separate process).

use apiserver::store::Store;
use apiserver::{router, AppState};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use common::ErrorResponse;
use http_body_util::BodyExt;
use tower::ServiceExt; // for `oneshot`

fn test_app() -> Router {
    let store = Store::open_in_memory().expect("in-memory database");
    router(AppState { store })
}

/// Sends a GET request and returns the status and raw body.
async fn get(app: Router, path: &str) -> (StatusCode, Vec<u8>) {
    let request = Request::get(path).body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, body.to_vec())
}

#[tokio::test]
async fn healthz_returns_ok() {
    let (status, body) = get(test_app(), "/healthz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ok");
}

#[tokio::test]
async fn unknown_route_returns_error_response_json() {
    let (status, body) = get(test_app(), "/no-such-thing").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let error: ErrorResponse = serde_json::from_slice(&body).expect("ErrorResponse JSON");
    assert!(error.error.contains("/no-such-thing"));
}
