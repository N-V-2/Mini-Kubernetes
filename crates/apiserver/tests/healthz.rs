//! Integration test for `GET /healthz`.

mod support;

use axum::http::{Method, StatusCode};
use support::{app, send};

#[tokio::test]
async fn healthz_returns_ok() {
    let (status, body) = send(&app(), Method::GET, "/healthz", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ok");
}
