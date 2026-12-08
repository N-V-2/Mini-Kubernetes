//! `GET /watch`: open the stream, change things through the API, and check
//! which events arrive.

mod support;

use std::time::Duration;

use apiserver::watch::{EventType, ObjectKind, WatchEvent, WatchObject};
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use common::{Manifest, ManifestKind, Pod, PodPhase, Resources, ScaleRequest};
use http_body_util::BodyExt;
use support::*;
use tokio::time::timeout;
use tower::ServiceExt;

/// An open `GET /watch` stream.
struct Watch {
    body: Body,
    /// Text received but not yet turned into events.
    buffer: String,
}

async fn open_watch(app: &Router, query: &str) -> Watch {
    let request = Request::builder()
        .uri(format!("/watch{query}"))
        .body(Body::empty())
        .expect("valid request");
    let response = app.clone().oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response.headers().get(header::CONTENT_TYPE);
    assert_eq!(
        content_type.and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    Watch {
        body: response.into_body(),
        buffer: String::new(),
    }
}

impl Watch {
    /// The next event. Fails the test if none arrives within 2 seconds.
    async fn next(&mut self) -> WatchEvent {
        timeout(Duration::from_secs(2), self.read_event())
            .await
            .expect("an event within 2 seconds")
    }

    /// Fails the test if an event arrives within 200 ms.
    async fn assert_no_event(&mut self) {
        let result = timeout(Duration::from_millis(200), self.read_event()).await;
        assert!(result.is_err(), "unexpected event: {:?}", result.ok());
    }

    async fn read_event(&mut self) -> WatchEvent {
        loop {
            // An SSE message ends with an empty line. Its JSON is on the
            // `data: ` line; messages without one are keep-alive comments.
            if let Some(end) = self.buffer.find("\n\n") {
                let message: String = self.buffer.drain(..end + 2).collect();
                if let Some(data) = message.lines().find_map(|l| l.strip_prefix("data: ")) {
                    return parse(data.as_bytes());
                }
                continue;
            }
            let frame = self
                .body
                .frame()
                .await
                .expect("the stream is still open")
                .expect("a readable frame");
            if let Ok(bytes) = frame.into_data() {
                self.buffer.push_str(&String::from_utf8_lossy(&bytes));
            }
        }
    }
}

fn expect_pod(event: &WatchEvent, event_type: EventType) -> Pod {
    assert_eq!(event.event_type, event_type, "{event:?}");
    match &event.object {
        WatchObject::Pod(pod) => pod.clone(),
        other => panic!("expected a pod, got {other:?}"),
    }
}

fn expect_node_allocatable(event: &WatchEvent) -> Resources {
    assert_eq!(event.event_type, EventType::Modified, "{event:?}");
    match &event.object {
        WatchObject::Node(node) => node.allocatable,
        other => panic!("expected a node, got {other:?}"),
    }
}

fn manifest(replicas: u32) -> Manifest {
    Manifest {
        kind: ManifestKind::Deployment,
        name: "web".into(),
        replicas,
        image: "nginx:1.27".into(),
        resources: Resources::new(250, 128),
        ports: vec![80],
        env: Default::default(),
    }
}

#[tokio::test]
async fn creating_a_pod_sends_an_added_event() {
    let app = app();
    let mut watch = open_watch(&app, "").await;

    let pod = create_pod(&app, Some("web"), 250, 128).await;

    let event = watch.next().await;
    assert_eq!(expect_pod(&event, EventType::Added), pod);
}

#[tokio::test]
async fn pod_lifecycle_sends_pod_and_node_events_in_order() {
    let app = app();
    register(&app, "worker-1").await; // 2000m / 2048 MB
    let pod = create_pod(&app, Some("web"), 250, 128).await;
    let mut watch = open_watch(&app, "").await;

    // Binding: the pod gets a node, and the node's allocatable goes down.
    assert_eq!(bind(&app, &pod.id, "worker-1").await.0, StatusCode::OK);
    let bound = expect_pod(&watch.next().await, EventType::Modified);
    assert_eq!(bound.node.as_deref(), Some("worker-1"));
    assert_eq!(
        expect_node_allocatable(&watch.next().await),
        Resources::new(1750, 1920)
    );

    // Running: only the pod changes.
    report(&app, &pod.id, PodPhase::Running, Some("c1")).await;
    let running = expect_pod(&watch.next().await, EventType::Modified);
    assert_eq!(running.phase, PodPhase::Running);

    // Delete on a Ready node: Terminating, resources still held.
    let (status, _) = send(&app, Method::DELETE, &format!("/pods/{}", pod.id), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let terminating = expect_pod(&watch.next().await, EventType::Modified);
    assert_eq!(terminating.phase, PodPhase::Terminating);

    // The kubelet confirms the stop: the pod is gone and resources come back.
    report(&app, &pod.id, PodPhase::Terminating, None).await;
    let deleted = expect_pod(&watch.next().await, EventType::Deleted);
    assert_eq!(deleted.id, pod.id);
    assert_eq!(
        expect_node_allocatable(&watch.next().await),
        Resources::new(2000, 2048)
    );

    watch.assert_no_event().await;
}

#[tokio::test]
async fn deployment_changes_are_watched() {
    let app = app();
    let mut watch = open_watch(&app, "?kind=Deployment").await;

    send(&app, Method::POST, "/apply", json(&manifest(3))).await;
    let event = watch.next().await;
    assert_eq!(event.event_type, EventType::Added);
    assert_eq!(event.object.kind(), ObjectKind::Deployment);

    send(&app, Method::POST, "/apply", json(&manifest(2))).await;
    assert_eq!(watch.next().await.event_type, EventType::Modified);

    let scale = ScaleRequest { replicas: 5 };
    send(&app, Method::PUT, "/deployments/web/scale", json(&scale)).await;
    let event = watch.next().await;
    assert_eq!(event.event_type, EventType::Modified);
    assert!(matches!(event.object, WatchObject::Deployment(ref d) if d.replicas == 5));

    send(&app, Method::DELETE, "/deployments/web", None).await;
    assert_eq!(watch.next().await.event_type, EventType::Deleted);
}

#[tokio::test]
async fn kind_filter_skips_other_kinds() {
    let app = app();
    let mut watch = open_watch(&app, "?kind=Pod").await;

    // A node event, which this watch must not send...
    register(&app, "worker-1").await;
    // ...then a pod event, which must be the first thing to arrive.
    let pod = create_pod(&app, None, 100, 64).await;

    let event = watch.next().await;
    assert_eq!(expect_pod(&event, EventType::Added).id, pod.id);
}

#[tokio::test]
async fn failed_requests_send_no_events() {
    let app = app();
    let pod = create_pod(&app, Some("web"), 250, 128).await;
    let mut watch = open_watch(&app, "").await;

    // 409: the node does not exist, so nothing was committed.
    assert_error(
        bind(&app, &pod.id, "no-such-node").await,
        StatusCode::CONFLICT,
    );
    watch.assert_no_event().await;
}

#[tokio::test]
async fn unknown_kind_is_a_bad_request() {
    let app = app();
    let response = send(&app, Method::GET, "/watch?kind=Banana", None).await;
    assert_error(response, StatusCode::BAD_REQUEST);
}
