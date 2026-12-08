//! Integration tests for `POST /apply` and the `/deployments` endpoints.
//!
//! The API server only stores deployments; the controller manager creates
//! their pods. So these tests create pods by hand (`POST /pods`) where a
//! deployment needs some.

mod support;

use std::collections::BTreeMap;

use apiserver::deployments::MAX_REPLICAS;
use axum::http::{Method, StatusCode};
use axum::Router;
use common::{
    Deployment, Manifest, ManifestKind, NodeStatus, Pod, PodPhase, PodSpec, Resources, ScaleRequest,
};
use support::{
    add_node, allocatable, app, assert_error, bind, create_pod, find_pod, json, parse, report,
    send, set_node_status,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// A manifest like `examples/nginx.yaml`.
fn manifest(name: &str, replicas: u32) -> Manifest {
    Manifest {
        kind: ManifestKind::Deployment,
        name: name.into(),
        replicas,
        image: "nginx:1.27".into(),
        resources: Resources::new(250, 128),
        ports: vec![80],
        env: BTreeMap::from([("GREETING".to_string(), "hello".to_string())]),
    }
}

async fn apply(app: &Router, manifest: &Manifest) -> (StatusCode, Vec<u8>) {
    send(app, Method::POST, "/apply", json(manifest)).await
}

/// Applies a manifest that must be accepted.
async fn apply_ok(app: &Router, manifest: &Manifest) -> Deployment {
    let (status, body) = apply(app, manifest).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

/// `Some(deployment)` if it exists, `None` if the server answers 404.
async fn find_deployment(app: &Router, name: &str) -> Option<Deployment> {
    let (status, body) = send(app, Method::GET, &format!("/deployments/{name}"), None).await;
    match status {
        StatusCode::OK => Some(parse(&body)),
        StatusCode::NOT_FOUND => None,
        other => panic!("unexpected status {other}"),
    }
}

async fn list_deployments(app: &Router) -> Vec<Deployment> {
    let (status, body) = send(app, Method::GET, "/deployments", None).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

async fn scale(app: &Router, name: &str, replicas: u32) -> (StatusCode, Vec<u8>) {
    let uri = format!("/deployments/{name}/scale");
    send(app, Method::PUT, &uri, json(&ScaleRequest { replicas })).await
}

async fn delete_deployment(app: &Router, name: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/deployments/{name}");
    send(app, Method::DELETE, &uri, None).await
}

async fn list_pods(app: &Router) -> Vec<Pod> {
    let (status, body) = send(app, Method::GET, "/pods", None).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

/// Creates a pod for `deployment`, binds it to `node` and reports it Running.
async fn running_pod(app: &Router, deployment: &str, node: &str, cpu: u32, mem: u32) -> Pod {
    let pod = create_pod(app, Some(deployment), cpu, mem).await;
    assert_eq!(bind(app, &pod.id, node).await.0, StatusCode::OK);
    let (status, body) = report(app, &pod.id, PodPhase::Running, Some("c0ffee")).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

// ---------------------------------------------------------------------------
// POST /apply
// ---------------------------------------------------------------------------

#[tokio::test]
async fn apply_creates_deployment_from_manifest() {
    let app = app();

    let (status, body) = apply(&app, &manifest("web", 3)).await;

    assert_eq!(status, StatusCode::OK);
    let deployment: Deployment = parse(&body);
    let expected = Deployment {
        name: "web".into(),
        replicas: 3,
        template: PodSpec {
            image: "nginx:1.27".into(),
            resources: Resources::new(250, 128),
            ports: vec![80],
            env: BTreeMap::from([("GREETING".to_string(), "hello".to_string())]),
        },
    };
    assert_eq!(deployment, expected);
    // Stored, including ports and env.
    assert_eq!(find_deployment(&app, "web").await, Some(expected));
    // The API server does not create pods; the controller manager does.
    assert!(list_pods(&app).await.is_empty());
}

#[tokio::test]
async fn apply_without_replicas_defaults_to_one() {
    let app = app();
    let body = r#"{ "kind": "Deployment", "name": "web", "image": "nginx:1.27",
                    "resources": { "cpu_millis": 250, "memory_mb": 128 } }"#;

    let (status, body) = send(&app, Method::POST, "/apply", Some(body.to_string())).await;

    assert_eq!(status, StatusCode::OK);
    let deployment: Deployment = parse(&body);
    assert_eq!(deployment.replicas, 1);
    assert!(deployment.template.ports.is_empty());
    assert!(deployment.template.env.is_empty());
}

#[tokio::test]
async fn apply_existing_name_updates_replicas_and_template() {
    let app = app();
    apply_ok(&app, &manifest("web", 3)).await;
    let old_pod = create_pod(&app, Some("web"), 250, 128).await;

    let mut changed = manifest("web", 5);
    changed.image = "nginx:1.28".into();
    changed.resources = Resources::new(500, 256);
    changed.ports = vec![8080, 8443];
    changed.env = BTreeMap::from([("MODE".to_string(), "prod".to_string())]);
    let updated = apply_ok(&app, &changed).await;

    assert_eq!(updated, changed.clone().into_deployment());
    // Still one deployment, now with the new values.
    assert_eq!(list_deployments(&app).await, vec![updated]);
    // Pods that already exist are left alone.
    assert_eq!(find_pod(&app, &old_pod.id).await, Some(old_pod));
}

#[tokio::test]
async fn apply_accepts_zero_and_max_replicas() {
    let app = app();
    assert_eq!(apply_ok(&app, &manifest("idle", 0)).await.replicas, 0);
    assert_eq!(
        apply_ok(&app, &manifest("big", MAX_REPLICAS))
            .await
            .replicas,
        MAX_REPLICAS
    );
}

#[tokio::test]
async fn apply_rejects_invalid_manifests() {
    let app = app();
    let mut empty_image = manifest("web", 1);
    empty_image.image = String::new();
    let mut blank_image = manifest("web", 1);
    blank_image.image = "   ".into();

    for bad in [
        manifest("web", MAX_REPLICAS + 1),
        empty_image,
        blank_image,
        manifest("", 1),
        manifest("a/b", 1),
    ] {
        assert_error(apply(&app, &bad).await, StatusCode::BAD_REQUEST);
    }

    for body in [
        "not json",
        // Missing image.
        r#"{ "kind": "Deployment", "name": "web",
             "resources": { "cpu_millis": 250, "memory_mb": 128 } }"#,
        // Unknown kind.
        r#"{ "kind": "Pod", "name": "web", "image": "nginx:1.27",
             "resources": { "cpu_millis": 250, "memory_mb": 128 } }"#,
        // Negative replicas.
        r#"{ "kind": "Deployment", "name": "web", "replicas": -1, "image": "nginx:1.27",
             "resources": { "cpu_millis": 250, "memory_mb": 128 } }"#,
    ] {
        let response = send(&app, Method::POST, "/apply", Some(body.to_string())).await;
        assert_error(response, StatusCode::BAD_REQUEST);
    }

    assert!(list_deployments(&app).await.is_empty());
}

#[tokio::test]
async fn rejected_apply_leaves_existing_deployment_unchanged() {
    let app = app();
    let original = apply_ok(&app, &manifest("web", 3)).await;

    let mut bad = manifest("web", MAX_REPLICAS + 1);
    bad.image = "nginx:1.28".into();
    assert_error(apply(&app, &bad).await, StatusCode::BAD_REQUEST);

    assert_eq!(find_deployment(&app, "web").await, Some(original));
}

// ---------------------------------------------------------------------------
// GET /deployments, GET /deployments/{name}
// ---------------------------------------------------------------------------

#[tokio::test]
async fn list_deployments_is_empty_at_first() {
    let app = app();
    assert!(list_deployments(&app).await.is_empty());
}

#[tokio::test]
async fn list_deployments_returns_all_sorted_by_name() {
    let app = app();
    for name in ["web", "api", "cache"] {
        apply_ok(&app, &manifest(name, 1)).await;
    }

    let names: Vec<String> = list_deployments(&app)
        .await
        .into_iter()
        .map(|deployment| deployment.name)
        .collect();
    assert_eq!(names, ["api", "cache", "web"]);
}

#[tokio::test]
async fn get_deployment_returns_the_deployment() {
    let app = app();
    let applied = apply_ok(&app, &manifest("web", 2)).await;
    apply_ok(&app, &manifest("api", 1)).await;

    assert_eq!(find_deployment(&app, "web").await, Some(applied));
}

#[tokio::test]
async fn get_unknown_deployment_is_404() {
    let app = app();
    let response = send(&app, Method::GET, "/deployments/nope", None).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------
// PUT /deployments/{name}/scale
// ---------------------------------------------------------------------------

#[tokio::test]
async fn scale_changes_only_replicas() {
    let app = app();
    let original = apply_ok(&app, &manifest("web", 3)).await;

    let (status, body) = scale(&app, "web", 5).await;

    assert_eq!(status, StatusCode::OK);
    let scaled: Deployment = parse(&body);
    assert_eq!(scaled.replicas, 5);
    assert_eq!(scaled.name, original.name);
    assert_eq!(scaled.template, original.template);
    assert_eq!(find_deployment(&app, "web").await, Some(scaled));
    // Scaling does not create pods either.
    assert!(list_pods(&app).await.is_empty());
}

#[tokio::test]
async fn scale_to_zero_and_to_max_is_allowed() {
    let app = app();
    apply_ok(&app, &manifest("web", 3)).await;

    for replicas in [0, MAX_REPLICAS] {
        let (status, body) = scale(&app, "web", replicas).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(parse::<Deployment>(&body).replicas, replicas);
    }
}

#[tokio::test]
async fn scale_rejects_too_many_replicas_and_bad_bodies() {
    let app = app();
    let original = apply_ok(&app, &manifest("web", 3)).await;

    assert_error(
        scale(&app, "web", MAX_REPLICAS + 1).await,
        StatusCode::BAD_REQUEST,
    );
    for body in ["not json", "{}", r#"{ "replicas": -1 }"#] {
        let uri = "/deployments/web/scale";
        let response = send(&app, Method::PUT, uri, Some(body.to_string())).await;
        assert_error(response, StatusCode::BAD_REQUEST);
    }

    assert_eq!(find_deployment(&app, "web").await, Some(original));
}

#[tokio::test]
async fn scale_unknown_deployment_is_404() {
    let app = app();
    assert_error(scale(&app, "nope", 2).await, StatusCode::NOT_FOUND);
    assert!(list_deployments(&app).await.is_empty());
}

// ---------------------------------------------------------------------------
// DELETE /deployments/{name}
// ---------------------------------------------------------------------------

#[tokio::test]
async fn delete_removes_deployment_and_deletes_its_pods_like_delete_pod() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    add_node(&app, "worker-2", 2000, 2048).await;
    apply_ok(&app, &manifest("web", 4)).await;
    let api = apply_ok(&app, &manifest("api", 1)).await;

    // One "web" pod in each situation DELETE /pods/{id} handles differently.
    let unscheduled = create_pod(&app, Some("web"), 250, 128).await;
    let running = running_pod(&app, "web", "worker-1", 250, 128).await;
    let failed = running_pod(&app, "web", "worker-1", 100, 100).await;
    report(&app, &failed.id, PodPhase::Failed, None).await;
    let on_lost_node = running_pod(&app, "web", "worker-2", 250, 128).await;
    set_node_status(&app, "worker-2", NodeStatus::NotReady).await;
    // Pods of other deployments, or of none, must not be touched.
    let api_pod = running_pod(&app, "api", "worker-1", 300, 300).await;
    let lone_pod = create_pod(&app, None, 100, 100).await;

    // worker-1 holds the running web pod and the api pod (Failed frees).
    let before = Resources::new(2000 - 250 - 300, 2048 - 128 - 300);
    assert_eq!(allocatable(&app, "worker-1").await, before);

    let (status, body) = delete_deployment(&app, "web").await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    assert_eq!(find_deployment(&app, "web").await, None);
    assert_eq!(list_deployments(&app).await, vec![api]);

    // Unscheduled, Failed, and on a NotReady node: removed right away.
    assert_eq!(find_pod(&app, &unscheduled.id).await, None);
    assert_eq!(find_pod(&app, &failed.id).await, None);
    assert_eq!(find_pod(&app, &on_lost_node.id).await, None);
    assert_eq!(
        allocatable(&app, "worker-2").await,
        Resources::new(2000, 2048)
    );

    // On a Ready node: Terminating, keeping its resources until the kubelet
    // has stopped the container.
    let terminating = find_pod(&app, &running.id).await.expect("still there");
    assert_eq!(terminating.phase, PodPhase::Terminating);
    assert_eq!(allocatable(&app, "worker-1").await, before);

    // Other pods are untouched.
    assert_eq!(find_pod(&app, &api_pod.id).await, Some(api_pod));
    assert_eq!(find_pod(&app, &lone_pod.id).await, Some(lone_pod));

    // The kubelet confirms the stop: the pod goes and its resources return.
    let (status, _) = report(&app, &running.id, PodPhase::Terminating, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(find_pod(&app, &running.id).await, None);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(2000 - 300, 2048 - 300)
    );
}

#[tokio::test]
async fn delete_keeps_already_terminating_pods_terminating() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    apply_ok(&app, &manifest("web", 1)).await;
    let pod = running_pod(&app, "web", "worker-1", 250, 128).await;
    let uri = format!("/pods/{}", pod.id);
    assert_eq!(
        send(&app, Method::DELETE, &uri, None).await.0,
        StatusCode::NO_CONTENT
    );

    let (status, _) = delete_deployment(&app, "web").await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    let still_there = find_pod(&app, &pod.id).await.expect("waits for kubelet");
    assert_eq!(still_there.phase, PodPhase::Terminating);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1750, 1920)
    );
}

#[tokio::test]
async fn delete_deployment_without_pods_then_again_is_404() {
    let app = app();
    apply_ok(&app, &manifest("web", 3)).await;

    let (status, _) = delete_deployment(&app, "web").await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(list_deployments(&app).await.is_empty());

    assert_error(delete_deployment(&app, "web").await, StatusCode::NOT_FOUND);

    // The name can be applied again afterwards.
    assert_eq!(apply_ok(&app, &manifest("web", 2)).await.replicas, 2);
}

#[tokio::test]
async fn delete_unknown_deployment_is_404_and_touches_no_pods() {
    let app = app();
    // A pod whose deployment record does not exist.
    let orphan = create_pod(&app, Some("ghost"), 100, 100).await;

    assert_error(
        delete_deployment(&app, "ghost").await,
        StatusCode::NOT_FOUND,
    );
    assert_eq!(find_pod(&app, &orphan.id).await, Some(orphan));
}

#[tokio::test]
async fn deployments_reject_unsupported_methods() {
    let app = app();
    apply_ok(&app, &manifest("web", 1)).await;

    for (method, uri) in [
        (Method::GET, "/apply"),
        (Method::POST, "/deployments"),
        (Method::POST, "/deployments/web"),
        (Method::GET, "/deployments/web/scale"),
    ] {
        let response = send(&app, method, uri, None).await;
        assert_error(response, StatusCode::METHOD_NOT_ALLOWED);
    }
}
