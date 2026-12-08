//! Integration tests for the `/pods` endpoints, including how binding,
//! failures and deletes change a node's `allocatable`.

mod support;

use std::collections::HashSet;

use apiserver::now_millis;
use axum::http::{Method, StatusCode};
use axum::Router;
use common::{ErrorResponse, NodeStatus, Pod, PodPhase, PodStatusUpdate, Resources};
use support::{
    add_node, allocatable, app, assert_error, bind, create_pod, create_request, find_pod, json,
    parse, report, send, set_node_status,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Creates a pod for deployment "web" and binds it to `node`.
async fn bound_pod(app: &Router, node: &str, cpu: u32, mem: u32) -> Pod {
    let pod = create_pod(app, Some("web"), cpu, mem).await;
    let (status, body) = bind(app, &pod.id, node).await;
    assert_eq!(status, StatusCode::OK);
    parse(&body)
}

async fn delete(app: &Router, id: &str) -> StatusCode {
    let (status, _) = send(app, Method::DELETE, &format!("/pods/{id}"), None).await;
    status
}

/// Ids of the pods `GET /pods{query}` returns, sorted.
async fn list_ids(app: &Router, query: &str) -> Vec<String> {
    let (status, body) = send(app, Method::GET, &format!("/pods{query}"), None).await;
    assert_eq!(status, StatusCode::OK, "GET /pods{query}");
    let pods: Vec<Pod> = parse(&body);
    let mut ids: Vec<String> = pods.into_iter().map(|pod| pod.id).collect();
    ids.sort();
    ids
}

fn sorted_ids(pods: &[&Pod]) -> Vec<String> {
    let mut ids: Vec<String> = pods.iter().map(|pod| pod.id.clone()).collect();
    ids.sort();
    ids
}

// ---------------------------------------------------------------------------
// POST /pods, GET /pods/{id}
// ---------------------------------------------------------------------------

#[tokio::test]
async fn create_pod_sets_server_fields() {
    let app = app();
    let before = now_millis();
    let request = create_request(Some("web"), 250, 128);

    let (status, body) = send(&app, Method::POST, "/pods", json(&request)).await;

    assert_eq!(status, StatusCode::CREATED);
    let pod: Pod = parse(&body);
    let suffix = pod.id.strip_prefix("web-").expect("id starts with 'web-'");
    assert_eq!(suffix.len(), 6);
    assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(pod.deployment.as_deref(), Some("web"));
    assert_eq!(pod.spec, request.spec);
    assert_eq!(pod.node, None);
    assert_eq!(pod.phase, PodPhase::Pending);
    assert_eq!(pod.container_id, None);
    assert_eq!(pod.message, None);
    assert!(pod.created_at >= before && pod.created_at <= now_millis());

    // Stored, including the ports and env.
    assert_eq!(find_pod(&app, &pod.id).await, Some(pod));
}

#[tokio::test]
async fn create_pod_without_deployment_uses_pod_prefix() {
    let app = app();
    let pod = create_pod(&app, None, 100, 64).await;
    assert!(pod.id.starts_with("pod-"), "id was {}", pod.id);
    assert_eq!(pod.deployment, None);
}

#[tokio::test]
async fn created_pod_ids_are_unique() {
    let app = app();
    let mut ids = HashSet::new();
    for _ in 0..50 {
        let pod = create_pod(&app, Some("web"), 10, 10).await;
        assert!(ids.insert(pod.id));
    }
}

#[tokio::test]
async fn create_pod_rejects_bad_requests() {
    let app = app();
    let mut no_image = create_request(Some("web"), 100, 64);
    no_image.spec.image = " ".into();

    for request in [
        create_request(Some(""), 100, 64),
        create_request(Some("a/b"), 100, 64),
        no_image,
    ] {
        let response = send(&app, Method::POST, "/pods", json(&request)).await;
        assert_error(response, StatusCode::BAD_REQUEST);
    }

    for body in ["not json", r#"{ "deployment": "web" }"#] {
        let response = send(&app, Method::POST, "/pods", Some(body.to_string())).await;
        assert_error(response, StatusCode::BAD_REQUEST);
    }
    assert!(list_ids(&app, "").await.is_empty());
}

#[tokio::test]
async fn get_unknown_pod_is_404() {
    let app = app();
    let response = send(&app, Method::GET, "/pods/web-000000", None).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------
// GET /pods filters
// ---------------------------------------------------------------------------

#[tokio::test]
async fn list_pods_filters_combine() {
    let app = app();
    add_node(&app, "worker-1", 4000, 4096).await;
    add_node(&app, "worker-2", 4000, 4096).await;

    let web_1 = bound_pod(&app, "worker-1", 100, 64).await;
    let web_2 = bound_pod(&app, "worker-2", 100, 64).await;
    let web_unscheduled = create_pod(&app, Some("web"), 100, 64).await;
    let api_1 = create_pod(&app, Some("api"), 100, 64).await;
    assert_eq!(bind(&app, &api_1.id, "worker-1").await.0, StatusCode::OK);
    let api_unscheduled = create_pod(&app, Some("api"), 100, 64).await;
    let lone = create_pod(&app, None, 100, 64).await;

    let all = [
        &web_1,
        &web_2,
        &web_unscheduled,
        &api_1,
        &api_unscheduled,
        &lone,
    ];
    let cases: [(&str, Vec<&Pod>); 13] = [
        ("", all.to_vec()),
        ("?node=worker-1", vec![&web_1, &api_1]),
        (
            "?unscheduled=true",
            vec![&web_unscheduled, &api_unscheduled, &lone],
        ),
        ("?unscheduled=false", vec![&web_1, &web_2, &api_1]),
        ("?deployment=web", vec![&web_1, &web_2, &web_unscheduled]),
        ("?deployment=web&node=worker-1", vec![&web_1]),
        ("?deployment=api&unscheduled=true", vec![&api_unscheduled]),
        ("?node=worker-1&unscheduled=true", vec![]),
        ("?node=worker-1&unscheduled=false", vec![&web_1, &api_1]),
        ("?deployment=web&unscheduled=false", vec![&web_1, &web_2]),
        (
            "?node=worker-1&unscheduled=false&deployment=api",
            vec![&api_1],
        ),
        ("?deployment=web&node=worker-2&unscheduled=true", vec![]),
        ("?deployment=nope", vec![]),
    ];
    for (query, expected) in cases {
        assert_eq!(
            list_ids(&app, query).await,
            sorted_ids(&expected),
            "GET /pods{query}"
        );
    }
}

#[tokio::test]
async fn list_pods_rejects_bad_query() {
    let app = app();
    let response = send(&app, Method::GET, "/pods?unscheduled=maybe", None).await;
    assert_error(response, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// PUT /pods/{id}/binding
// ---------------------------------------------------------------------------

#[tokio::test]
async fn binding_sets_node_and_reserves_resources() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let pod = create_pod(&app, Some("web"), 250, 128).await;

    let (status, body) = bind(&app, &pod.id, "worker-1").await;

    assert_eq!(status, StatusCode::OK);
    let bound: Pod = parse(&body);
    assert_eq!(bound.node.as_deref(), Some("worker-1"));
    assert_eq!(bound.phase, PodPhase::Pending);
    assert_eq!(find_pod(&app, &pod.id).await, Some(bound));
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1750, 1920)
    );

    bound_pod(&app, "worker-1", 500, 256).await;
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1250, 1664)
    );
}

#[tokio::test]
async fn binding_to_a_full_node_is_409() {
    let app = app();
    add_node(&app, "worker-1", 1000, 1024).await;
    bound_pod(&app, "worker-1", 600, 512).await;
    // Exactly fills the node.
    bound_pod(&app, "worker-1", 400, 512).await;
    assert_eq!(allocatable(&app, "worker-1").await, Resources::new(0, 0));

    let extra = create_pod(&app, Some("web"), 1, 1).await;
    let (status, body) = bind(&app, &extra.id, "worker-1").await;

    assert_eq!(status, StatusCode::CONFLICT);
    let error: ErrorResponse = parse(&body);
    assert!(error.error.contains("enough"), "message: {}", error.error);
    assert_eq!(find_pod(&app, &extra.id).await.unwrap().node, None);
    assert_eq!(allocatable(&app, "worker-1").await, Resources::new(0, 0));
}

#[tokio::test]
async fn binding_is_409_when_only_memory_is_short() {
    let app = app();
    add_node(&app, "worker-1", 2000, 512).await;
    let pod = create_pod(&app, Some("web"), 100, 1024).await;

    assert_error(bind(&app, &pod.id, "worker-1").await, StatusCode::CONFLICT);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(2000, 512)
    );
}

#[tokio::test]
async fn double_binding_is_409() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    add_node(&app, "worker-2", 2000, 2048).await;
    let pod = bound_pod(&app, "worker-1", 250, 128).await;

    for node in ["worker-2", "worker-1"] {
        let (status, body) = bind(&app, &pod.id, node).await;
        assert_eq!(status, StatusCode::CONFLICT);
        let error: ErrorResponse = parse(&body);
        assert!(error.error.contains("already bound"), "{}", error.error);
    }

    // Reserved once, on the first node only.
    assert_eq!(
        find_pod(&app, &pod.id).await.unwrap().node.as_deref(),
        Some("worker-1")
    );
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1750, 1920)
    );
    assert_eq!(
        allocatable(&app, "worker-2").await,
        Resources::new(2000, 2048)
    );
}

#[tokio::test]
async fn binding_to_missing_or_not_ready_node_is_409() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    set_node_status(&app, "worker-1", NodeStatus::NotReady).await;
    let pod = create_pod(&app, Some("web"), 250, 128).await;

    assert_error(bind(&app, &pod.id, "worker-1").await, StatusCode::CONFLICT);
    assert_error(bind(&app, &pod.id, "ghost").await, StatusCode::CONFLICT);
    assert_eq!(find_pod(&app, &pod.id).await.unwrap().node, None);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(2000, 2048)
    );
}

#[tokio::test]
async fn binding_a_failed_pod_is_409() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let pod = create_pod(&app, Some("web"), 250, 128).await;
    assert_eq!(
        report(&app, &pod.id, PodPhase::Failed, None).await.0,
        StatusCode::OK
    );

    assert_error(bind(&app, &pod.id, "worker-1").await, StatusCode::CONFLICT);
}

#[tokio::test]
async fn binding_unknown_pod_is_404_and_bad_body_is_400() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    assert_error(
        bind(&app, "web-000000", "worker-1").await,
        StatusCode::NOT_FOUND,
    );

    let pod = create_pod(&app, Some("web"), 250, 128).await;
    let uri = format!("/pods/{}/binding", pod.id);
    let response = send(&app, Method::PUT, &uri, Some("{}".to_string())).await;
    assert_error(response, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// PUT /pods/{id}/status
// ---------------------------------------------------------------------------

#[tokio::test]
async fn status_report_updates_fields() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let pod = bound_pod(&app, "worker-1", 250, 128).await;

    let update = PodStatusUpdate {
        phase: PodPhase::Running,
        container_id: Some("a1b2c3".into()),
        message: Some("started".into()),
    };
    let uri = format!("/pods/{}/status", pod.id);
    let (status, body) = send(&app, Method::PUT, &uri, json(&update)).await;

    assert_eq!(status, StatusCode::OK);
    let updated: Pod = parse(&body);
    assert_eq!(updated.phase, PodPhase::Running);
    assert_eq!(updated.container_id.as_deref(), Some("a1b2c3"));
    assert_eq!(updated.message.as_deref(), Some("started"));
    assert_eq!(find_pod(&app, &pod.id).await, Some(updated));
    // Running uses the same resources as Pending.
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1750, 1920)
    );
}

#[tokio::test]
async fn failed_pod_gives_resources_back_once() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    bound_pod(&app, "worker-1", 100, 100).await; // stays Pending
    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;

    let (status, body) = report(&app, &pod.id, PodPhase::Failed, Some("a1b2c3")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(parse::<Pod>(&body).phase, PodPhase::Failed);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1900, 1948)
    );

    // Reporting Failed again does not give the resources back twice.
    assert_eq!(
        report(&app, &pod.id, PodPhase::Failed, None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1900, 1948)
    );

    // A failed pod is not restarted; the controller replaces it.
    let response = report(&app, &pod.id, PodPhase::Running, Some("d4e5f6")).await;
    assert_error(response, StatusCode::CONFLICT);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1900, 1948)
    );
}

#[tokio::test]
async fn only_delete_can_make_a_pod_terminating() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;

    for container_id in [Some("a1b2c3"), None] {
        let response = report(&app, &pod.id, PodPhase::Terminating, container_id).await;
        assert_error(response, StatusCode::CONFLICT);
    }
    assert_eq!(
        find_pod(&app, &pod.id).await.unwrap().phase,
        PodPhase::Running
    );
}

#[tokio::test]
async fn status_report_for_unknown_pod_is_404() {
    let app = app();
    let response = report(&app, "web-000000", PodPhase::Running, Some("a1b2c3")).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------
// DELETE /pods/{id}
// ---------------------------------------------------------------------------

#[tokio::test]
async fn deleting_unscheduled_pod_removes_it_immediately() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    bound_pod(&app, "worker-1", 100, 100).await; // holds resources
    let before = Resources::new(1900, 1948);
    let pod = create_pod(&app, Some("web"), 250, 128).await;
    assert_eq!(allocatable(&app, "worker-1").await, before);

    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(find_pod(&app, &pod.id).await, None);
    assert_eq!(
        list_ids(&app, "?unscheduled=true").await,
        Vec::<String>::new()
    );
    // It never reserved anything, so nothing comes back.
    assert_eq!(allocatable(&app, "worker-1").await, before);
}

#[tokio::test]
async fn deleting_pod_on_ready_node_waits_for_kubelet() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;
    let reserved = Resources::new(1750, 1920);

    // DELETE only marks the pod; the container is still running.
    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(
        find_pod(&app, &pod.id).await.unwrap().phase,
        PodPhase::Terminating
    );
    assert_eq!(allocatable(&app, "worker-1").await, reserved);

    // Deleting again is fine and changes nothing.
    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(
        find_pod(&app, &pod.id).await.unwrap().phase,
        PodPhase::Terminating
    );

    // A late "Running" report can't undo the delete.
    let response = report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;
    assert_error(response, StatusCode::CONFLICT);

    // "Still stopping": the pod stays and keeps its resources.
    let (status, _) = report(&app, &pod.id, PodPhase::Terminating, Some("a1b2c3")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(find_pod(&app, &pod.id).await.is_some());
    assert_eq!(allocatable(&app, "worker-1").await, reserved);

    // "Stopped" (Terminating + no container): removed, resources back.
    let (status, body) = report(&app, &pod.id, PodPhase::Terminating, None).await;
    assert_eq!(status, StatusCode::OK);
    let last: Pod = parse(&body);
    assert_eq!(last.phase, PodPhase::Terminating);
    assert_eq!(last.container_id, None);
    assert_eq!(find_pod(&app, &pod.id).await, None);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(2000, 2048)
    );
}

#[tokio::test]
async fn deleting_pod_on_not_ready_node_removes_it_immediately() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    // A second pod keeps holding resources, so a double return would show
    // up as too much allocatable instead of being hidden at capacity.
    let other = bound_pod(&app, "worker-1", 100, 100).await;
    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;
    set_node_status(&app, "worker-1", NodeStatus::NotReady).await;
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1650, 1820)
    );

    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(find_pod(&app, &pod.id).await, None);
    let after = Resources::new(1900, 1948);
    assert_eq!(allocatable(&app, "worker-1").await, after);

    // Returned once: a second delete is 404 and changes nothing, and the
    // node coming back Ready doesn't change it either.
    assert_error(
        send(&app, Method::DELETE, &format!("/pods/{}", pod.id), None).await,
        StatusCode::NOT_FOUND,
    );
    set_node_status(&app, "worker-1", NodeStatus::Ready).await;
    assert_eq!(allocatable(&app, "worker-1").await, after);
    assert!(find_pod(&app, &other.id).await.is_some());
}

#[tokio::test]
async fn deleting_terminating_pod_after_its_node_goes_not_ready_removes_it() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;
    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1750, 1920)
    );

    // The kubelet can no longer confirm, so the controller deletes it again.
    set_node_status(&app, "worker-1", NodeStatus::NotReady).await;
    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(find_pod(&app, &pod.id).await, None);
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(2000, 2048)
    );
}

#[tokio::test]
async fn deleting_failed_pod_removes_it_without_double_counting() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    bound_pod(&app, "worker-1", 100, 100).await; // still holds resources
    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    report(&app, &pod.id, PodPhase::Failed, None).await;
    let after_failure = Resources::new(1900, 1948);
    assert_eq!(allocatable(&app, "worker-1").await, after_failure);

    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(find_pod(&app, &pod.id).await, None);
    assert_eq!(allocatable(&app, "worker-1").await, after_failure);
}

#[tokio::test]
async fn bind_fail_delete_cycle_ends_exactly_at_capacity() {
    let app = app();
    let capacity = Resources::new(2000, 2048);
    add_node(&app, "worker-1", capacity.cpu_millis, capacity.memory_mb).await;

    let pod = bound_pod(&app, "worker-1", 250, 128).await;
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(1750, 1920)
    );
    report(&app, &pod.id, PodPhase::Running, Some("a1b2c3")).await;

    report(&app, &pod.id, PodPhase::Failed, Some("a1b2c3")).await;
    assert_eq!(allocatable(&app, "worker-1").await, capacity);

    assert_eq!(delete(&app, &pod.id).await, StatusCode::NO_CONTENT);
    assert_eq!(find_pod(&app, &pod.id).await, None);
    // Back at capacity, not above it.
    assert_eq!(allocatable(&app, "worker-1").await, capacity);
    let node = support::get_node(&app, "worker-1").await;
    assert_eq!(node.allocatable, node.capacity);
}

#[tokio::test]
async fn deleting_unknown_pod_is_404() {
    let app = app();
    let response = send(&app, Method::DELETE, "/pods/web-000000", None).await;
    assert_error(response, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------
// Node re-registration agrees with the pod operations
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reregistration_keeps_allocatable_consistent() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2048).await;
    let running = bound_pod(&app, "worker-1", 300, 300).await;
    report(&app, &running.id, PodPhase::Running, Some("aaa")).await;
    let failed = bound_pod(&app, "worker-1", 400, 400).await;
    report(&app, &failed.id, PodPhase::Failed, None).await;
    let terminating = bound_pod(&app, "worker-1", 100, 100).await;
    delete(&app, &terminating.id).await;

    // Running + Terminating hold resources; Failed does not.
    let expected = Resources::new(1600, 1648);
    assert_eq!(allocatable(&app, "worker-1").await, expected);
    // Re-registering (kubelet restart) computes the same value from scratch.
    assert_eq!(
        add_node(&app, "worker-1", 2000, 2048).await.allocatable,
        expected
    );
}

#[tokio::test]
async fn freeing_resources_after_capacity_shrinks_stays_exact() {
    let app = app();
    add_node(&app, "worker-1", 2000, 2000).await;
    bound_pod(&app, "worker-1", 600, 600).await;
    let second = bound_pod(&app, "worker-1", 600, 600).await;

    // The machine comes back smaller than what is already bound to it.
    let node = add_node(&app, "worker-1", 1000, 1000).await;
    assert_eq!(node.allocatable, Resources::new(0, 0));

    // 1000 capacity - 600 still in use, not 0 + 600.
    report(&app, &second.id, PodPhase::Failed, None).await;
    assert_eq!(
        allocatable(&app, "worker-1").await,
        Resources::new(400, 400)
    );
}
