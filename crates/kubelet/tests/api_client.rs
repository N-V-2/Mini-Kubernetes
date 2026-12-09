//! `ApiClient` against Member 1's real API server, started in-process on a
//! random port with an in-memory database. No Docker needed (runs in CI).
//!
//! The tests play the other components with plain HTTP where needed
//! (controller: POST /pods, scheduler: PUT binding, user: DELETE), like
//! `scripts/smoke-test.sh` does.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use apiserver::store::Store;
use common::{
    BindingRequest, CreatePodRequest, HeartbeatRequest, NodeStatus, Pod, PodPhase, PodSpec,
    PodStatusUpdate, RegisterNodeRequest, Resources,
};
use kubelet::api_client::{ApiClient, ApiError, HeartbeatOutcome, StatusOutcome};

/// Starts a fresh API server and returns its base URL.
async fn start_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("free port");
    let address = listener.local_addr().expect("local address");
    let store = Store::open_in_memory().expect("in-memory database");
    tokio::spawn(async move {
        axum::serve(listener, apiserver::router(store))
            .await
            .expect("server");
    });
    format!("http://{address}")
}

fn register_request(name: &str) -> RegisterNodeRequest {
    RegisterNodeRequest {
        name: name.to_string(),
        address: format!("127.0.0.1:{}", 10250),
        capacity: Resources::new(2000, 2048),
    }
}

fn heartbeat_request() -> HeartbeatRequest {
    HeartbeatRequest {
        used: Resources::new(100, 200),
    }
}

/// Plays the controller + scheduler: creates a pod and binds it to `node`.
async fn create_bound_pod(server: &str, node: &str) -> Pod {
    let http = reqwest::Client::new();
    let pod: Pod = http
        .post(format!("{server}/pods"))
        .json(&CreatePodRequest {
            deployment: Some("web".to_string()),
            spec: PodSpec {
                image: "nginx:1.27".to_string(),
                resources: Resources::new(250, 128),
                ports: vec![80],
                env: BTreeMap::from([("GREETING".to_string(), "hello".to_string())]),
            },
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    http.put(format!("{server}/pods/{}/binding", pod.id))
        .json(&BindingRequest {
            node: node.to_string(),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

/// Plays the user: `DELETE /pods/{id}`.
async fn delete_pod(server: &str, id: &str) {
    reqwest::Client::new()
        .delete(format!("{server}/pods/{id}"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
}

fn running(container_id: &str) -> PodStatusUpdate {
    PodStatusUpdate {
        phase: PodPhase::Running,
        container_id: Some(container_id.to_string()),
        message: None,
    }
}

fn stopped_signal() -> PodStatusUpdate {
    PodStatusUpdate {
        phase: PodPhase::Terminating,
        container_id: None,
        message: None,
    }
}

#[tokio::test]
async fn register_is_idempotent_and_heartbeat_works() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();

    let node = client
        .register(&register_request("worker-1"))
        .await
        .unwrap();
    assert_eq!(node.name, "worker-1");
    assert_eq!(node.status, NodeStatus::Ready);
    assert_eq!(node.capacity, Resources::new(2000, 2048));

    // Registering again (kubelet restart) keeps a single node.
    client
        .register(&register_request("worker-1"))
        .await
        .unwrap();
    let nodes: Vec<common::Node> = reqwest::get(format!("{server}/nodes"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(nodes.len(), 1);

    assert_eq!(
        client
            .heartbeat("worker-1", &heartbeat_request())
            .await
            .unwrap(),
        HeartbeatOutcome::Ok
    );
}

#[tokio::test]
async fn heartbeat_for_unknown_node_asks_to_register() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    assert_eq!(
        client
            .heartbeat("ghost", &heartbeat_request())
            .await
            .unwrap(),
        HeartbeatOutcome::NodeUnknown
    );
}

#[tokio::test]
async fn pods_on_node_returns_only_this_nodes_pods_with_full_spec() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    client
        .register(&register_request("worker-1"))
        .await
        .unwrap();
    client
        .register(&register_request("worker-2"))
        .await
        .unwrap();

    let mine = create_bound_pod(&server, "worker-1").await;
    create_bound_pod(&server, "worker-2").await;

    let pods = client.pods_on_node("worker-1").await.unwrap();
    assert_eq!(pods.len(), 1);
    let pod = &pods[0];
    assert_eq!(pod.id, mine.id);
    assert_eq!(pod.phase, PodPhase::Pending);
    assert_eq!(pod.node.as_deref(), Some("worker-1"));
    // Everything the runtime needs is there.
    assert_eq!(pod.spec.image, "nginx:1.27");
    assert_eq!(pod.spec.resources, Resources::new(250, 128));
    assert_eq!(pod.spec.ports, vec![80]);
    assert_eq!(pod.spec.env["GREETING"], "hello");

    assert!(client.pods_on_node("worker-3").await.unwrap().is_empty());
}

#[tokio::test]
async fn running_status_is_stored() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    client
        .register(&register_request("worker-1"))
        .await
        .unwrap();
    let pod = create_bound_pod(&server, "worker-1").await;

    let outcome = client
        .update_pod_status(&pod.id, &running("abc123"))
        .await
        .unwrap();
    let StatusOutcome::Updated(updated) = outcome else {
        panic!("expected Updated, got {outcome:?}");
    };
    assert_eq!(updated.phase, PodPhase::Running);

    let stored = client.get_pod(&pod.id).await.unwrap().unwrap();
    assert_eq!(stored.phase, PodPhase::Running);
    assert_eq!(stored.container_id.as_deref(), Some("abc123"));
}

#[tokio::test]
async fn delete_flow_terminating_then_stopped_signal() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    client
        .register(&register_request("worker-1"))
        .await
        .unwrap();
    let pod = create_bound_pod(&server, "worker-1").await;
    client
        .update_pod_status(&pod.id, &running("abc123"))
        .await
        .unwrap();

    // User deletes it: the kubelet sees Terminating in its pod list.
    delete_pod(&server, &pod.id).await;
    let pods = client.pods_on_node("worker-1").await.unwrap();
    assert_eq!(pods[0].phase, PodPhase::Terminating);

    // A late "Running" report must not undo the delete.
    let late = client
        .update_pod_status(&pod.id, &running("abc123"))
        .await
        .unwrap();
    assert!(matches!(late, StatusOutcome::Rejected(_)), "{late:?}");

    // Kubelet stopped the container: stopped signal -> pod deleted.
    let outcome = client
        .update_pod_status(&pod.id, &stopped_signal())
        .await
        .unwrap();
    assert!(matches!(outcome, StatusOutcome::Updated(_)), "{outcome:?}");
    assert_eq!(client.get_pod(&pod.id).await.unwrap(), None);
    assert!(client.pods_on_node("worker-1").await.unwrap().is_empty());

    // Sending it again (e.g. a retry) is harmless: the pod is just gone.
    assert_eq!(
        client
            .update_pod_status(&pod.id, &stopped_signal())
            .await
            .unwrap(),
        StatusOutcome::Gone
    );
}

#[tokio::test]
async fn failed_status_cannot_go_back_to_running() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    client
        .register(&register_request("worker-1"))
        .await
        .unwrap();
    let pod = create_bound_pod(&server, "worker-1").await;

    let failed = PodStatusUpdate {
        phase: PodPhase::Failed,
        container_id: Some("abc123".to_string()),
        message: Some("exit code 1".to_string()),
    };
    assert!(matches!(
        client.update_pod_status(&pod.id, &failed).await.unwrap(),
        StatusOutcome::Updated(_)
    ));
    let again = client
        .update_pod_status(&pod.id, &running("abc123"))
        .await
        .unwrap();
    assert!(matches!(again, StatusOutcome::Rejected(_)), "{again:?}");
}

#[tokio::test]
async fn get_pod_of_unknown_id_is_none() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    assert_eq!(client.get_pod("nope-123456").await.unwrap(), None);
}

#[tokio::test]
async fn server_down_is_unreachable() {
    // Bind and drop: nothing listens on this port anymore.
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let client = ApiClient::new(&format!("http://{address}")).unwrap();
    let result = client.pods_on_node("worker-1").await;
    assert!(
        matches!(result, Err(ApiError::Unreachable(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn hung_server_times_out() {
    // Accepts TCP connections (OS backlog) but never answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = silent.local_addr().unwrap();
    let client = ApiClient::with_timeouts(
        &format!("http://{address}"),
        Duration::from_millis(300),
        Duration::from_millis(300),
    )
    .unwrap();

    let started = Instant::now();
    let result = client.heartbeat("worker-1", &heartbeat_request()).await;
    assert!(
        matches!(result, Err(ApiError::Unreachable(_))),
        "{result:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(silent);
}
