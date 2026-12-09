//! The sync loop with the in-memory `FakeRuntime` against Member 1's real
//! API server (in-process, in-memory SQLite). No Docker needed (runs in CI).
//!
//! The tests play the controller / scheduler / user with plain HTTP
//! (create + bind pods, delete them) and call `SyncLoop::tick` directly,
//! then `wait_idle` for the background work, so every step is deterministic.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use apiserver::store::Store;
use common::{
    BindingRequest, CreatePodRequest, Pod, PodPhase, PodSpec, RegisterNodeRequest, Resources,
};
use kubelet::api_client::ApiClient;
use kubelet::runtime::{ContainerState, FakeRuntime};
use kubelet::sync::SyncLoop;
use tokio::sync::watch;
use tokio::time::timeout;

const NODE: &str = "worker-1";

struct Cluster {
    server: String,
    client: ApiClient,
    runtime: Arc<FakeRuntime>,
    sync: SyncLoop,
}

impl Cluster {
    /// API server + registered node + a sync loop with a fake runtime.
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let store = Store::open_in_memory().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, apiserver::router(store))
                .await
                .unwrap();
        });

        let client = ApiClient::new(&server).unwrap();
        client
            .register(&RegisterNodeRequest {
                name: NODE.to_string(),
                address: "127.0.0.1:10250".to_string(),
                capacity: Resources::new(2000, 2048),
            })
            .await
            .unwrap();

        let runtime = Arc::new(FakeRuntime::new());
        let sync = SyncLoop::new(client.clone(), runtime.clone(), NODE);
        Self {
            server,
            client,
            runtime,
            sync,
        }
    }

    /// One sync pass, including its background work.
    async fn sync(&mut self) {
        self.sync.tick().await;
        self.sync.wait_idle().await;
    }

    /// Plays controller + scheduler: a pod of `image`, bound to this node.
    async fn bound_pod(&self, image: &str) -> Pod {
        let http = reqwest::Client::new();
        let pod: Pod = http
            .post(format!("{}/pods", self.server))
            .json(&CreatePodRequest {
                deployment: Some("web".to_string()),
                spec: PodSpec {
                    image: image.to_string(),
                    resources: Resources::new(250, 128),
                    ports: vec![80],
                    env: BTreeMap::new(),
                },
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        http.put(format!("{}/pods/{}/binding", self.server, pod.id))
            .json(&BindingRequest {
                node: NODE.to_string(),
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
    async fn delete(&self, id: &str) {
        reqwest::Client::new()
            .delete(format!("{}/pods/{id}", self.server))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }

    async fn pod(&self, id: &str) -> Option<Pod> {
        self.client.get_pod(id).await.unwrap()
    }
}

#[tokio::test]
async fn bound_pod_is_started_and_reported_running_with_its_ports() {
    let mut cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;

    cluster.sync().await;

    let containers = cluster.runtime.containers();
    assert_eq!(containers.len(), 1);
    let (container_id, container) = &containers[0];
    assert_eq!(container.pod_id, pod.id);
    // The runtime got the whole spec (limits come from here).
    let spec = &container.pod.as_ref().unwrap().spec;
    assert_eq!(spec.resources, Resources::new(250, 128));

    let reported = cluster.pod(&pod.id).await.unwrap();
    assert_eq!(reported.phase, PodPhase::Running);
    assert_eq!(
        reported.container_id.as_deref(),
        Some(container_id.as_str())
    );
    let message = reported.message.unwrap();
    assert!(message.starts_with("ports: 80->"), "{message}");

    // Nothing changes on the next sync: no second container.
    cluster.sync().await;
    assert_eq!(cluster.runtime.containers().len(), 1);
    assert_eq!(cluster.runtime.pull_count("nginx:1.27"), 1);
}

#[tokio::test]
async fn crash_is_reported_failed_once_and_the_container_is_kept() {
    let mut cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;
    cluster.sync().await;
    let (container_id, _) = cluster.runtime.containers().remove(0);

    cluster.runtime.crash(&container_id, 3);
    cluster.sync().await;

    let reported = cluster.pod(&pod.id).await.unwrap();
    assert_eq!(reported.phase, PodPhase::Failed);
    assert_eq!(
        reported.message.as_deref(),
        Some("container exited with code 3")
    );
    // Never restarted, and kept for `mkctl logs`.
    let containers = cluster.runtime.containers();
    assert_eq!(containers.len(), 1);
    assert!(matches!(
        containers[0].1.state,
        ContainerState::Exited { exit_code: 3, .. }
    ));

    // Later syncs leave the Failed pod alone (the controller replaces it).
    cluster.sync().await;
    assert_eq!(cluster.pod(&pod.id).await.unwrap(), reported);
    assert_eq!(cluster.runtime.containers().len(), 1);
}

#[tokio::test]
async fn oom_kill_is_reported_with_its_reason() {
    let mut cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;
    cluster.sync().await;
    let (container_id, _) = cluster.runtime.containers().remove(0);

    cluster.runtime.oom_kill(&container_id);
    cluster.sync().await;

    let message = cluster.pod(&pod.id).await.unwrap().message.unwrap();
    assert!(message.starts_with("OOMKilled"), "{message}");
}

#[tokio::test]
async fn deleted_pod_is_stopped_and_disappears() {
    let mut cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;
    let other = cluster.bound_pod("nginx:1.27").await;
    cluster.sync().await;
    assert_eq!(cluster.runtime.containers().len(), 2);

    cluster.delete(&pod.id).await;
    assert_eq!(
        cluster.pod(&pod.id).await.unwrap().phase,
        PodPhase::Terminating
    );
    cluster.sync().await;

    // Its container is gone, the stopped signal deleted the pod; the other
    // pod is untouched.
    assert_eq!(cluster.pod(&pod.id).await, None);
    let containers = cluster.runtime.containers();
    assert_eq!(containers.len(), 1);
    assert_eq!(containers[0].1.pod_id, other.id);
}

#[tokio::test]
async fn bad_image_is_reported_and_other_pods_still_start() {
    let mut cluster = Cluster::start().await;
    cluster.runtime.fail_pulls_for("nginx:does-not-exist");
    let bad = cluster.bound_pod("nginx:does-not-exist").await;
    let good = cluster.bound_pod("nginx:1.27").await;

    cluster.sync().await;

    let bad = cluster.pod(&bad.id).await.unwrap();
    assert_eq!(bad.phase, PodPhase::Failed);
    let message = bad.message.unwrap();
    assert!(message.starts_with("ImagePullError:"), "{message}");
    assert_eq!(
        cluster.pod(&good.id).await.unwrap().phase,
        PodPhase::Running
    );
    assert_eq!(cluster.runtime.containers().len(), 1);
}

#[tokio::test]
async fn kubelet_restart_adopts_the_running_container() {
    let mut cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;
    // A container for this pod already runs (created before a restart, but
    // never reported).
    let existing = cluster
        .runtime
        .add_container(&pod.id, ContainerState::Running);

    cluster.sync().await;

    let reported = cluster.pod(&pod.id).await.unwrap();
    assert_eq!(reported.phase, PodPhase::Running);
    assert_eq!(reported.container_id.as_deref(), Some(existing.as_str()));
    assert_eq!(cluster.runtime.containers().len(), 1, "no second container");
}

#[tokio::test]
async fn container_of_an_unknown_pod_is_removed() {
    // E.g. its pod was moved to another node while this one was NotReady.
    let mut cluster = Cluster::start().await;
    cluster
        .runtime
        .add_container("web-gone00", ContainerState::Running);

    cluster.sync().await;

    assert!(cluster.runtime.containers().is_empty());
}

#[tokio::test]
async fn vanished_container_is_reported_failed() {
    let mut cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;
    cluster.sync().await;
    let (container_id, _) = cluster.runtime.containers().remove(0);

    cluster.runtime.remove_externally(&container_id); // `docker rm -f`
    cluster.sync().await;

    let reported = cluster.pod(&pod.id).await.unwrap();
    assert_eq!(reported.phase, PodPhase::Failed);
    assert!(reported.message.unwrap().contains("disappeared"));
}

#[tokio::test]
async fn api_server_down_never_stops_containers() {
    // If listing pods fails, the loop must not treat it as "no pods".
    let dead = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let client = ApiClient::with_timeouts(
        &format!("http://{dead}"),
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .unwrap();
    let runtime = Arc::new(FakeRuntime::new());
    let id = runtime.add_container("web-abc123", ContainerState::Running);
    let mut sync = SyncLoop::new(client, runtime.clone(), NODE);

    sync.tick().await;
    sync.wait_idle().await;

    assert!(runtime.container(&id).is_some(), "container must survive");
}

#[tokio::test]
async fn run_loop_syncs_on_its_own_and_stops_on_shutdown() {
    let cluster = Cluster::start().await;
    let pod = cluster.bound_pod("nginx:1.27").await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let handle = tokio::spawn(cluster.sync.run(Duration::from_millis(50), shutdown_rx));
    let client = cluster.client.clone();
    timeout(Duration::from_secs(2), async {
        loop {
            let phase = client.get_pod(&pod.id).await.unwrap().unwrap().phase;
            if phase == PodPhase::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pod became Running");

    shutdown_tx.send(true).unwrap();
    timeout(Duration::from_secs(2), handle)
        .await
        .expect("loop stopped")
        .unwrap();
    // Containers are left running on shutdown.
    assert_eq!(cluster.runtime.containers().len(), 1);
}
