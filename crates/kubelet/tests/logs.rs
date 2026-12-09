//! `mkctl logs <pod>` end to end, without Docker: Member 1's real API server
//! proxies `GET /pods/{id}/logs` to this kubelet's HTTP server, which reads
//! the logs from the in-memory `FakeRuntime`.

use std::collections::BTreeMap;
use std::sync::Arc;

use apiserver::store::Store;
use common::{
    BindingRequest, CreatePodRequest, ErrorResponse, Pod, PodSpec, RegisterNodeRequest, Resources,
};
use kubelet::api_client::ApiClient;
use kubelet::runtime::FakeRuntime;
use kubelet::server;
use kubelet::sync::SyncLoop;
use tokio::net::TcpListener;

const NODE: &str = "worker-1";

/// API server + a kubelet HTTP server (both on random ports) + a pod that
/// the sync loop has started. Returns (api server URL, runtime, pod).
async fn cluster_with_running_pod() -> (String, Arc<FakeRuntime>, Pod) {
    let runtime = Arc::new(FakeRuntime::new());

    let kubelet_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kubelet_addr = kubelet_listener.local_addr().unwrap().to_string();
    let router = server::router(runtime.clone());
    tokio::spawn(async move { axum::serve(kubelet_listener, router).await.unwrap() });

    let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = format!("http://{}", api_listener.local_addr().unwrap());
    let store = Store::open_in_memory().unwrap();
    tokio::spawn(async move {
        axum::serve(api_listener, apiserver::router(store))
            .await
            .unwrap()
    });

    let client = ApiClient::new(&api).unwrap();
    client
        .register(&RegisterNodeRequest {
            name: NODE.to_string(),
            address: kubelet_addr, // where the proxy finds the logs
            capacity: Resources::new(2000, 2048),
        })
        .await
        .unwrap();

    let http = reqwest::Client::new();
    let pod: Pod = http
        .post(format!("{api}/pods"))
        .json(&CreatePodRequest {
            deployment: Some("web".to_string()),
            spec: PodSpec {
                image: "nginx:1.27".to_string(),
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
    http.put(format!("{api}/pods/{}/binding", pod.id))
        .json(&BindingRequest {
            node: NODE.to_string(),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    // The kubelet starts it and reports the container id.
    let mut sync = SyncLoop::new(client.clone(), runtime.clone(), NODE);
    sync.tick().await;
    sync.wait_idle().await;
    let pod = client.get_pod(&pod.id).await.unwrap().unwrap();
    assert!(pod.container_id.is_some(), "pod was started");
    (api, runtime, pod)
}

#[tokio::test]
async fn mkctl_logs_path_returns_the_container_logs() {
    let (api, runtime, pod) = cluster_with_running_pod().await;
    let container_id = pod.container_id.unwrap();
    runtime.set_logs(
        &container_id,
        "GET / 200\nGET /favicon.ico 404\nGET / 200\n",
    );

    let all = reqwest::get(format!("{api}/pods/{}/logs", pod.id))
        .await
        .unwrap();
    assert_eq!(all.status(), 200);
    assert_eq!(
        all.text().await.unwrap(),
        "GET / 200\nGET /favicon.ico 404\nGET / 200\n"
    );

    let tail = reqwest::get(format!("{api}/pods/{}/logs?tail=1", pod.id))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(tail, "GET / 200\n");
}

#[tokio::test]
async fn logs_of_a_crashed_pod_are_still_readable() {
    let (api, runtime, pod) = cluster_with_running_pod().await;
    let container_id = pod.container_id.unwrap();
    runtime.set_logs(&container_id, "fatal: config missing\n");
    runtime.crash(&container_id, 1);

    let response = reqwest::get(format!("{api}/pods/{}/logs", pod.id))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "fatal: config missing\n");
}

#[tokio::test]
async fn kubelet_error_message_reaches_the_user() {
    let (api, runtime, pod) = cluster_with_running_pod().await;
    runtime.remove_externally(&pod.container_id.unwrap()); // `docker rm -f`

    let response = reqwest::get(format!("{api}/pods/{}/logs", pod.id))
        .await
        .unwrap();
    assert_eq!(response.status(), 502);
    let error: ErrorResponse = response.json().await.unwrap();
    assert!(
        error.error.contains("not managed by this kubelet"),
        "{}",
        error.error
    );
}
