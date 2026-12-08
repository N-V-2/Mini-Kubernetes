//! Registration and the heartbeat loop against Member 1's real API server
//! (in-process, in-memory SQLite). No Docker needed (runs in CI).

use std::net::SocketAddr;
use std::time::Duration;

use apiserver::store::Store;
use common::{Node, NodeStatus, RegisterNodeRequest, Resources};
use kubelet::api_client::{ApiClient, ApiError, Backoff};
use kubelet::heartbeat::{register_until_ok, run_heartbeat_loop};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::timeout;

const FAST: Duration = Duration::from_millis(50);

/// Serves a fresh API server on `listener`; returns its base URL.
fn serve(listener: TcpListener) -> String {
    let address = listener.local_addr().expect("local address");
    let store = Store::open_in_memory().expect("in-memory database");
    tokio::spawn(async move {
        axum::serve(listener, apiserver::router(store))
            .await
            .expect("server");
    });
    format!("http://{address}")
}

async fn start_server() -> String {
    serve(TcpListener::bind("127.0.0.1:0").await.expect("free port"))
}

/// A local address where nothing listens (yet).
fn unused_address() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn registration(name: &str) -> RegisterNodeRequest {
    RegisterNodeRequest {
        name: name.to_string(),
        address: "127.0.0.1:10250".to_string(),
        capacity: Resources::new(2000, 2048),
    }
}

async fn nodes(server: &str) -> Vec<Node> {
    reqwest::get(format!("{server}/nodes"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn fast_backoff() -> Backoff {
    Backoff::new(Duration::from_millis(20), Duration::from_millis(100))
}

#[tokio::test]
async fn heartbeats_keep_the_node_fresh_until_shutdown() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let node = register_until_ok(
        &client,
        &registration("worker-1"),
        fast_backoff(),
        &mut shutdown_rx,
    )
    .await
    .unwrap()
    .expect("registered");
    let first_heartbeat = node.last_heartbeat;

    let heartbeats = tokio::spawn(run_heartbeat_loop(
        client,
        registration("worker-1"),
        FAST,
        || Resources::new(100, 200),
        shutdown_rx,
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;

    let nodes = nodes(&server).await;
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].status, NodeStatus::Ready);
    assert!(
        nodes[0].last_heartbeat > first_heartbeat,
        "last_heartbeat did not move"
    );

    // Shutdown stops the loop promptly.
    shutdown_tx.send(true).unwrap();
    timeout(Duration::from_secs(1), heartbeats)
        .await
        .expect("loop stopped")
        .unwrap();
}

#[tokio::test]
async fn unknown_node_is_registered_again_by_the_loop() {
    // E.g. the API server restarted with a fresh database: the node is gone.
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    tokio::spawn(run_heartbeat_loop(
        client,
        registration("worker-2"),
        FAST,
        Resources::default,
        shutdown_rx,
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;

    let nodes = nodes(&server).await;
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].name, "worker-2");
    assert_eq!(nodes[0].capacity, Resources::new(2000, 2048));
}

#[tokio::test]
async fn registration_waits_for_the_api_server_to_come_up() {
    let address = unused_address();
    let client = ApiClient::new(&format!("http://{address}")).unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let registering = tokio::spawn(async move {
        register_until_ok(
            &client,
            &registration("worker-3"),
            fast_backoff(),
            &mut shutdown_rx,
        )
        .await
    });

    // The API server starts a bit later, on the address the kubelet uses.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let server = serve(TcpListener::bind(address).await.expect("port still free"));

    let node = timeout(Duration::from_secs(2), registering)
        .await
        .expect("registered in time")
        .unwrap()
        .unwrap()
        .expect("registered");
    assert_eq!(node.name, "worker-3");
    assert_eq!(nodes(&server).await.len(), 1);
}

#[tokio::test]
async fn shutdown_stops_waiting_for_the_api_server() {
    let client = ApiClient::new(&format!("http://{}", unused_address())).unwrap();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let registering = tokio::spawn(async move {
        register_until_ok(
            &client,
            &registration("worker-4"),
            fast_backoff(),
            &mut shutdown_rx,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown_tx.send(true).unwrap();

    let result = timeout(Duration::from_secs(1), registering)
        .await
        .expect("stopped in time")
        .unwrap();
    assert_eq!(result, Ok(None));
}

#[tokio::test]
async fn invalid_node_name_fails_instead_of_retrying_forever() {
    let server = start_server().await;
    let client = ApiClient::new(&server).unwrap();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let result = timeout(
        Duration::from_secs(1),
        register_until_ok(
            &client,
            &registration("bad/name"),
            fast_backoff(),
            &mut shutdown_rx,
        ),
    )
    .await
    .expect("returned in time");
    assert!(
        matches!(result, Err(ApiError::Http { status: 400, .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn heartbeats_survive_an_api_server_outage() {
    // Heartbeats to a dead server must not stop the loop.
    let address = unused_address();
    let client = ApiClient::with_timeouts(
        &format!("http://{address}"),
        Duration::from_millis(200),
        Duration::from_millis(200),
    )
    .unwrap();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(run_heartbeat_loop(
        client,
        registration("worker-5"),
        FAST,
        Resources::default,
        shutdown_rx,
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Server comes up (empty database): the loop registers the node.
    let server = serve(TcpListener::bind(address).await.expect("port still free"));
    tokio::time::sleep(Duration::from_millis(400)).await;
    let nodes = nodes(&server).await;
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].name, "worker-5");
}
