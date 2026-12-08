//! End-to-end tests: run the real `mkctl` binary against a real API server
//! (with an in-memory database) started inside the test process.
//!
//! Each test starts its own server on a free port, so tests can run in
//! parallel without seeing each other's objects.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use apiserver::store::Store;
use common::{
    BindingRequest, CreatePodRequest, Pod, PodPhase, PodSpec, PodStatusUpdate, RegisterNodeRequest,
    Resources,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Starts an API server on a free local port and returns its URL. The server
/// runs on a background thread until the test process exits.
fn start_server() -> String {
    // Bind before returning, so the port is ready before the first request.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let address = listener.local_addr().expect("local address");
    listener.set_nonblocking(true).expect("non-blocking");

    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
            let store = Store::open_in_memory().expect("in-memory database");
            axum::serve(listener, apiserver::router(store))
                .await
                .expect("server");
        });
    });
    format!("http://{address}")
}

/// A local address where nothing is listening.
fn closed_port_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let address = listener.local_addr().expect("local address");
    drop(listener);
    format!("http://{address}")
}

/// Runs `mkctl <args>` against `server` (through `MKCTL_SERVER`).
fn mkctl(server: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_mkctl"))
        .args(args)
        .env("MKCTL_SERVER", server)
        .output()
        .expect("mkctl runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Runs mkctl, expects success and returns stdout.
fn mkctl_ok(server: &str, args: &[&str]) -> String {
    let output = mkctl(server, args);
    assert!(
        output.status.success(),
        "mkctl {args:?} failed:\n{}",
        stderr(&output)
    );
    stdout(&output)
}

/// Runs mkctl, expects failure and returns stderr.
fn mkctl_err(server: &str, args: &[&str]) -> String {
    let output = mkctl(server, args);
    assert!(
        !output.status.success(),
        "mkctl {args:?} should fail but printed:\n{}",
        stdout(&output)
    );
    stderr(&output)
}

fn example(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(name)
}

/// Writes `content` to a fresh temporary file and returns its path.
fn temp_file(name: &str, content: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mkctl-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let path = dir.join(name);
    std::fs::write(&path, content).expect("write temp file");
    path
}

// Pretend to be the kubelet / scheduler / controller with direct API calls.

fn http() -> reqwest::blocking::Client {
    reqwest::blocking::Client::new()
}

fn register_node(server: &str, name: &str) {
    register_node_at(server, name, "10.0.0.11:10250");
}

/// Registers a node whose kubelet listens at `address`.
fn register_node_at(server: &str, name: &str, address: &str) {
    let request = RegisterNodeRequest {
        name: name.into(),
        address: address.into(),
        capacity: Resources::new(2000, 2048),
    };
    let response = http()
        .post(format!("{server}/nodes"))
        .json(&request)
        .send()
        .expect("register");
    assert!(response.status().is_success());
}

fn create_pod(server: &str, deployment: &str) -> Pod {
    let request = CreatePodRequest {
        deployment: Some(deployment.into()),
        spec: PodSpec {
            image: "nginx:1.27".into(),
            resources: Resources::new(250, 128),
            ports: vec![80],
            env: Default::default(),
        },
    };
    let response = http()
        .post(format!("{server}/pods"))
        .json(&request)
        .send()
        .expect("create pod");
    assert!(response.status().is_success());
    response.json().expect("pod")
}

/// Binds the pod to `node` and reports it Running.
fn run_pod_on(server: &str, pod: &Pod, node: &str) {
    let binding = http()
        .put(format!("{server}/pods/{}/binding", pod.id))
        .json(&BindingRequest { node: node.into() })
        .send()
        .expect("bind");
    assert!(binding.status().is_success());
    let status = PodStatusUpdate {
        phase: PodPhase::Running,
        container_id: Some("c0ffee".into()),
        message: None,
    };
    let report = http()
        .put(format!("{server}/pods/{}/status", pod.id))
        .json(&status)
        .send()
        .expect("report");
    assert!(report.status().is_success());
}

/// The first column of each table row (not the header).
fn names(table: &str) -> Vec<&str> {
    table
        .lines()
        .skip(1)
        .filter_map(|line| line.split_whitespace().next())
        .collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn apply_example_then_get_deployments() {
    let server = start_server();
    let nginx = example("nginx.yaml");

    let out = mkctl_ok(&server, &["apply", "-f", nginx.to_str().unwrap()]);
    assert_eq!(out, "deployment/web applied (3 replicas)\n");

    // Applying again updates it (still 200).
    let out = mkctl_ok(&server, &["apply", "-f", nginx.to_str().unwrap()]);
    assert_eq!(out, "deployment/web applied (3 replicas)\n");

    let out = mkctl_ok(&server, &["get", "deployments"]);
    assert_eq!(
        out,
        "NAME   READY   IMAGE        CPU    MEMORY\n\
         web    0/3     nginx:1.27   250m   128MB\n"
    );
}

#[test]
fn get_on_an_empty_cluster_says_so() {
    let server = start_server();
    assert_eq!(mkctl_ok(&server, &["get", "nodes"]), "No nodes found.\n");
    assert_eq!(mkctl_ok(&server, &["get", "pods"]), "No pods found.\n");
    assert_eq!(
        mkctl_ok(&server, &["get", "pods", "--deployment", "web"]),
        "No pods found for deployment web.\n"
    );
    assert_eq!(
        mkctl_ok(&server, &["get", "deployments"]),
        "No deployments found.\n"
    );
}

#[test]
fn get_nodes_and_pods_show_the_cluster_state() {
    let server = start_server();
    register_node(&server, "worker-1");
    register_node(&server, "worker-2");
    mkctl_ok(
        &server,
        &["apply", "-f", example("nginx.yaml").to_str().unwrap()],
    );
    let running = create_pod(&server, "web");
    run_pod_on(&server, &running, "worker-1");
    let waiting = create_pod(&server, "web");
    let other = create_pod(&server, "api");

    let nodes = mkctl_ok(&server, &["get", "nodes"]);
    assert_eq!(names(&nodes), vec!["worker-1", "worker-2"]);
    assert!(nodes.starts_with("NAME       STATUS   CPU (FREE/TOTAL)"));
    assert!(nodes.contains("worker-1   Ready    1750m/2000m        1920MB/2048MB"));
    assert!(nodes.contains("worker-2   Ready    2000m/2000m        2048MB/2048MB"));

    let pods = mkctl_ok(&server, &["get", "pods"]);
    assert_eq!(names(&pods), vec![&running.id[..], &waiting.id, &other.id]);
    let running_line = pods.lines().find(|l| l.starts_with(&running.id)).unwrap();
    assert!(running_line.contains("Running   worker-1   nginx:1.27"));
    let waiting_line = pods.lines().find(|l| l.starts_with(&waiting.id)).unwrap();
    assert!(waiting_line.contains("Pending   <none>     nginx:1.27"));

    // --deployment filters on the server.
    let web = mkctl_ok(&server, &["get", "pods", "--deployment", "web"]);
    assert_eq!(names(&web), vec![&running.id[..], &waiting.id]);

    // READY counts Running pods only.
    let deployments = mkctl_ok(&server, &["get", "deploy"]);
    assert!(deployments.contains("web    1/3"), "{deployments}");
}

#[test]
fn scale_changes_replicas_and_shows_server_errors() {
    let server = start_server();
    mkctl_ok(
        &server,
        &["apply", "-f", example("nginx.yaml").to_str().unwrap()],
    );

    let out = mkctl_ok(&server, &["scale", "deployment", "web", "--replicas", "5"]);
    assert_eq!(out, "deployment/web scaled to 5 replicas\n");
    let out = mkctl_ok(&server, &["scale", "deploy", "web", "--replicas", "1"]);
    assert_eq!(out, "deployment/web scaled to 1 replica\n");
    assert!(mkctl_ok(&server, &["get", "deployments"]).contains("web    0/1"));

    // The server's ErrorResponse message is shown, and mkctl exits non-zero.
    let err = mkctl_err(
        &server,
        &["scale", "deployment", "web", "--replicas", "101"],
    );
    assert_eq!(
        err,
        "error: server answered 400 Bad Request: replicas must be at most 100, got 101\n"
    );
    let err = mkctl_err(&server, &["scale", "deployment", "nope", "--replicas", "2"]);
    assert_eq!(
        err,
        "error: server answered 404 Not Found: deployment 'nope' not found\n"
    );
}

#[test]
fn delete_pod_and_deployment() {
    let server = start_server();
    register_node(&server, "worker-1");
    mkctl_ok(
        &server,
        &["apply", "-f", example("nginx.yaml").to_str().unwrap()],
    );
    let unscheduled = create_pod(&server, "web");
    let running = create_pod(&server, "web");
    run_pod_on(&server, &running, "worker-1");

    // An unscheduled pod is removed right away.
    let out = mkctl_ok(&server, &["delete", "pod", &unscheduled.id]);
    assert_eq!(out, format!("pod/{} deleted\n", unscheduled.id));
    assert_eq!(
        names(&mkctl_ok(&server, &["get", "pods"])),
        vec![&running.id[..]]
    );

    // Deleting the deployment leaves its running pod Terminating for the
    // kubelet to stop.
    let out = mkctl_ok(&server, &["delete", "deployment", "web"]);
    assert_eq!(out, "deployment/web deleted\n");
    assert_eq!(
        mkctl_ok(&server, &["get", "deployments"]),
        "No deployments found.\n"
    );
    let pods = mkctl_ok(&server, &["get", "pods"]);
    assert!(pods.contains("Terminating"), "{pods}");

    let err = mkctl_err(&server, &["delete", "deployment", "web"]);
    assert!(
        err.contains("404 Not Found: deployment 'web' not found"),
        "{err}"
    );
    let err = mkctl_err(&server, &["delete", "pod", "web-000000"]);
    assert!(
        err.contains("404 Not Found: pod 'web-000000' not found"),
        "{err}"
    );
}

#[test]
fn invalid_manifests_are_rejected_before_or_by_the_server() {
    let server = start_server();

    let err = mkctl_err(&server, &["apply", "-f", "does-not-exist.yaml"]);
    assert!(
        err.starts_with("error: cannot read does-not-exist.yaml"),
        "{err}"
    );

    let wrong_kind = temp_file(
        "wrong-kind.yaml",
        "kind: Service\nname: web\nimage: nginx\nresources: {cpu_millis: 1, memory_mb: 1}\n",
    );
    let err = mkctl_err(&server, &["apply", "-f", wrong_kind.to_str().unwrap()]);
    assert!(err.contains("is not a valid manifest"), "{err}");

    let missing_image = temp_file(
        "missing-image.yaml",
        "kind: Deployment\nname: web\nresources: {cpu_millis: 1, memory_mb: 1}\n",
    );
    let err = mkctl_err(&server, &["apply", "-f", missing_image.to_str().unwrap()]);
    assert!(err.contains("is not a valid manifest"), "{err}");
    assert!(err.contains("image"), "{err}");

    // Valid YAML, but the server's own checks reject it.
    let empty_image = temp_file(
        "empty-image.yaml",
        "kind: Deployment\nname: web\nimage: ''\nresources: {cpu_millis: 1, memory_mb: 1}\n",
    );
    let err = mkctl_err(&server, &["apply", "-f", empty_image.to_str().unwrap()]);
    assert_eq!(
        err,
        "error: server answered 400 Bad Request: image must not be empty\n"
    );
}

#[test]
fn unreachable_server_gives_a_friendly_message() {
    let server = closed_port_server();
    let err = mkctl_err(&server, &["get", "nodes"]);
    assert!(
        err.starts_with(&format!("error: cannot reach the API server at {server}")),
        "{err}"
    );
    assert!(err.contains("--server or MKCTL_SERVER"), "{err}");
}

#[test]
fn server_flag_overrides_the_environment() {
    let server = start_server();
    let output = Command::new(env!("CARGO_BIN_EXE_mkctl"))
        .args(["get", "nodes", "--server", &server])
        .env("MKCTL_SERVER", closed_port_server())
        .output()
        .expect("mkctl runs");
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(stdout(&output), "No nodes found.\n");
}

#[test]
fn bad_server_address_is_reported() {
    let err = mkctl_err("http://", &["get", "nodes"]);
    assert!(
        err.starts_with("error: 'http://' is not a valid server address"),
        "{err}"
    );
}

/// Stops a long-running `mkctl` (e.g. `--watch`) when the test ends, even
/// if an assertion failed.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        self.0.kill().ok();
        self.0.wait().ok();
    }
}

#[test]
fn get_pods_watch_prints_a_line_per_change() {
    let server = start_server();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mkctl"))
        .args(["get", "pods", "--watch"])
        .env("MKCTL_SERVER", &server)
        .stdout(Stdio::piped())
        .spawn()
        .expect("mkctl starts");
    let output = child.stdout.take().expect("stdout");
    let _child = KillOnDrop(child);

    // Read mkctl's output on another thread, so the test can wait for each
    // line with a timeout instead of hanging if it never comes.
    let (sender, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    let next_line = || {
        lines
            .recv_timeout(Duration::from_secs(5))
            .expect("a line from mkctl within 5 seconds")
    };

    // mkctl opens the watch before printing the table, so once the table is
    // printed every change below is reported.
    assert_eq!(next_line(), "No pods found.");

    register_node(&server, "worker-1");
    let pod = create_pod(&server, "web");
    run_pod_on(&server, &pod, "worker-1");

    let added = next_line();
    assert!(
        added.starts_with("Added") && added.contains(&pod.id),
        "{added}"
    );
    let bound = next_line();
    assert!(
        bound.starts_with("Modified") && bound.contains("Pending") && bound.contains("worker-1"),
        "{bound}"
    );
    let running = next_line();
    assert!(
        running.starts_with("Modified") && running.contains("Running"),
        "{running}"
    );
}

/// Starts a fake kubelet on a free local port and returns its address. It
/// answers `GET /containers/{id}/logs` with the container id and query string.
fn start_fake_kubelet() -> String {
    use axum::extract::{Path, RawQuery};

    async fn logs(Path(container_id): Path<String>, RawQuery(query): RawQuery) -> String {
        format!(
            "logs of {container_id}\nquery: {}\n",
            query.unwrap_or_default()
        )
    }

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
    let address = listener.local_addr().expect("local address");
    listener.set_nonblocking(true).expect("non-blocking");

    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("listener");
            let kubelet =
                axum::Router::new().route("/containers/{id}/logs", axum::routing::get(logs));
            axum::serve(listener, kubelet).await.expect("fake kubelet");
        });
    });
    address.to_string()
}

#[test]
fn logs_are_fetched_through_the_api_server() {
    let server = start_server();
    let kubelet = start_fake_kubelet();
    register_node_at(&server, "worker-1", &kubelet);
    let pod = create_pod(&server, "web");
    run_pod_on(&server, &pod, "worker-1"); // container "c0ffee"

    assert_eq!(
        mkctl_ok(&server, &["logs", &pod.id]),
        "logs of c0ffee\nquery: \n"
    );
    assert_eq!(
        mkctl_ok(&server, &["logs", &pod.id, "--tail", "2"]),
        "logs of c0ffee\nquery: tail=2\n"
    );
}

#[test]
fn logs_of_a_pod_without_a_container_explains_why() {
    let server = start_server();
    let pod = create_pod(&server, "web");

    let err = mkctl_err(&server, &["logs", &pod.id]);
    assert!(
        err.contains("409") && err.contains("not scheduled"),
        "{err}"
    );

    let err = mkctl_err(&server, &["logs", "web-000000"]);
    assert!(err.contains("404"), "{err}");
}
