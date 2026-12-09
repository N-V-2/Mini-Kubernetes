//! Container runtime: the only part of the kubelet that talks to Docker.
//!
//! The sync loop decides *what* should run; a [`ContainerRuntime`] makes it
//! so. [`DockerRuntime`] is the real implementation (Docker Engine API via
//! `bollard`); [`FakeRuntime`] keeps containers in memory so the kubelet's
//! logic can be tested without Docker.
//!
//! Every container we create carries three labels (see [`labels`]):
//! `minik8s.managed=true`, `minik8s.pod.id=<pod id>` and
//! `minik8s.node=<node name>`. Listing filters on them, so the kubelet only
//! ever sees its own containers, finds them again after a restart, and
//! several kubelets can share one Docker daemon on a laptop.

pub mod docker;
pub mod fake;

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use common::Pod;

pub use docker::DockerRuntime;
pub use fake::FakeRuntime;

/// Label set to `"true"` on every container the kubelet creates.
pub const LABEL_MANAGED: &str = "minik8s.managed";
/// Label holding the pod id (`Pod::id`) the container belongs to.
pub const LABEL_POD_ID: &str = "minik8s.pod.id";
/// Label holding the name of the node whose kubelet created the container.
pub const LABEL_NODE: &str = "minik8s.node";

/// Errors from a container runtime.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeError {
    /// The image could not be pulled (bad name, no such tag, registry down).
    /// The sync loop reports this as `ImagePullError: ...`.
    #[error("{0}")]
    ImagePull(String),
    /// The container was created but could not be started (e.g. the image's
    /// command does not exist). The container has already been removed.
    #[error("{0}")]
    StartFailed(String),
    /// No container with this id.
    #[error("container not found: {0}")]
    NotFound(String),
    /// Anything else (Docker not reachable, unexpected response, ...).
    #[error("docker error: {0}")]
    Docker(String),
}

pub type Result<T> = std::result::Result<T, RuntimeError>;

/// What a container is doing right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContainerState {
    Running,
    /// Stopped by itself, crashed, killed or OOM-killed.
    Exited {
        exit_code: i64,
        oom_killed: bool,
        /// Docker's error message, if any (e.g. why it failed to start).
        error: Option<String>,
    },
    /// Created, paused, restarting, removing...: Docker's status string.
    Other(String),
}

/// A container port published on the host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortMapping {
    pub container_port: u16,
    /// Chosen by Docker (a free port), so it differs per container.
    pub host_port: u16,
}

/// A container created by this kubelet (found through its labels).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedContainer {
    pub container_id: String,
    /// The pod it runs (`minik8s.pod.id` label).
    pub pod_id: String,
    pub state: ContainerState,
    /// Creation time, Unix seconds. Used to keep the newest of duplicates.
    pub created: i64,
    pub ports: Vec<PortMapping>,
}

/// Everything the kubelet needs from a container engine.
///
/// All methods are idempotent where it matters: stopping a container that is
/// already gone succeeds, and creating a pod's container again replaces a
/// leftover one with the same name.
#[async_trait]
pub trait ContainerRuntime: Send + Sync {
    /// Makes sure `image` is available locally. Pulls it only if it is
    /// missing, or if its tag is `latest` (or no tag), which can change.
    async fn pull_image(&self, image: &str) -> Result<()>;

    /// Creates and starts the container for `pod` with its CPU/memory limits,
    /// env and ports, and returns the container id. The image must already
    /// be present (call [`ContainerRuntime::pull_image`] first).
    async fn create_and_start(&self, pod: &Pod) -> Result<String>;

    /// Stops the container (SIGTERM, then SIGKILL after `grace_secs`; `None`
    /// = the engine's default, 10 s for Docker) and removes it. Succeeds if
    /// the container is already gone.
    async fn stop_and_remove(&self, container_id: &str, grace_secs: Option<u64>) -> Result<()>;

    /// All containers this kubelet created on this node, running or not.
    async fn list_managed(&self) -> Result<Vec<ManagedContainer>>;

    /// Current state of one container.
    async fn inspect(&self, container_id: &str) -> Result<ContainerState>;

    /// The container's stdout + stderr; only the last `tail` lines if given.
    async fn logs(&self, container_id: &str, tail: Option<usize>) -> Result<String>;
}

// ---------------------------------------------------------------------------
// Pure helpers (shared by the Docker and fake runtimes, unit-tested below)
// ---------------------------------------------------------------------------

/// Docker container name for a pod. Deterministic, so a retried create hits
/// a name conflict instead of starting a second copy.
pub fn container_name(pod_id: &str) -> String {
    format!("minik8s_{pod_id}")
}

/// Labels for a pod's container.
pub fn labels(node: &str, pod_id: &str) -> HashMap<String, String> {
    HashMap::from([
        (LABEL_MANAGED.to_string(), "true".to_string()),
        (LABEL_POD_ID.to_string(), pod_id.to_string()),
        (LABEL_NODE.to_string(), node.to_string()),
    ])
}

/// Millicores to Docker's `NanoCpus` (1 CPU = 1e9). 500m -> 0.5 CPU.
pub fn nano_cpus(cpu_millis: u32) -> i64 {
    i64::from(cpu_millis) * 1_000_000
}

/// Pod memory (MB, treated as MiB) to Docker's `Memory` in bytes.
pub fn memory_bytes(memory_mb: u32) -> i64 {
    i64::from(memory_mb) * 1024 * 1024
}

/// `NAME=value` strings for Docker's `Env`.
pub fn env_list(env: &BTreeMap<String, String>) -> Vec<String> {
    env.iter().map(|(k, v)| format!("{k}={v}")).collect()
}

/// Splits an image reference into (repository, tag or digest).
/// A missing tag means `latest`. A `:` before the last `/` belongs to a
/// registry port (`localhost:5000/app`), not to the tag.
pub fn split_image(image: &str) -> (&str, &str) {
    if let Some((repo, digest)) = image.split_once('@') {
        return (repo, digest);
    }
    let name_start = image.rfind('/').map_or(0, |slash| slash + 1);
    match image[name_start..].rfind(':') {
        Some(colon) => {
            let colon = name_start + colon;
            (&image[..colon], &image[colon + 1..])
        }
        None => (image, "latest"),
    }
}

/// True for images whose tag can move (`latest` / no tag): pull every time.
pub fn always_pull(image: &str) -> bool {
    split_image(image).1 == "latest"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_conversion() {
        assert_eq!(nano_cpus(500), 500_000_000);
        assert_eq!(nano_cpus(250), 250_000_000);
        assert_eq!(nano_cpus(1000), 1_000_000_000);
        assert_eq!(nano_cpus(0), 0);
        assert_eq!(nano_cpus(u32::MAX), 4_294_967_295_000_000);
    }

    #[test]
    fn memory_conversion() {
        assert_eq!(memory_bytes(128), 134_217_728);
        assert_eq!(memory_bytes(1), 1_048_576);
        assert_eq!(memory_bytes(0), 0);
    }

    #[test]
    fn name_and_labels() {
        assert_eq!(container_name("web-7f3a2c"), "minik8s_web-7f3a2c");
        let labels = labels("worker-1", "web-7f3a2c");
        assert_eq!(labels.len(), 3);
        assert_eq!(labels[LABEL_MANAGED], "true");
        assert_eq!(labels[LABEL_POD_ID], "web-7f3a2c");
        assert_eq!(labels[LABEL_NODE], "worker-1");
    }

    #[test]
    fn env_is_name_equals_value() {
        let env = BTreeMap::from([
            ("GREETING".to_string(), "hello".to_string()),
            ("A".to_string(), "x=y".to_string()),
        ]);
        assert_eq!(env_list(&env), vec!["A=x=y", "GREETING=hello"]);
    }

    #[test]
    fn image_splitting() {
        assert_eq!(split_image("nginx"), ("nginx", "latest"));
        assert_eq!(split_image("nginx:1.27"), ("nginx", "1.27"));
        assert_eq!(split_image("library/nginx:1.27"), ("library/nginx", "1.27"));
        assert_eq!(
            split_image("localhost:5000/app:1.0"),
            ("localhost:5000/app", "1.0")
        );
        assert_eq!(
            split_image("localhost:5000/app"),
            ("localhost:5000/app", "latest")
        );
        assert_eq!(
            split_image("nginx@sha256:abc123"),
            ("nginx", "sha256:abc123")
        );
    }

    #[test]
    fn which_images_are_always_pulled() {
        assert!(always_pull("nginx"));
        assert!(always_pull("nginx:latest"));
        assert!(always_pull("localhost:5000/app"));
        assert!(!always_pull("nginx:1.27"));
        assert!(!always_pull("localhost:5000/app:1.0"));
        assert!(!always_pull("nginx@sha256:abc123"));
    }
}
