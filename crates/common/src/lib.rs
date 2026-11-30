//! Shared types for Mini-Kubernetes.
//!
//! This crate is the contract between every component: the API server stores
//! these objects, and the scheduler, controller manager, kubelet and CLI read
//! and write them as JSON over REST (see `docs/API.md`).
//!
//! **Changing anything here affects all three team members.** Put changes to
//! this crate in their own small pull request so everyone reviews them.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Unix timestamp in milliseconds.
pub type Timestamp = u64;

/// Default port the API server listens on.
pub const DEFAULT_API_PORT: u16 = 6443;

/// How often a kubelet sends a heartbeat.
pub const HEARTBEAT_INTERVAL_SECS: u64 = 5;

/// A node that misses heartbeats for this long is marked `NotReady`.
pub const NODE_TIMEOUT_SECS: u64 = 20;

// ---------------------------------------------------------------------------
// Resources
// ---------------------------------------------------------------------------

/// CPU and memory amounts. CPU is in millicores (1000 = 1 core).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Resources {
    pub cpu_millis: u32,
    pub memory_mb: u32,
}

impl Resources {
    pub fn new(cpu_millis: u32, memory_mb: u32) -> Self {
        Self {
            cpu_millis,
            memory_mb,
        }
    }

    /// True if `request` fits inside `self`.
    pub fn fits(&self, request: &Resources) -> bool {
        request.cpu_millis <= self.cpu_millis && request.memory_mb <= self.memory_mb
    }

    /// `self - other`, never going below zero.
    pub fn saturating_sub(&self, other: &Resources) -> Resources {
        Resources {
            cpu_millis: self.cpu_millis.saturating_sub(other.cpu_millis),
            memory_mb: self.memory_mb.saturating_sub(other.memory_mb),
        }
    }
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeStatus {
    Ready,
    NotReady,
}

/// A worker machine running a kubelet.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Node {
    /// Unique name, e.g. "worker-1".
    pub name: String,
    /// Where the kubelet listens, e.g. "10.0.0.11:10250" (used for log proxying).
    pub address: String,
    /// Total resources on the machine.
    pub capacity: Resources,
    /// Resources still free for new pods (capacity minus pods assigned here).
    pub allocatable: Resources,
    pub status: NodeStatus,
    pub last_heartbeat: Timestamp,
}

// ---------------------------------------------------------------------------
// Pods
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum PodPhase {
    /// Created, waiting for the scheduler or for the kubelet to start it.
    Pending,
    /// Container is running on its node.
    Running,
    /// Container exited or could not start. The controller will replace it.
    Failed,
    /// Deleted on purpose (scale down / delete). The kubelet stops the container.
    Terminating,
}

/// What to run. Comes from the user's manifest (via a Deployment).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct PodSpec {
    /// Docker image, e.g. "nginx:1.27".
    pub image: String,
    /// Resources the scheduler reserves and the runtime enforces as limits.
    pub resources: Resources,
    /// Container ports to publish, e.g. [80].
    #[serde(default)]
    pub ports: Vec<u16>,
    /// Environment variables, NAME -> value.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// One running copy of a container.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Pod {
    /// Unique id, e.g. "web-7f3a2c".
    pub id: String,
    /// Deployment that owns this pod, if any.
    pub deployment: Option<String>,
    pub spec: PodSpec,
    /// Node this pod is bound to. `None` = not scheduled yet.
    pub node: Option<String>,
    pub phase: PodPhase,
    /// Docker container id, filled in by the kubelet.
    pub container_id: Option<String>,
    /// Human-readable reason for the current phase (e.g. an error message).
    pub message: Option<String>,
    pub created_at: Timestamp,
}

impl Pod {
    pub fn is_scheduled(&self) -> bool {
        self.node.is_some()
    }

    /// Pods that count toward a deployment's replica total.
    pub fn is_active(&self) -> bool {
        matches!(self.phase, PodPhase::Pending | PodPhase::Running)
    }
}

// ---------------------------------------------------------------------------
// Deployments
// ---------------------------------------------------------------------------

/// Desired state: "keep N copies of this pod running".
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Deployment {
    pub name: String,
    pub replicas: u32,
    pub template: PodSpec,
}

// ---------------------------------------------------------------------------
// API request / response bodies (see docs/API.md)
// ---------------------------------------------------------------------------

/// `POST /nodes` — sent by a kubelet on startup.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct RegisterNodeRequest {
    pub name: String,
    pub address: String,
    pub capacity: Resources,
}

/// `POST /nodes/{name}/heartbeat` — sent every `HEARTBEAT_INTERVAL_SECS`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct HeartbeatRequest {
    /// Current measured usage on the host (for display / future scheduling).
    pub used: Resources,
}

/// `PUT /nodes/{name}/status` — sent by the node failure detector.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct NodeStatusUpdate {
    pub status: NodeStatus,
}

/// `PUT /pods/{id}/binding` — sent by the scheduler.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct BindingRequest {
    pub node: String,
}

/// `PUT /pods/{id}/status` — sent by the kubelet.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct PodStatusUpdate {
    pub phase: PodPhase,
    pub container_id: Option<String>,
    pub message: Option<String>,
}

/// `POST /pods` — sent by the controller manager when replicas are missing.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct CreatePodRequest {
    pub deployment: Option<String>,
    pub spec: PodSpec,
}

/// `PUT /deployments/{name}/scale` — sent by the CLI.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ScaleRequest {
    pub replicas: u32,
}

/// Body of every non-2xx response.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ErrorResponse {
    pub error: String,
}

// ---------------------------------------------------------------------------
// Manifest (what `mkctl apply -f file.yaml` reads)
// ---------------------------------------------------------------------------

/// The user-facing file format. The CLI parses YAML into this and sends it
/// as JSON to `POST /apply`; the API server turns it into a `Deployment`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Manifest {
    pub kind: ManifestKind,
    pub name: String,
    #[serde(default = "default_replicas")]
    pub replicas: u32,
    pub image: String,
    pub resources: Resources,
    #[serde(default)]
    pub ports: Vec<u16>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestKind {
    Deployment,
}

fn default_replicas() -> u32 {
    1
}

impl Manifest {
    pub fn into_deployment(self) -> Deployment {
        Deployment {
            name: self.name,
            replicas: self.replicas,
            template: PodSpec {
                image: self.image,
                resources: self.resources,
                ports: self.ports,
                env: self.env,
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_pod() -> Pod {
        Pod {
            id: "web-abc123".into(),
            deployment: Some("web".into()),
            spec: PodSpec {
                image: "nginx:1.27".into(),
                resources: Resources::new(250, 128),
                ports: vec![80],
                env: BTreeMap::new(),
            },
            node: None,
            phase: PodPhase::Pending,
            container_id: None,
            message: None,
            created_at: 0,
        }
    }

    #[test]
    fn resources_fit() {
        let free = Resources::new(1000, 512);
        assert!(free.fits(&Resources::new(500, 256)));
        assert!(free.fits(&Resources::new(1000, 512)));
        assert!(!free.fits(&Resources::new(1001, 1)));
        assert!(!free.fits(&Resources::new(1, 513)));
    }

    #[test]
    fn resources_saturating_sub() {
        let a = Resources::new(100, 100);
        assert_eq!(
            a.saturating_sub(&Resources::new(30, 200)),
            Resources::new(70, 0)
        );
    }

    #[test]
    fn pod_round_trips_through_json() {
        let pod = sample_pod();
        let json = serde_json::to_string(&pod).unwrap();
        let back: Pod = serde_json::from_str(&json).unwrap();
        assert_eq!(pod, back);
        assert!(!back.is_scheduled());
        assert!(back.is_active());
    }

    #[test]
    fn manifest_defaults_and_conversion() {
        let json = r#"{
            "kind": "Deployment",
            "name": "web",
            "image": "nginx:1.27",
            "resources": { "cpu_millis": 250, "memory_mb": 128 }
        }"#;
        let m: Manifest = serde_json::from_str(json).unwrap();
        assert_eq!(m.replicas, 1);
        let d = m.into_deployment();
        assert_eq!(d.name, "web");
        assert_eq!(d.template.resources, Resources::new(250, 128));
        assert!(d.template.ports.is_empty());
    }
}
