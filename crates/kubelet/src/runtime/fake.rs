//! In-memory [`ContainerRuntime`] for tests: no Docker needed.
//!
//! It behaves like [`super::DockerRuntime`] where the kubelet cares
//! (images must be pulled before create, one container per pod name,
//! stopping twice is fine) and has knobs to simulate crashes, OOM kills,
//! failing pulls and leftover containers.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use common::Pod;

use super::{
    always_pull, ContainerRuntime, ContainerState, ManagedContainer, PortMapping, Result,
    RuntimeError,
};

/// A fake container, as stored by [`FakeRuntime`].
#[derive(Debug, Clone, PartialEq)]
pub struct FakeContainer {
    pub pod_id: String,
    /// The pod as it was when the container was created (spec, limits...).
    /// `None` for containers added with [`FakeRuntime::add_container`].
    pub pod: Option<Pod>,
    pub state: ContainerState,
    pub created: i64,
    pub ports: Vec<PortMapping>,
    pub logs: String,
}

#[derive(Default)]
struct State {
    containers: BTreeMap<String, FakeContainer>,
    images: HashSet<String>,
    failing_images: HashSet<String>,
    pulls: HashMap<String, usize>,
    /// Source of container ids, creation times and host ports.
    counter: i64,
}

impl State {
    fn next(&mut self) -> i64 {
        self.counter += 1;
        self.counter
    }

    fn add(&mut self, container: FakeContainer) -> String {
        let id = format!("fake-{:04}", self.next());
        self.containers.insert(id.clone(), container);
        id
    }
}

#[derive(Default)]
pub struct FakeRuntime {
    state: Mutex<State>,
}

impl FakeRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A panicking test must not make every later call panic too.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Makes `image` present locally, as if pulled earlier.
    pub fn add_image(&self, image: &str) {
        self.lock().images.insert(image.to_string());
    }

    /// Every pull of `image` fails with [`RuntimeError::ImagePull`].
    pub fn fail_pulls_for(&self, image: &str) {
        self.lock().failing_images.insert(image.to_string());
    }

    /// How many times `pull_image(image)` actually pulled (or tried to).
    pub fn pull_count(&self, image: &str) -> usize {
        self.lock().pulls.get(image).copied().unwrap_or(0)
    }

    /// Adds a container directly, e.g. one left over from before a kubelet
    /// restart, or a duplicate for the same pod. Returns its id.
    pub fn add_container(&self, pod_id: &str, state: ContainerState) -> String {
        let mut guard = self.lock();
        let created = guard.next();
        guard.add(FakeContainer {
            pod_id: pod_id.to_string(),
            pod: None,
            state,
            created,
            ports: Vec::new(),
            logs: String::new(),
        })
    }

    /// The container exits with `exit_code` (like `docker kill` or a crash).
    pub fn crash(&self, container_id: &str, exit_code: i64) {
        self.set_state(
            container_id,
            ContainerState::Exited {
                exit_code,
                oom_killed: false,
                error: None,
            },
        );
    }

    /// The container is killed for using too much memory.
    pub fn oom_kill(&self, container_id: &str) {
        self.set_state(
            container_id,
            ContainerState::Exited {
                exit_code: 137,
                oom_killed: true,
                error: None,
            },
        );
    }

    pub fn set_state(&self, container_id: &str, state: ContainerState) {
        if let Some(container) = self.lock().containers.get_mut(container_id) {
            container.state = state;
        }
    }

    /// The container disappears without the kubelet doing it (`docker rm -f`).
    pub fn remove_externally(&self, container_id: &str) {
        self.lock().containers.remove(container_id);
    }

    pub fn set_logs(&self, container_id: &str, logs: &str) {
        if let Some(container) = self.lock().containers.get_mut(container_id) {
            container.logs = logs.to_string();
        }
    }

    pub fn container(&self, container_id: &str) -> Option<FakeContainer> {
        self.lock().containers.get(container_id).cloned()
    }

    /// All containers, `(id, container)`, ordered by id.
    pub fn containers(&self) -> Vec<(String, FakeContainer)> {
        self.lock()
            .containers
            .iter()
            .map(|(id, c)| (id.clone(), c.clone()))
            .collect()
    }
}

#[async_trait]
impl ContainerRuntime for FakeRuntime {
    async fn pull_image(&self, image: &str) -> Result<()> {
        let mut state = self.lock();
        if state.images.contains(image) && !always_pull(image) {
            return Ok(());
        }
        *state.pulls.entry(image.to_string()).or_default() += 1;
        if state.failing_images.contains(image) {
            return Err(RuntimeError::ImagePull(format!(
                "pulling {image}: manifest unknown"
            )));
        }
        state.images.insert(image.to_string());
        Ok(())
    }

    async fn create_and_start(&self, pod: &Pod) -> Result<String> {
        let mut state = self.lock();
        if !state.images.contains(&pod.spec.image) {
            return Err(RuntimeError::Docker(format!(
                "No such image: {}",
                pod.spec.image
            )));
        }
        // Same name as Docker: a pod's earlier container is replaced.
        state.containers.retain(|_, c| c.pod_id != pod.id);

        let created = state.next();
        let mut ports = Vec::new();
        for &container_port in &pod.spec.ports {
            let host_port = 32768 + (state.next() % 20000) as u16;
            ports.push(PortMapping {
                container_port,
                host_port,
            });
        }
        Ok(state.add(FakeContainer {
            pod_id: pod.id.clone(),
            pod: Some(pod.clone()),
            state: ContainerState::Running,
            created,
            ports,
            logs: String::new(),
        }))
    }

    async fn stop_and_remove(&self, container_id: &str, _grace_secs: Option<u64>) -> Result<()> {
        self.lock().containers.remove(container_id);
        Ok(())
    }

    async fn list_managed(&self) -> Result<Vec<ManagedContainer>> {
        Ok(self
            .lock()
            .containers
            .iter()
            .map(|(id, c)| ManagedContainer {
                container_id: id.clone(),
                pod_id: c.pod_id.clone(),
                state: c.state.clone(),
                created: c.created,
                ports: c.ports.clone(),
            })
            .collect())
    }

    async fn inspect(&self, container_id: &str) -> Result<ContainerState> {
        self.lock()
            .containers
            .get(container_id)
            .map(|c| c.state.clone())
            .ok_or_else(|| RuntimeError::NotFound(container_id.to_string()))
    }

    async fn logs(&self, container_id: &str, tail: Option<usize>) -> Result<String> {
        let state = self.lock();
        let container = state
            .containers
            .get(container_id)
            .ok_or_else(|| RuntimeError::NotFound(container_id.to_string()))?;
        Ok(match tail {
            None => container.logs.clone(),
            Some(n) => last_lines(&container.logs, n),
        })
    }
}

/// The last `n` lines of `text`, keeping their line endings.
fn last_lines(text: &str, n: usize) -> String {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    lines[lines.len().saturating_sub(n)..].concat()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use common::{PodPhase, PodSpec, Resources};

    use super::*;

    fn pod(id: &str, image: &str) -> Pod {
        Pod {
            id: id.to_string(),
            deployment: Some("web".to_string()),
            spec: PodSpec {
                image: image.to_string(),
                resources: Resources::new(250, 128),
                ports: vec![80],
                env: BTreeMap::new(),
            },
            node: Some("worker-1".to_string()),
            phase: PodPhase::Pending,
            container_id: None,
            message: None,
            created_at: 0,
        }
    }

    #[tokio::test]
    async fn pulls_only_when_missing_or_latest() {
        let rt = FakeRuntime::new();
        rt.pull_image("nginx:1.27").await.unwrap();
        rt.pull_image("nginx:1.27").await.unwrap();
        assert_eq!(rt.pull_count("nginx:1.27"), 1);

        rt.pull_image("nginx").await.unwrap();
        rt.pull_image("nginx").await.unwrap();
        assert_eq!(rt.pull_count("nginx"), 2);
    }

    #[tokio::test]
    async fn failing_pull_is_an_image_pull_error() {
        let rt = FakeRuntime::new();
        rt.fail_pulls_for("bad:1");
        assert!(matches!(
            rt.pull_image("bad:1").await,
            Err(RuntimeError::ImagePull(_))
        ));
        assert!(rt.create_and_start(&pod("web-1", "bad:1")).await.is_err());
        assert!(rt.containers().is_empty());
    }

    #[tokio::test]
    async fn create_list_and_stop() {
        let rt = FakeRuntime::new();
        rt.add_image("nginx:1.27");
        let id = rt
            .create_and_start(&pod("web-1", "nginx:1.27"))
            .await
            .unwrap();

        let listed = rt.list_managed().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].pod_id, "web-1");
        assert_eq!(listed[0].state, ContainerState::Running);
        assert_eq!(listed[0].ports[0].container_port, 80);
        assert_eq!(
            rt.container(&id).unwrap().pod.unwrap().spec.resources,
            Resources::new(250, 128)
        );

        rt.stop_and_remove(&id, None).await.unwrap();
        rt.stop_and_remove(&id, None).await.unwrap(); // already gone: still Ok
        assert!(rt.list_managed().await.unwrap().is_empty());
        assert_eq!(
            rt.inspect(&id).await,
            Err(RuntimeError::NotFound(id.clone()))
        );
    }

    #[tokio::test]
    async fn create_again_replaces_the_pods_container() {
        let rt = FakeRuntime::new();
        rt.add_image("nginx:1.27");
        let p = pod("web-1", "nginx:1.27");
        let first = rt.create_and_start(&p).await.unwrap();
        let second = rt.create_and_start(&p).await.unwrap();
        assert_ne!(first, second);
        assert_eq!(rt.containers().len(), 1);
    }

    #[tokio::test]
    async fn crash_and_oom_change_state() {
        let rt = FakeRuntime::new();
        rt.add_image("nginx:1.27");
        let a = rt.create_and_start(&pod("a", "nginx:1.27")).await.unwrap();
        let b = rt.create_and_start(&pod("b", "nginx:1.27")).await.unwrap();
        rt.crash(&a, 1);
        rt.oom_kill(&b);
        assert!(matches!(
            rt.inspect(&a).await.unwrap(),
            ContainerState::Exited {
                exit_code: 1,
                oom_killed: false,
                ..
            }
        ));
        assert!(matches!(
            rt.inspect(&b).await.unwrap(),
            ContainerState::Exited {
                oom_killed: true,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn leftovers_and_external_removal() {
        let rt = FakeRuntime::new();
        let old = rt.add_container("web-1", ContainerState::Running);
        let dup = rt.add_container("web-1", ContainerState::Running);
        let listed = rt.list_managed().await.unwrap();
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().all(|c| c.pod_id == "web-1"));
        assert!(rt.container(&dup).unwrap().created > rt.container(&old).unwrap().created);

        rt.remove_externally(&old);
        assert_eq!(rt.list_managed().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn logs_with_tail() {
        let rt = FakeRuntime::new();
        let id = rt.add_container("web-1", ContainerState::Running);
        rt.set_logs(&id, "one\ntwo\nthree\n");
        assert_eq!(rt.logs(&id, None).await.unwrap(), "one\ntwo\nthree\n");
        assert_eq!(rt.logs(&id, Some(2)).await.unwrap(), "two\nthree\n");
        assert_eq!(rt.logs(&id, Some(10)).await.unwrap(), "one\ntwo\nthree\n");
        assert_eq!(rt.logs(&id, Some(0)).await.unwrap(), "");
        assert!(matches!(
            rt.logs("nope", None).await,
            Err(RuntimeError::NotFound(_))
        ));
    }
}
