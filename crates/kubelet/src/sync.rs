//! Pod reconciliation: decide what to do so Docker matches the API server.
//!
//! [`plan`] is a pure function: it gets the pods bound to this node
//! (`GET /pods?node=me`) and the containers this kubelet manages
//! (found by label), and returns the [`Action`]s that bring them in line.
//! It never talks to Docker or the API server itself, so every rule below is
//! unit-tested with plain lists. The sync loop (next step) runs the actions.
//!
//! | Pod (API server)       | Containers (Docker)     | Action                                   |
//! |------------------------|-------------------------|------------------------------------------|
//! | `Pending`              | none                    | [`Action::Start`]                        |
//! | `Pending`              | running                 | [`Action::ReportRunning`] (re-adopt)     |
//! | `Running`              | running                 | nothing (or report the real container id)|
//! | `Pending` / `Running`  | exited                  | [`Action::ReportFailed`], never restart  |
//! | `Running`              | none                    | [`Action::ReportFailed`] ("disappeared") |
//! | `Pending`              | created/paused/...      | stop the leftover, then start fresh      |
//! | `Running`              | created/paused/...      | [`Action::Unusual`]: leave it, log it    |
//! | `Failed`               | any                     | nothing: keep the container for logs     |
//! | `Terminating`          | any / none              | [`Action::Terminate`] (stop all, signal) |
//! | not in the list        | any                     | [`Action::Stop`], no report              |
//! | any                    | 2 or more               | keep the best one, stop the extras       |
//!
//! Team rules behind these choices:
//! - The kubelet never restarts a crashed container: it reports `Failed`
//!   and the controller replaces the pod (with crash-loop backoff).
//! - A `Failed` pod's container is kept until the pod is deleted, so
//!   `mkctl logs` still works while the controller waits to replace it.
//! - A `Terminating` pod is never reported as anything but stopped.
//!
//! [`SyncLoop`] runs `plan()` every sync interval and carries the actions
//! out (see its docs).

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use common::{Pod, PodPhase, PodStatusUpdate};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{interval, MissedTickBehavior};

use crate::api_client::{ApiClient, StatusOutcome};
use crate::heartbeat::wait_for_shutdown;
use crate::runtime::{
    ContainerRuntime, ContainerState, ManagedContainer, PortMapping, RuntimeError,
};

/// Why a container is stopped without a status report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// Its pod is no longer bound to this node (deleted, or moved while this
    /// node was NotReady).
    Orphaned,
    /// Another container already runs this pod.
    Duplicate,
    /// Left over from an interrupted start (e.g. created but never started);
    /// it is replaced by a fresh container.
    Leftover,
}

/// One thing the sync loop has to do.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Pull the image if needed, create + start the container, then report
    /// `Running`. (Failures are reported as `Failed` by the sync loop.)
    Start { pod: Pod },
    /// The pod's container is running: report `Running` with its id (and
    /// its host ports in the message).
    ReportRunning {
        pod_id: String,
        container_id: String,
        ports: Vec<PortMapping>,
    },
    /// Report `Failed`. The container (if any) is left in place for logs.
    ReportFailed {
        pod_id: String,
        container_id: Option<String>,
        message: String,
    },
    /// Stop and remove a container; nothing is reported.
    Stop {
        container_id: String,
        pod_id: String,
        reason: StopReason,
    },
    /// The pod is being deleted: stop and remove all its containers (maybe
    /// none), then send the stopped signal (`Terminating`, no container id).
    Terminate {
        pod_id: String,
        container_ids: Vec<String>,
    },
    /// The pod's container is in a state the kubelet never puts it in
    /// (e.g. paused by hand). Left alone; the sync loop logs it.
    Unusual {
        pod_id: String,
        container_id: String,
        state: String,
    },
}

/// Decides what to do for every pod bound to this node and every container
/// this kubelet manages. Actions come pod by pod in the order of `pods`
/// (for one pod: stops before starts), then stops for orphaned containers.
pub fn plan(pods: &[Pod], containers: &[ManagedContainer]) -> Vec<Action> {
    // Containers per pod id; each group sorted best first.
    let mut by_pod: BTreeMap<&str, Vec<&ManagedContainer>> = BTreeMap::new();
    for container in containers {
        by_pod
            .entry(container.pod_id.as_str())
            .or_default()
            .push(container);
    }
    for group in by_pod.values_mut() {
        group.sort_by_key(|c| preference(c));
    }

    let mut actions = Vec::new();
    for pod in pods {
        let group = by_pod.remove(pod.id.as_str()).unwrap_or_default();
        plan_pod(pod, &group, &mut actions);
    }

    // Whatever is left belongs to pods that are not ours (anymore).
    for (pod_id, group) in by_pod {
        for container in group {
            actions.push(Action::Stop {
                container_id: container.container_id.clone(),
                pod_id: pod_id.to_string(),
                reason: StopReason::Orphaned,
            });
        }
    }
    actions
}

/// Sort key: running containers first, then the newest, then by id (so the
/// result never depends on Docker's listing order).
fn preference(container: &ManagedContainer) -> (bool, Reverse<i64>, &str) {
    (
        container.state != ContainerState::Running,
        Reverse(container.created),
        container.container_id.as_str(),
    )
}

fn plan_pod(pod: &Pod, containers: &[&ManagedContainer], actions: &mut Vec<Action>) {
    let pod_id = pod.id.clone();

    if pod.phase == PodPhase::Terminating {
        actions.push(Action::Terminate {
            pod_id,
            container_ids: containers.iter().map(|c| c.container_id.clone()).collect(),
        });
        return;
    }

    // One container per pod: keep the best, stop the rest.
    let (best, extras) = match containers.split_first() {
        Some((best, extras)) => (Some(*best), extras),
        None => (None, &[][..]),
    };
    for extra in extras {
        actions.push(Action::Stop {
            container_id: extra.container_id.clone(),
            pod_id: pod_id.clone(),
            reason: StopReason::Duplicate,
        });
    }

    match pod.phase {
        // Nothing to do: the controller deletes it, then the container goes
        // too (as an orphan). Until then it stays for `mkctl logs`.
        PodPhase::Failed | PodPhase::Terminating => {}

        PodPhase::Pending => match best {
            None => actions.push(Action::Start { pod: pod.clone() }),
            Some(c) => match &c.state {
                ContainerState::Running => actions.push(Action::ReportRunning {
                    pod_id,
                    container_id: c.container_id.clone(),
                    ports: c.ports.clone(),
                }),
                state @ ContainerState::Exited { .. } => actions.push(Action::ReportFailed {
                    pod_id,
                    container_id: Some(c.container_id.clone()),
                    message: failure_message(state),
                }),
                ContainerState::Other(_) => {
                    actions.push(Action::Stop {
                        container_id: c.container_id.clone(),
                        pod_id: pod_id.clone(),
                        reason: StopReason::Leftover,
                    });
                    actions.push(Action::Start { pod: pod.clone() });
                }
            },
        },

        PodPhase::Running => match best {
            None => actions.push(Action::ReportFailed {
                pod_id,
                container_id: pod.container_id.clone(),
                message: "container disappeared (removed outside the kubelet)".to_string(),
            }),
            Some(c) => match &c.state {
                // Report again only if the API server has another id (e.g.
                // after duplicates were cleaned up), so logs reach the right one.
                ContainerState::Running => {
                    if pod.container_id.as_deref() != Some(c.container_id.as_str()) {
                        actions.push(Action::ReportRunning {
                            pod_id,
                            container_id: c.container_id.clone(),
                            ports: c.ports.clone(),
                        });
                    }
                }
                state @ ContainerState::Exited { .. } => actions.push(Action::ReportFailed {
                    pod_id,
                    container_id: Some(c.container_id.clone()),
                    message: failure_message(state),
                }),
                ContainerState::Other(state) => actions.push(Action::Unusual {
                    pod_id,
                    container_id: c.container_id.clone(),
                    state: state.clone(),
                }),
            },
        },
    }
}

/// Human-readable reason for a `Failed` report, shown in `mkctl get pods`.
pub fn failure_message(state: &ContainerState) -> String {
    match state {
        ContainerState::Exited {
            exit_code,
            oom_killed: true,
            ..
        } => format!("OOMKilled: container exceeded its memory limit (exit code {exit_code})"),
        ContainerState::Exited {
            exit_code,
            error: Some(error),
            ..
        } => format!("container exited with code {exit_code}: {error}"),
        ContainerState::Exited { exit_code, .. } => {
            format!("container exited with code {exit_code}")
        }
        ContainerState::Running => "container is running".to_string(),
        ContainerState::Other(state) => format!("container is {state}"),
    }
}

impl Action {
    /// The pod this action is about.
    pub fn pod_id(&self) -> &str {
        match self {
            Action::Start { pod } => &pod.id,
            Action::ReportRunning { pod_id, .. }
            | Action::ReportFailed { pod_id, .. }
            | Action::Stop { pod_id, .. }
            | Action::Terminate { pod_id, .. }
            | Action::Unusual { pod_id, .. } => pod_id,
        }
    }
}

/// `"ports: 80->32768, 443->32769"` for the `Running` message, so
/// `mkctl get pods` shows where to reach the app. `None` without ports.
pub fn ports_message(ports: &[PortMapping]) -> Option<String> {
    if ports.is_empty() {
        return None;
    }
    let list: Vec<String> = ports
        .iter()
        .map(|p| format!("{}->{}", p.container_port, p.host_port))
        .collect();
    Some(format!("ports: {}", list.join(", ")))
}

// ---------------------------------------------------------------------------
// The sync loop
// ---------------------------------------------------------------------------

/// How long shutdown waits for starts/stops that are already in progress.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(15);

/// Runs [`plan`] every sync interval and carries out its actions.
///
/// Each tick:
/// 1. `GET /pods?node=me` and the managed containers from Docker. If either
///    fails, the tick does **nothing** (an unreachable API server must never
///    look like "no pods", which would stop every container); the outage is
///    logged once and the next tick tries again.
/// 2. `plan()`.
/// 3. The actions of each pod run in a background task, in order (so slow
///    image pulls never block other pods). A pod whose previous work is still
///    running is skipped this tick, so it is never started twice.
///
/// Every status report re-reads the pod first and is skipped if the pod is
/// now `Terminating` or gone, so a delete is never overwritten. Anything that
/// fails is logged and naturally retried: the next tick sees the same
/// difference and plans the same action again.
pub struct SyncLoop {
    worker: Worker,
    node: String,
    /// Pods with background work in progress.
    busy: Arc<Mutex<HashSet<String>>>,
    tasks: JoinSet<()>,
    api_reachable: bool,
    docker_reachable: bool,
    /// `Unusual` containers already logged (id, state): logged once, not every tick.
    unusual_logged: HashSet<(String, String)>,
}

impl SyncLoop {
    pub fn new(
        client: ApiClient,
        runtime: Arc<dyn ContainerRuntime>,
        node: impl Into<String>,
    ) -> Self {
        Self {
            worker: Worker { client, runtime },
            node: node.into(),
            busy: Arc::default(),
            tasks: JoinSet::new(),
            api_reachable: true,
            docker_reachable: true,
            unusual_logged: HashSet::new(),
        }
    }

    /// Ticks every `period` until shutdown, then lets work in progress finish
    /// (up to 15 s). Containers are left running.
    pub async fn run(mut self, period: Duration, mut shutdown: watch::Receiver<bool>) {
        let mut timer = interval(period);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = timer.tick() => self.tick().await,
                () = wait_for_shutdown(&mut shutdown) => break,
            }
        }
        if tokio::time::timeout(SHUTDOWN_WAIT, self.wait_idle())
            .await
            .is_err()
        {
            tracing::warn!("sync loop stopped with work still in progress");
        }
        tracing::info!(node = %self.node, "sync loop stopped");
    }

    /// One reconciliation pass. Returns as soon as the work is handed to
    /// background tasks; use [`SyncLoop::wait_idle`] to wait for it.
    pub async fn tick(&mut self) {
        // Forget finished tasks.
        while self.tasks.try_join_next().is_some() {}

        let pods = match self.worker.client.pods_on_node(&self.node).await {
            Ok(pods) => {
                if !self.api_reachable {
                    tracing::info!(node = %self.node, "API server reachable again; pod sync resumed");
                    self.api_reachable = true;
                }
                pods
            }
            Err(error) => {
                if self.api_reachable {
                    tracing::warn!(node = %self.node, %error, "cannot list pods; containers are left as they are until the API server answers");
                    self.api_reachable = false;
                }
                return;
            }
        };
        let containers = match self.worker.runtime.list_managed().await {
            Ok(containers) => {
                if !self.docker_reachable {
                    tracing::info!(node = %self.node, "Docker reachable again; pod sync resumed");
                    self.docker_reachable = true;
                }
                containers
            }
            Err(error) => {
                if self.docker_reachable {
                    tracing::warn!(node = %self.node, %error, "cannot list containers; retrying every sync");
                    self.docker_reachable = false;
                }
                return;
            }
        };

        // Group the actions per pod, keeping their order.
        let mut groups: Vec<(String, Vec<Action>)> = Vec::new();
        let mut unusual_now = HashSet::new();
        for action in plan(&pods, &containers) {
            if let Action::Unusual {
                pod_id,
                container_id,
                state,
            } = &action
            {
                let key = (container_id.clone(), state.clone());
                if !self.unusual_logged.contains(&key) {
                    tracing::warn!(pod = %pod_id, container_id = %short(container_id), %state, "container is in a state the kubelet never sets; leaving it alone");
                }
                unusual_now.insert(key);
                continue;
            }
            let pod_id = action.pod_id().to_string();
            match groups.iter_mut().find(|(id, _)| *id == pod_id) {
                Some((_, group)) => group.push(action),
                None => groups.push((pod_id, vec![action])),
            }
        }
        self.unusual_logged = unusual_now;

        for (pod_id, group) in groups {
            let Some(guard) = BusyGuard::claim(&self.busy, &pod_id) else {
                continue; // still working on this pod from an earlier tick
            };
            let worker = self.worker.clone();
            self.tasks.spawn(async move {
                let _guard = guard;
                for action in group {
                    worker.execute(action).await;
                }
            });
        }
    }

    /// Waits until all background work has finished.
    pub async fn wait_idle(&mut self) {
        while self.tasks.join_next().await.is_some() {}
    }
}

/// Marks a pod as busy; unmarks it when dropped (even if the task panics).
struct BusyGuard {
    busy: Arc<Mutex<HashSet<String>>>,
    pod_id: String,
}

impl BusyGuard {
    fn claim(busy: &Arc<Mutex<HashSet<String>>>, pod_id: &str) -> Option<Self> {
        lock(busy).insert(pod_id.to_string()).then(|| Self {
            busy: Arc::clone(busy),
            pod_id: pod_id.to_string(),
        })
    }
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        lock(&self.busy).remove(&self.pod_id);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// First 12 characters of a container id, like `docker ps` shows.
fn short(container_id: &str) -> &str {
    container_id.get(..12).unwrap_or(container_id)
}

/// Carries out single actions against the runtime and the API server.
#[derive(Clone)]
struct Worker {
    client: ApiClient,
    runtime: Arc<dyn ContainerRuntime>,
}

impl Worker {
    async fn execute(&self, action: Action) {
        match action {
            Action::Start { pod } => self.start(&pod).await,
            Action::ReportRunning {
                pod_id,
                container_id,
                ports,
            } => {
                tracing::info!(pod = %pod_id, container_id = %short(&container_id), "container is running");
                self.report(&pod_id, running_update(container_id, &ports))
                    .await;
            }
            Action::ReportFailed {
                pod_id,
                container_id,
                message,
            } => {
                tracing::warn!(pod = %pod_id, %message, "container failed; reporting Failed (the controller replaces the pod)");
                self.report(&pod_id, failed_update(container_id, message))
                    .await;
            }
            Action::Stop {
                container_id,
                pod_id,
                reason,
            } => {
                tracing::info!(pod = %pod_id, container_id = %short(&container_id), ?reason, "stopping container");
                if let Err(error) = self.runtime.stop_and_remove(&container_id, None).await {
                    tracing::warn!(pod = %pod_id, container_id = %short(&container_id), %error, "could not stop container; will retry");
                }
            }
            Action::Terminate {
                pod_id,
                container_ids,
            } => self.terminate(&pod_id, &container_ids).await,
            // Logged by the loop; nothing to do.
            Action::Unusual { .. } => {}
        }
    }

    /// Pull → create + start → report `Running`. An image that can't be
    /// pulled or a container that can't start is reported `Failed`; Docker
    /// itself being unavailable is just retried next tick.
    async fn start(&self, pod: &Pod) {
        tracing::info!(pod = %pod.id, image = %pod.spec.image, "starting pod");
        match self.runtime.pull_image(&pod.spec.image).await {
            Ok(()) => {}
            Err(RuntimeError::ImagePull(error)) => {
                let message = format!("ImagePullError: {error}");
                tracing::warn!(pod = %pod.id, %message, "image pull failed; reporting Failed");
                self.report(&pod.id, failed_update(None, message)).await;
                return;
            }
            Err(error) => {
                tracing::warn!(pod = %pod.id, %error, "cannot pull image; will retry");
                return;
            }
        }

        let container_id = match self.runtime.create_and_start(pod).await {
            Ok(id) => id,
            Err(RuntimeError::StartFailed(error)) => {
                let message = format!("StartError: {error}");
                tracing::warn!(pod = %pod.id, %message, "container did not start; reporting Failed");
                self.report(&pod.id, failed_update(None, message)).await;
                return;
            }
            Err(error) => {
                tracing::warn!(pod = %pod.id, %error, "cannot create container; will retry");
                return;
            }
        };

        let ports = self.ports_of(&container_id).await;
        tracing::info!(
            pod = %pod.id,
            container_id = %short(&container_id),
            ports = %ports_message(&ports).unwrap_or_default(),
            "container started"
        );
        self.report(&pod.id, running_update(container_id, &ports))
            .await;
    }

    async fn ports_of(&self, container_id: &str) -> Vec<PortMapping> {
        match self.runtime.list_managed().await {
            Ok(containers) => containers
                .into_iter()
                .find(|c| c.container_id == container_id)
                .map(|c| c.ports)
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        }
    }

    /// Stops every container of a `Terminating` pod, then confirms with the
    /// stopped signal. If any stop fails, nothing is confirmed (the pod keeps
    /// its resources) and the next tick tries again.
    async fn terminate(&self, pod_id: &str, container_ids: &[String]) {
        for id in container_ids {
            if let Err(error) = self.runtime.stop_and_remove(id, None).await {
                tracing::warn!(pod = %pod_id, container_id = %short(id), %error, "could not stop container; will retry before confirming");
                return;
            }
        }
        let stopped = PodStatusUpdate {
            phase: PodPhase::Terminating,
            container_id: None,
            message: None,
        };
        match self.client.update_pod_status(pod_id, &stopped).await {
            Ok(StatusOutcome::Updated(_)) => {
                tracing::info!(pod = %pod_id, containers = container_ids.len(), "pod stopped and deleted");
            }
            Ok(StatusOutcome::Gone) => tracing::debug!(pod = %pod_id, "pod was already deleted"),
            Ok(StatusOutcome::Rejected(reason)) => {
                tracing::warn!(pod = %pod_id, %reason, "stop confirmation rejected");
            }
            Err(error) => {
                tracing::warn!(pod = %pod_id, %error, "cannot confirm the stop; will retry");
            }
        }
    }

    /// Sends a `Running`/`Failed` report, unless the pod is now being deleted
    /// or gone (never overwrite a delete; the server would refuse it too).
    async fn report(&self, pod_id: &str, update: PodStatusUpdate) {
        match self.client.get_pod(pod_id).await {
            Ok(Some(pod)) if pod.phase == PodPhase::Terminating => {
                tracing::debug!(pod = %pod_id, "pod is being deleted; status report skipped");
                return;
            }
            Ok(None) => {
                tracing::debug!(pod = %pod_id, "pod is gone; status report skipped");
                return;
            }
            Ok(Some(_)) => {}
            Err(error) => {
                tracing::warn!(pod = %pod_id, %error, "cannot re-check pod before reporting; will retry");
                return;
            }
        }
        match self.client.update_pod_status(pod_id, &update).await {
            Ok(StatusOutcome::Updated(_)) => {
                tracing::info!(pod = %pod_id, phase = ?update.phase, "status reported");
            }
            Ok(StatusOutcome::Gone) => tracing::debug!(pod = %pod_id, "pod is gone"),
            Ok(StatusOutcome::Rejected(reason)) => {
                tracing::info!(pod = %pod_id, %reason, "status report not accepted; skipped");
            }
            Err(error) => {
                tracing::warn!(pod = %pod_id, %error, "status report failed; will retry");
            }
        }
    }
}

fn running_update(container_id: String, ports: &[PortMapping]) -> PodStatusUpdate {
    PodStatusUpdate {
        phase: PodPhase::Running,
        container_id: Some(container_id),
        message: ports_message(ports),
    }
}

fn failed_update(container_id: Option<String>, message: String) -> PodStatusUpdate {
    PodStatusUpdate {
        phase: PodPhase::Failed,
        container_id,
        message: Some(message),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use common::{PodSpec, Resources};

    use super::*;

    fn pod(id: &str, phase: PodPhase, container_id: Option<&str>) -> Pod {
        Pod {
            id: id.to_string(),
            deployment: Some("web".to_string()),
            spec: PodSpec {
                image: "nginx:1.27".to_string(),
                resources: Resources::new(250, 128),
                ports: vec![80],
                env: BTreeMap::new(),
            },
            node: Some("worker-1".to_string()),
            phase,
            container_id: container_id.map(str::to_string),
            message: None,
            created_at: 0,
        }
    }

    fn container(id: &str, pod_id: &str, state: ContainerState, created: i64) -> ManagedContainer {
        ManagedContainer {
            container_id: id.to_string(),
            pod_id: pod_id.to_string(),
            state,
            created,
            ports: Vec::new(),
        }
    }

    fn running(id: &str, pod_id: &str) -> ManagedContainer {
        container(id, pod_id, ContainerState::Running, 100)
    }

    fn exited(code: i64, oom: bool) -> ContainerState {
        ContainerState::Exited {
            exit_code: code,
            oom_killed: oom,
            error: None,
        }
    }

    #[test]
    fn nothing_to_do_for_nothing() {
        assert!(plan(&[], &[]).is_empty());
    }

    #[test]
    fn pending_pod_without_container_is_started() {
        let p = pod("web-1", PodPhase::Pending, None);
        assert_eq!(
            plan(std::slice::from_ref(&p), &[]),
            vec![Action::Start { pod: p }]
        );
    }

    #[test]
    fn pending_pod_with_running_container_is_adopted() {
        // E.g. the kubelet restarted after creating it but before reporting.
        let p = pod("web-1", PodPhase::Pending, None);
        let mut c = running("c1", "web-1");
        c.ports = vec![PortMapping {
            container_port: 80,
            host_port: 32768,
        }];
        assert_eq!(
            plan(&[p], &[c.clone()]),
            vec![Action::ReportRunning {
                pod_id: "web-1".into(),
                container_id: "c1".into(),
                ports: c.ports,
            }]
        );
    }

    #[test]
    fn running_pod_with_its_running_container_needs_nothing() {
        let p = pod("web-1", PodPhase::Running, Some("c1"));
        assert!(plan(&[p], &[running("c1", "web-1")]).is_empty());
    }

    #[test]
    fn running_pod_with_another_container_id_reports_the_real_one() {
        let p = pod("web-1", PodPhase::Running, Some("old"));
        assert_eq!(
            plan(&[p], &[running("c2", "web-1")]),
            vec![Action::ReportRunning {
                pod_id: "web-1".into(),
                container_id: "c2".into(),
                ports: vec![],
            }]
        );
    }

    #[test]
    fn exited_container_is_reported_failed_and_never_restarted() {
        for phase in [PodPhase::Pending, PodPhase::Running] {
            let p = pod("web-1", phase, Some("c1"));
            let actions = plan(&[p], &[container("c1", "web-1", exited(3, false), 100)]);
            assert_eq!(
                actions,
                vec![Action::ReportFailed {
                    pod_id: "web-1".into(),
                    container_id: Some("c1".into()),
                    message: "container exited with code 3".into(),
                }],
                "{phase:?}"
            );
            assert!(!actions.iter().any(|a| matches!(a, Action::Start { .. })));
        }
    }

    #[test]
    fn oom_killed_container_says_so() {
        let p = pod("web-1", PodPhase::Running, Some("c1"));
        let actions = plan(&[p], &[container("c1", "web-1", exited(137, true), 100)]);
        let [Action::ReportFailed { message, .. }] = actions.as_slice() else {
            panic!("{actions:?}");
        };
        assert!(message.starts_with("OOMKilled"), "{message}");
        assert!(message.contains("137"), "{message}");
    }

    #[test]
    fn running_pod_whose_container_vanished_is_failed() {
        let p = pod("web-1", PodPhase::Running, Some("c1"));
        let actions = plan(&[p], &[]);
        let [Action::ReportFailed {
            pod_id,
            container_id,
            message,
        }] = actions.as_slice()
        else {
            panic!("{actions:?}");
        };
        assert_eq!(pod_id, "web-1");
        assert_eq!(container_id.as_deref(), Some("c1"));
        assert!(message.contains("disappeared"), "{message}");
    }

    #[test]
    fn failed_pod_keeps_its_container_for_logs() {
        let p = pod("web-1", PodPhase::Failed, Some("c1"));
        let c = container("c1", "web-1", exited(1, false), 100);
        assert!(plan(std::slice::from_ref(&p), &[c]).is_empty());
        assert!(plan(&[p], &[]).is_empty());
    }

    #[test]
    fn terminating_pod_stops_all_its_containers_then_signals() {
        let p = pod("web-1", PodPhase::Terminating, Some("c1"));
        let containers = [
            running("c1", "web-1"),
            container("c0", "web-1", exited(0, false), 50),
        ];
        assert_eq!(
            plan(&[p], &containers),
            vec![Action::Terminate {
                pod_id: "web-1".into(),
                container_ids: vec!["c1".into(), "c0".into()],
            }]
        );
    }

    #[test]
    fn terminating_pod_without_container_only_signals() {
        // E.g. its image never pulled.
        let p = pod("web-1", PodPhase::Terminating, None);
        assert_eq!(
            plan(&[p], &[]),
            vec![Action::Terminate {
                pod_id: "web-1".into(),
                container_ids: vec![]
            }]
        );
    }

    #[test]
    fn container_whose_pod_is_gone_is_stopped_without_a_report() {
        // Deleted, or rescheduled elsewhere while this node was NotReady.
        assert_eq!(
            plan(&[], &[running("c9", "old-pod")]),
            vec![Action::Stop {
                container_id: "c9".into(),
                pod_id: "old-pod".into(),
                reason: StopReason::Orphaned,
            }]
        );
    }

    #[test]
    fn duplicates_keep_a_running_one_then_the_newest() {
        let p = pod("web-1", PodPhase::Running, Some("new-running"));
        let containers = [
            container("old-running", "web-1", ContainerState::Running, 100),
            container("newest-exited", "web-1", exited(1, false), 300),
            container("new-running", "web-1", ContainerState::Running, 200),
        ];
        let actions = plan(&[p], &containers);
        assert_eq!(
            actions,
            vec![
                Action::Stop {
                    container_id: "old-running".into(),
                    pod_id: "web-1".into(),
                    reason: StopReason::Duplicate,
                },
                Action::Stop {
                    container_id: "newest-exited".into(),
                    pod_id: "web-1".into(),
                    reason: StopReason::Duplicate,
                },
            ]
        );
    }

    #[test]
    fn pending_pod_with_a_leftover_container_gets_a_fresh_one() {
        let p = pod("web-1", PodPhase::Pending, None);
        let leftover = container("c1", "web-1", ContainerState::Other("created".into()), 100);
        assert_eq!(
            plan(std::slice::from_ref(&p), &[leftover]),
            vec![
                Action::Stop {
                    container_id: "c1".into(),
                    pod_id: "web-1".into(),
                    reason: StopReason::Leftover,
                },
                Action::Start { pod: p },
            ]
        );
    }

    #[test]
    fn running_pod_with_a_paused_container_is_left_alone() {
        let p = pod("web-1", PodPhase::Running, Some("c1"));
        let paused = container("c1", "web-1", ContainerState::Other("paused".into()), 100);
        assert_eq!(
            plan(&[p], &[paused]),
            vec![Action::Unusual {
                pod_id: "web-1".into(),
                container_id: "c1".into(),
                state: "paused".into(),
            }]
        );
    }

    #[test]
    fn several_pods_are_decided_independently() {
        let pods = [
            pod("a", PodPhase::Pending, None),
            pod("b", PodPhase::Running, Some("cb")),
            pod("c", PodPhase::Terminating, Some("cc")),
            pod("d", PodPhase::Failed, Some("cd")),
        ];
        let containers = [
            running("cb", "b"),
            running("cc", "c"),
            container("cd", "d", exited(2, false), 100),
            running("cz", "zombie"),
        ];
        assert_eq!(
            plan(&pods, &containers),
            vec![
                Action::Start {
                    pod: pods[0].clone()
                },
                Action::Terminate {
                    pod_id: "c".into(),
                    container_ids: vec!["cc".into()]
                },
                Action::Stop {
                    container_id: "cz".into(),
                    pod_id: "zombie".into(),
                    reason: StopReason::Orphaned,
                },
            ]
        );
    }

    #[test]
    fn listing_order_does_not_change_the_plan() {
        let p = pod("web-1", PodPhase::Running, Some("c2"));
        let mut containers = vec![
            container("c1", "web-1", ContainerState::Running, 100),
            container("c2", "web-1", ContainerState::Running, 200),
            running("x", "orphan"),
        ];
        let first = plan(std::slice::from_ref(&p), &containers);
        containers.reverse();
        assert_eq!(plan(&[p], &containers), first);
    }

    #[test]
    fn terminating_pods_are_never_reported_running_or_failed() {
        // Every container situation a Terminating pod can be in.
        let situations: Vec<Vec<ManagedContainer>> = vec![
            vec![],
            vec![running("c1", "web-1")],
            vec![container("c1", "web-1", exited(1, false), 1)],
            vec![container("c1", "web-1", exited(137, true), 1)],
            vec![container(
                "c1",
                "web-1",
                ContainerState::Other("created".into()),
                1,
            )],
            vec![running("c1", "web-1"), running("c2", "web-1")],
        ];
        for containers in situations {
            for container_id in [None, Some("c1"), Some("other")] {
                let p = pod("web-1", PodPhase::Terminating, container_id);
                let actions = plan(&[p], &containers);
                assert!(
                    actions
                        .iter()
                        .all(|a| matches!(a, Action::Terminate { .. })),
                    "{containers:?} -> {actions:?}"
                );
                assert_eq!(actions.len(), 1);
            }
        }
    }

    #[test]
    fn failure_messages() {
        assert_eq!(
            failure_message(&exited(1, false)),
            "container exited with code 1"
        );
        assert_eq!(
            failure_message(&ContainerState::Exited {
                exit_code: 127,
                oom_killed: false,
                error: Some("exec: not found".into()),
            }),
            "container exited with code 127: exec: not found"
        );
        assert!(failure_message(&exited(137, true)).starts_with("OOMKilled"));
    }
}
