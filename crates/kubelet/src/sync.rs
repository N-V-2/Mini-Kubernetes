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

use std::cmp::Reverse;
use std::collections::BTreeMap;

use common::{Pod, PodPhase};

use crate::runtime::{ContainerState, ManagedContainer};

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
    /// The pod's container is running: report `Running` with its id.
    ReportRunning {
        pod_id: String,
        container_id: String,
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
        assert_eq!(
            plan(&[p], &[running("c1", "web-1")]),
            vec![Action::ReportRunning {
                pod_id: "web-1".into(),
                container_id: "c1".into()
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
                container_id: "c2".into()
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
