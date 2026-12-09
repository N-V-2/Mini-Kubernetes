//! Controller manager: keeps each deployment's pod count at its `replicas`.
//!
//! `reconcile` is a pure function: it looks at a snapshot of deployments,
//! pods and nodes and returns the actions needed to fix any differences.
//! `main.rs` fetches the snapshot from the API server and carries out the
//! actions, so all decisions here can be unit-tested without a cluster.
//!
//! The controller never sets a pod's phase itself. It only:
//! - creates pods (`POST /pods`) when a deployment has too few, and
//! - deletes pods (`DELETE /pods/{id}`) that are lost or no longer wanted.
//!
//! The API server decides whether a delete removes the record right away
//! (unscheduled, `Failed`, or node `NotReady`/unknown) or marks the pod
//! `Terminating` so the kubelet can stop its container first.
//!
//! Crashed (`Failed`) pods are replaced with a growing delay when they keep
//! crashing (see `backoff.rs`). While a deployment waits, its crashed pods
//! are kept, so `mkctl get pods` shows them and `mkctl logs` still works.

use crate::backoff::CrashBackoff;
use common::{Deployment, Node, NodeStatus, Pod, PodPhase, PodSpec, Timestamp};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

/// One change the controller wants the API server to make.
#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    /// `POST /pods` with this deployment and spec.
    CreatePod { deployment: String, spec: PodSpec },
    /// `DELETE /pods/{id}`.
    DeletePod { id: String, reason: DeleteReason },
    /// Nothing to send: `deployment` has `crashed` pods that keep failing,
    /// so they are kept and replaced in `retry_in_ms` (only logged).
    BackOff {
        deployment: String,
        crashed: usize,
        retry_in_ms: u64,
    },
}

/// Why a pod is being deleted (logged, and checked by the tests).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteReason {
    /// The container exited or could not start.
    Failed,
    /// The pod's node is `NotReady` or no longer registered.
    NodeLost,
    /// The pod's deployment no longer exists.
    Orphaned,
    /// The deployment has more active pods than `replicas`.
    ScaleDown,
}

/// Compares desired state (deployments) with actual state (pods, nodes) and
/// returns the actions that bring them back in line.
///
/// `backoff` remembers each deployment's crashes between ticks: it is read to
/// decide whether crashed pods may be replaced at `now`, and updated when
/// they are.
pub fn reconcile(
    deployments: &[Deployment],
    pods: &[Pod],
    nodes: &[Node],
    backoff: &mut CrashBackoff,
    now: Timestamp,
) -> Vec<Action> {
    let ready_nodes: HashSet<&str> = nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Ready)
        .map(|n| n.name.as_str())
        .collect();
    let deployment_names: HashSet<&str> = deployments.iter().map(|d| d.name.as_str()).collect();
    backoff.forget_old(&deployment_names, now);

    let mut actions = Vec::new();
    // Pods that count toward their deployment's replicas, grouped by owner.
    let mut healthy: HashMap<&str, Vec<&Pod>> = HashMap::new();
    // Crashed pods, grouped by owner; handled per deployment below.
    let mut crashed: HashMap<&str, Vec<&Pod>> = HashMap::new();

    for pod in pods {
        if pod.phase == PodPhase::Terminating {
            // Already on its way out, so it never counts toward replicas.
            // Normally the kubelet stops the container and the API server
            // then removes the record. If the node is gone, no kubelet will
            // ever confirm, so the pod would be stuck holding its node's
            // resources. Deleting it again makes the API server remove it now.
            if on_lost_node(pod, &ready_nodes) {
                actions.push(Action::DeletePod {
                    id: pod.id.clone(),
                    reason: DeleteReason::NodeLost,
                });
            }
            continue;
        }
        // Pods created without a deployment are not ours to manage.
        let Some(owner) = pod.deployment.as_deref() else {
            continue;
        };
        match lost_reason(pod, owner, &deployment_names, &ready_nodes) {
            Some(DeleteReason::Failed) => crashed.entry(owner).or_default().push(pod),
            Some(reason) => actions.push(Action::DeletePod {
                id: pod.id.clone(),
                reason,
            }),
            None => healthy.entry(owner).or_default().push(pod),
        }
    }

    for deployment in deployments {
        let name = deployment.name.as_str();
        let mut current = healthy.remove(name).unwrap_or_default();
        let desired = deployment.replicas as usize;

        // Crashed pods: replace them now, or keep them while backing off.
        // A kept pod still holds its replica's place, so no new pod is
        // created for it yet.
        let mut kept: Vec<&Pod> = Vec::new();
        let mut wait = 0;
        let crashed_pods = crashed.remove(name).unwrap_or_default();
        if !crashed_pods.is_empty() {
            wait = backoff.wait_ms(name, now);
            if wait == 0 {
                for pod in &crashed_pods {
                    actions.push(Action::DeletePod {
                        id: pod.id.clone(),
                        reason: DeleteReason::Failed,
                    });
                }
                // All of this tick's crashes count as one replacement.
                backoff.record_restart(name, now);
            } else {
                kept = crashed_pods;
                kept.sort_by_key(|p| p.id.as_str()); // deterministic order
            }
        }

        let total = current.len() + kept.len();
        if total < desired {
            // Too few: create the missing pods. The scheduler places them.
            for _ in total..desired {
                actions.push(Action::CreatePod {
                    deployment: deployment.name.clone(),
                    spec: deployment.template.clone(),
                });
            }
        } else if total > desired {
            // Too many: delete the least useful pods first. A crashed pod
            // that is only being kept for its backoff is the least useful
            // of all, so it goes before any healthy pod (like Kubernetes).
            let mut excess = total - desired;
            let broken = excess.min(kept.len());
            for pod in kept.drain(..broken) {
                actions.push(Action::DeletePod {
                    id: pod.id.clone(),
                    reason: DeleteReason::ScaleDown,
                });
            }
            excess -= broken;

            current.sort_by_key(|p| scale_down_priority(p));
            for pod in current.into_iter().take(excess) {
                actions.push(Action::DeletePod {
                    id: pod.id.clone(),
                    reason: DeleteReason::ScaleDown,
                });
            }
        }

        // Crashed pods still kept after scale-down wait for their backoff.
        if !kept.is_empty() {
            actions.push(Action::BackOff {
                deployment: name.to_string(),
                crashed: kept.len(),
                retry_in_ms: wait,
            });
        }
    }

    actions
}

/// Why an active (non-`Terminating`) pod must be replaced, or `None` if it
/// is healthy and counts toward its deployment's replicas.
fn lost_reason(
    pod: &Pod,
    owner: &str,
    deployment_names: &HashSet<&str>,
    ready_nodes: &HashSet<&str>,
) -> Option<DeleteReason> {
    if !deployment_names.contains(owner) {
        return Some(DeleteReason::Orphaned);
    }
    if pod.phase == PodPhase::Failed {
        return Some(DeleteReason::Failed);
    }
    if on_lost_node(pod, ready_nodes) {
        return Some(DeleteReason::NodeLost);
    }
    None
}

/// True if the pod is bound to a node that is `NotReady` or not registered.
/// Unscheduled pods are not on any node, so they are never "lost".
fn on_lost_node(pod: &Pod, ready_nodes: &HashSet<&str>) -> bool {
    matches!(pod.node.as_deref(), Some(node) if !ready_nodes.contains(node))
}

/// Sort key for scale-down: pods that sort first are deleted first.
/// Unscheduled before scheduled, Pending before Running, newest before
/// oldest, and the id as a final tie-break so the order is deterministic.
fn scale_down_priority(pod: &Pod) -> (bool, bool, Reverse<u64>, &str) {
    (
        pod.is_scheduled(),
        pod.phase == PodPhase::Running,
        Reverse(pod.created_at),
        pod.id.as_str(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{deployment, node, pod};

    fn running_on(id: &str, deployment: &str, node: &str, created_at: u64) -> Pod {
        let mut p = pod(id, Some(deployment), 250, 128);
        p.node = Some(node.into());
        p.phase = PodPhase::Running;
        p.created_at = created_at;
        p
    }

    fn creates(actions: &[Action]) -> usize {
        actions
            .iter()
            .filter(|a| matches!(a, Action::CreatePod { .. }))
            .count()
    }

    fn deletes(actions: &[Action]) -> Vec<(&str, DeleteReason)> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::DeletePod { id, reason } => Some((id.as_str(), *reason)),
                _ => None,
            })
            .collect()
    }

    fn three_nodes() -> Vec<Node> {
        vec![
            node("worker-1", 1000, 1024),
            node("worker-2", 1000, 1024),
            node("worker-3", 1000, 1024),
        ]
    }

    /// `reconcile` with no crash history, at time 0.
    fn fresh(deployments: &[Deployment], pods: &[Pod], nodes: &[Node]) -> Vec<Action> {
        reconcile(deployments, pods, nodes, &mut CrashBackoff::default(), 0)
    }

    fn crashed_on(id: &str, deployment: &str, node: &str) -> Pod {
        let mut p = running_on(id, deployment, node, 1);
        p.phase = PodPhase::Failed;
        p
    }

    fn backoffs(actions: &[Action]) -> Vec<(&str, usize, u64)> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::BackOff {
                    deployment,
                    crashed,
                    retry_in_ms,
                } => Some((deployment.as_str(), *crashed, *retry_in_ms)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn new_deployment_creates_all_replicas() {
        let actions = fresh(&[deployment("web", 3)], &[], &three_nodes());
        assert_eq!(creates(&actions), 3);
        assert!(deletes(&actions).is_empty());
        assert_eq!(
            actions[0],
            Action::CreatePod {
                deployment: "web".into(),
                spec: deployment("web", 3).template,
            }
        );
    }

    #[test]
    fn matching_count_does_nothing() {
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            running_on("web-2", "web", "worker-2", 2),
        ];
        assert!(fresh(&[deployment("web", 2)], &pods, &three_nodes()).is_empty());
    }

    #[test]
    fn pending_pods_count_toward_replicas() {
        let pods = vec![pod("web-1", Some("web"), 250, 128)];
        assert!(fresh(&[deployment("web", 1)], &pods, &three_nodes()).is_empty());
    }

    #[test]
    fn scale_up_creates_the_difference() {
        let pods = vec![running_on("web-1", "web", "worker-1", 1)];
        let actions = fresh(&[deployment("web", 4)], &pods, &three_nodes());
        assert_eq!(creates(&actions), 3);
    }

    #[test]
    fn scale_down_removes_newest_running_pods() {
        let pods = vec![
            running_on("web-old", "web", "worker-1", 100),
            running_on("web-mid", "web", "worker-2", 200),
            running_on("web-new", "web", "worker-3", 300),
        ];
        let actions = fresh(&[deployment("web", 1)], &pods, &three_nodes());
        assert_eq!(
            deletes(&actions),
            vec![
                ("web-new", DeleteReason::ScaleDown),
                ("web-mid", DeleteReason::ScaleDown)
            ]
        );
        assert_eq!(creates(&actions), 0);
    }

    #[test]
    fn scale_down_removes_unscheduled_pods_first() {
        let pods = vec![
            running_on("web-1", "web", "worker-1", 100),
            pod("web-2", Some("web"), 250, 128), // unscheduled
        ];
        let actions = fresh(&[deployment("web", 1)], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("web-2", DeleteReason::ScaleDown)]);
    }

    #[test]
    fn failed_pod_is_deleted_and_replaced() {
        let mut crashed = running_on("web-1", "web", "worker-1", 1);
        crashed.phase = PodPhase::Failed;
        let pods = vec![crashed, running_on("web-2", "web", "worker-2", 2)];
        let actions = fresh(&[deployment("web", 2)], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::Failed)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn pods_on_a_dead_node_are_replaced() {
        let mut nodes = three_nodes();
        nodes[1].status = NodeStatus::NotReady; // worker-2 is down
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            running_on("web-2", "web", "worker-2", 2),
            running_on("web-3", "web", "worker-3", 3),
        ];
        let actions = fresh(&[deployment("web", 3)], &pods, &nodes);
        assert_eq!(deletes(&actions), vec![("web-2", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn pods_on_an_unregistered_node_are_replaced() {
        let pods = vec![running_on("web-1", "web", "worker-9", 1)];
        let actions = fresh(&[deployment("web", 1)], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn pods_of_a_deleted_deployment_are_removed() {
        let pods = vec![running_on("old-1", "old", "worker-1", 1)];
        let actions = fresh(&[], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("old-1", DeleteReason::Orphaned)]);
    }

    #[test]
    fn terminating_pods_are_ignored_and_not_counted() {
        let mut leaving = running_on("web-1", "web", "worker-1", 1);
        leaving.phase = PodPhase::Terminating;
        let actions = fresh(&[deployment("web", 1)], &[leaving], &three_nodes());
        assert!(deletes(&actions).is_empty());
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn terminating_pod_on_a_dead_node_is_deleted_again() {
        // No kubelet will confirm the stop, so the controller asks the API
        // server to remove it; it still does not count toward replicas.
        let mut nodes = three_nodes();
        nodes[0].status = NodeStatus::NotReady;
        let mut stuck = running_on("web-1", "web", "worker-1", 1);
        stuck.phase = PodPhase::Terminating;
        let actions = fresh(&[deployment("web", 1)], &[stuck], &nodes);
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn terminating_pod_on_an_unregistered_node_is_deleted_again() {
        let mut stuck = running_on("web-1", "web", "worker-9", 1);
        stuck.phase = PodPhase::Terminating;
        let actions = fresh(&[deployment("web", 0)], &[stuck], &three_nodes());
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::NodeLost)]);
    }

    #[test]
    fn terminating_pod_of_a_deleted_deployment_on_a_dead_node_is_deleted() {
        // After `mkctl delete`, the deployment is gone and its pods are
        // Terminating. If their node then dies they must still be cleaned up.
        let mut nodes = three_nodes();
        nodes[2].status = NodeStatus::NotReady;
        let mut stuck = running_on("old-1", "old", "worker-3", 1);
        stuck.phase = PodPhase::Terminating;
        let actions = fresh(&[], &[stuck], &nodes);
        assert_eq!(deletes(&actions), vec![("old-1", DeleteReason::NodeLost)]);
    }

    #[test]
    fn pods_without_a_deployment_are_left_alone() {
        let standalone = pod("debug-1", None, 250, 128);
        assert!(fresh(&[], &[standalone], &three_nodes()).is_empty());
    }

    #[test]
    fn each_deployment_is_handled_separately() {
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            running_on("api-1", "api", "worker-2", 1),
            running_on("api-2", "api", "worker-3", 2),
        ];
        let actions = fresh(
            &[deployment("web", 2), deployment("api", 1)],
            &pods,
            &three_nodes(),
        );
        assert_eq!(creates(&actions), 1);
        assert_eq!(deletes(&actions), vec![("api-2", DeleteReason::ScaleDown)]);
    }

    // --- Crash-loop backoff ------------------------------------------------

    #[test]
    fn first_crash_is_replaced_immediately() {
        let mut backoff = CrashBackoff::default();
        let pods = vec![
            crashed_on("web-1", "web", "worker-1"),
            running_on("web-2", "web", "worker-2", 2),
        ];
        let actions = reconcile(
            &[deployment("web", 2)],
            &pods,
            &three_nodes(),
            &mut backoff,
            0,
        );
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::Failed)]);
        assert_eq!(creates(&actions), 1);
        assert_eq!(backoff.restarts("web", 0), 1);
    }

    #[test]
    fn repeated_crash_is_kept_and_not_replaced_until_the_wait_is_over() {
        let mut backoff = CrashBackoff::default();
        let nodes = three_nodes();
        let web = [deployment("web", 1)];

        // t=0: first crash, replaced at once.
        let first = vec![crashed_on("web-1", "web", "worker-1")];
        reconcile(&web, &first, &nodes, &mut backoff, 0);

        // t=2s: the replacement crashed too, replaced at once (2nd replacement),
        // which starts a 5 s wait.
        let second = vec![crashed_on("web-2", "web", "worker-2")];
        let actions = reconcile(&web, &second, &nodes, &mut backoff, 2_000);
        assert_eq!(deletes(&actions), vec![("web-2", DeleteReason::Failed)]);

        // t=4s: third crash, inside the wait: keep it, create nothing.
        let third = vec![crashed_on("web-3", "web", "worker-3")];
        let actions = reconcile(&web, &third, &nodes, &mut backoff, 4_000);
        assert!(deletes(&actions).is_empty());
        assert_eq!(creates(&actions), 0);
        assert_eq!(backoffs(&actions), vec![("web", 1, 3_000)]);

        // t=7s: wait over: delete and replace it; next wait is 10 s.
        let actions = reconcile(&web, &third, &nodes, &mut backoff, 7_000);
        assert_eq!(deletes(&actions), vec![("web-3", DeleteReason::Failed)]);
        assert_eq!(creates(&actions), 1);
        assert_eq!(backoff.wait_ms("web", 7_000), 10_000);
    }

    #[test]
    fn all_replicas_crashing_together_count_as_one_replacement() {
        let mut backoff = CrashBackoff::default();
        let pods = vec![
            crashed_on("web-1", "web", "worker-1"),
            crashed_on("web-2", "web", "worker-2"),
            crashed_on("web-3", "web", "worker-3"),
        ];
        let actions = reconcile(
            &[deployment("web", 3)],
            &pods,
            &three_nodes(),
            &mut backoff,
            0,
        );
        assert_eq!(deletes(&actions).len(), 3);
        assert_eq!(creates(&actions), 3);
        assert_eq!(backoff.restarts("web", 0), 1);
    }

    #[test]
    fn scale_up_is_not_delayed_by_a_backoff() {
        // web wants 3: one Running, one crashed pod kept during the wait.
        // The kept pod holds one place, so only one new pod is created.
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0); // now waiting 5 s
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            crashed_on("web-2", "web", "worker-2"),
        ];
        let actions = reconcile(
            &[deployment("web", 3)],
            &pods,
            &three_nodes(),
            &mut backoff,
            1_000,
        );
        assert!(deletes(&actions).is_empty());
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn lost_node_replacement_is_not_delayed_by_a_backoff() {
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0); // waiting
        let mut nodes = three_nodes();
        nodes[0].status = NodeStatus::NotReady;
        let pods = vec![running_on("web-1", "web", "worker-1", 1)];
        let actions = reconcile(&[deployment("web", 1)], &pods, &nodes, &mut backoff, 1_000);
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn crashed_pods_of_a_deleted_deployment_are_removed_right_away() {
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0); // waiting
        let pods = vec![crashed_on("web-1", "web", "worker-1")];
        let actions = reconcile(&[], &pods, &three_nodes(), &mut backoff, 1_000);
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::Orphaned)]);
        assert_eq!(backoff.restarts("web", 1_000), 0); // forgotten
    }

    #[test]
    fn one_deployment_backing_off_does_not_delay_another() {
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0); // web waiting
        let pods = vec![
            crashed_on("web-1", "web", "worker-1"),
            crashed_on("api-1", "api", "worker-2"),
        ];
        let actions = reconcile(
            &[deployment("web", 1), deployment("api", 1)],
            &pods,
            &three_nodes(),
            &mut backoff,
            1_000,
        );
        assert_eq!(deletes(&actions), vec![("api-1", DeleteReason::Failed)]);
        assert_eq!(creates(&actions), 1);
        assert_eq!(backoffs(&actions), vec![("web", 1, 4_000)]);
    }

    #[test]
    fn scaling_down_while_backing_off_removes_crashed_pods_first() {
        // replicas 1: two Running and one crashed pod kept for its backoff.
        // Two pods are extra: the crashed one goes first, then the newest
        // Running one.
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0);
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            running_on("web-2", "web", "worker-2", 2),
            crashed_on("web-3", "web", "worker-3"),
        ];
        let actions = reconcile(
            &[deployment("web", 1)],
            &pods,
            &three_nodes(),
            &mut backoff,
            1_000,
        );
        assert_eq!(
            deletes(&actions),
            vec![
                ("web-3", DeleteReason::ScaleDown),
                ("web-2", DeleteReason::ScaleDown)
            ]
        );
        assert_eq!(creates(&actions), 0);
        assert!(backoffs(&actions).is_empty());
    }

    #[test]
    fn scaling_down_by_the_crashed_count_keeps_every_healthy_pod() {
        // replicas 3 -> 2 with two Running and one crashed pod kept:
        // only the crashed pod is removed.
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0);
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            running_on("web-2", "web", "worker-2", 2),
            crashed_on("web-3", "web", "worker-3"),
        ];
        let actions = reconcile(
            &[deployment("web", 2)],
            &pods,
            &three_nodes(),
            &mut backoff,
            1_000,
        );
        assert_eq!(deletes(&actions), vec![("web-3", DeleteReason::ScaleDown)]);
        assert_eq!(creates(&actions), 0);
        assert!(backoffs(&actions).is_empty());
    }

    #[test]
    fn crashed_pods_not_needed_for_scale_down_keep_waiting() {
        // replicas 3 -> 2 with one Running and two crashed pods kept: one
        // crashed pod is removed, the other keeps waiting for its backoff.
        let mut backoff = CrashBackoff::default();
        backoff.record_restart("web", 0);
        backoff.record_restart("web", 0);
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            crashed_on("web-2", "web", "worker-2"),
            crashed_on("web-3", "web", "worker-3"),
        ];
        let actions = reconcile(
            &[deployment("web", 2)],
            &pods,
            &three_nodes(),
            &mut backoff,
            1_000,
        );
        assert_eq!(deletes(&actions), vec![("web-2", DeleteReason::ScaleDown)]);
        assert_eq!(creates(&actions), 0);
        assert_eq!(backoffs(&actions), vec![("web", 1, 4_000)]);
    }
}
