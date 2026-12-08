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

use common::{Deployment, Node, NodeStatus, Pod, PodPhase, PodSpec};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

/// One change the controller wants the API server to make.
#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    /// `POST /pods` with this deployment and spec.
    CreatePod { deployment: String, spec: PodSpec },
    /// `DELETE /pods/{id}`.
    DeletePod { id: String, reason: DeleteReason },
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
pub fn reconcile(deployments: &[Deployment], pods: &[Pod], nodes: &[Node]) -> Vec<Action> {
    let ready_nodes: HashSet<&str> = nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Ready)
        .map(|n| n.name.as_str())
        .collect();
    let deployment_names: HashSet<&str> = deployments.iter().map(|d| d.name.as_str()).collect();

    let mut actions = Vec::new();
    // Pods that count toward their deployment's replicas, grouped by owner.
    let mut healthy: HashMap<&str, Vec<&Pod>> = HashMap::new();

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
            Some(reason) => actions.push(Action::DeletePod {
                id: pod.id.clone(),
                reason,
            }),
            None => healthy.entry(owner).or_default().push(pod),
        }
    }

    for deployment in deployments {
        let mut current = healthy.remove(deployment.name.as_str()).unwrap_or_default();
        let desired = deployment.replicas as usize;

        if current.len() < desired {
            // Too few: create the missing pods. The scheduler places them.
            for _ in current.len()..desired {
                actions.push(Action::CreatePod {
                    deployment: deployment.name.clone(),
                    spec: deployment.template.clone(),
                });
            }
        } else if current.len() > desired {
            // Too many: delete the least useful pods first.
            let excess = current.len() - desired;
            current.sort_by_key(|p| scale_down_priority(p));
            for pod in current.into_iter().take(excess) {
                actions.push(Action::DeletePod {
                    id: pod.id.clone(),
                    reason: DeleteReason::ScaleDown,
                });
            }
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

    #[test]
    fn new_deployment_creates_all_replicas() {
        let actions = reconcile(&[deployment("web", 3)], &[], &three_nodes());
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
        assert!(reconcile(&[deployment("web", 2)], &pods, &three_nodes()).is_empty());
    }

    #[test]
    fn pending_pods_count_toward_replicas() {
        let pods = vec![pod("web-1", Some("web"), 250, 128)];
        assert!(reconcile(&[deployment("web", 1)], &pods, &three_nodes()).is_empty());
    }

    #[test]
    fn scale_up_creates_the_difference() {
        let pods = vec![running_on("web-1", "web", "worker-1", 1)];
        let actions = reconcile(&[deployment("web", 4)], &pods, &three_nodes());
        assert_eq!(creates(&actions), 3);
    }

    #[test]
    fn scale_down_removes_newest_running_pods() {
        let pods = vec![
            running_on("web-old", "web", "worker-1", 100),
            running_on("web-mid", "web", "worker-2", 200),
            running_on("web-new", "web", "worker-3", 300),
        ];
        let actions = reconcile(&[deployment("web", 1)], &pods, &three_nodes());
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
        let actions = reconcile(&[deployment("web", 1)], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("web-2", DeleteReason::ScaleDown)]);
    }

    #[test]
    fn failed_pod_is_deleted_and_replaced() {
        let mut crashed = running_on("web-1", "web", "worker-1", 1);
        crashed.phase = PodPhase::Failed;
        let pods = vec![crashed, running_on("web-2", "web", "worker-2", 2)];
        let actions = reconcile(&[deployment("web", 2)], &pods, &three_nodes());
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
        let actions = reconcile(&[deployment("web", 3)], &pods, &nodes);
        assert_eq!(deletes(&actions), vec![("web-2", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn pods_on_an_unregistered_node_are_replaced() {
        let pods = vec![running_on("web-1", "web", "worker-9", 1)];
        let actions = reconcile(&[deployment("web", 1)], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn pods_of_a_deleted_deployment_are_removed() {
        let pods = vec![running_on("old-1", "old", "worker-1", 1)];
        let actions = reconcile(&[], &pods, &three_nodes());
        assert_eq!(deletes(&actions), vec![("old-1", DeleteReason::Orphaned)]);
    }

    #[test]
    fn terminating_pods_are_ignored_and_not_counted() {
        let mut leaving = running_on("web-1", "web", "worker-1", 1);
        leaving.phase = PodPhase::Terminating;
        let actions = reconcile(&[deployment("web", 1)], &[leaving], &three_nodes());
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
        let actions = reconcile(&[deployment("web", 1)], &[stuck], &nodes);
        assert_eq!(deletes(&actions), vec![("web-1", DeleteReason::NodeLost)]);
        assert_eq!(creates(&actions), 1);
    }

    #[test]
    fn terminating_pod_on_an_unregistered_node_is_deleted_again() {
        let mut stuck = running_on("web-1", "web", "worker-9", 1);
        stuck.phase = PodPhase::Terminating;
        let actions = reconcile(&[deployment("web", 0)], &[stuck], &three_nodes());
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
        let actions = reconcile(&[], &[stuck], &nodes);
        assert_eq!(deletes(&actions), vec![("old-1", DeleteReason::NodeLost)]);
    }

    #[test]
    fn pods_without_a_deployment_are_left_alone() {
        let standalone = pod("debug-1", None, 250, 128);
        assert!(reconcile(&[], &[standalone], &three_nodes()).is_empty());
    }

    #[test]
    fn each_deployment_is_handled_separately() {
        let pods = vec![
            running_on("web-1", "web", "worker-1", 1),
            running_on("api-1", "api", "worker-2", 1),
            running_on("api-2", "api", "worker-3", 2),
        ];
        let actions = reconcile(
            &[deployment("web", 2), deployment("api", 1)],
            &pods,
            &three_nodes(),
        );
        assert_eq!(creates(&actions), 1);
        assert_eq!(deletes(&actions), vec![("api-2", DeleteReason::ScaleDown)]);
    }
}
