//! Scheduler: decides which node each unscheduled pod should run on.
//!
//! `schedule` is a pure function: given a snapshot of all pods and nodes it
//! returns the bindings to make. `main.rs` fetches the snapshot and sends
//! each binding to the API server (`PUT /pods/{id}/binding`).
//!
//! How a node is chosen for a pod:
//! 1. **Filter:** only `Ready` nodes with enough free CPU and memory.
//! 2. **Spread:** prefer the node with the fewest pods of the *same
//!    deployment*, so replicas land on different machines and losing one
//!    node takes down as few replicas as possible.
//! 3. **Least loaded:** among those, prefer the node with the most free
//!    resources left after placing the pod.
//! 4. **Tie-break:** the node name, so the result is always the same.

use common::{Node, NodeStatus, Pod, PodPhase, Resources};
use std::collections::HashMap;

/// "Put this pod on this node."
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub pod_id: String,
    pub node: String,
}

/// How many active pods each deployment has on each node,
/// keyed by `(deployment, node)`.
pub type SpreadCounts = HashMap<(String, String), usize>;

/// Counts the scheduled, active (`Pending`/`Running`) pods of each
/// deployment on each node. `Terminating` and `Failed` pods are on their way
/// out, so they don't count. Pods without a deployment are not counted.
pub fn spread_counts(pods: &[Pod]) -> SpreadCounts {
    let mut counts = SpreadCounts::new();
    for pod in pods.iter().filter(|p| p.is_active()) {
        if let (Some(deployment), Some(node)) = (&pod.deployment, &pod.node) {
            *counts
                .entry((deployment.clone(), node.clone()))
                .or_default() += 1;
        }
    }
    counts
}

/// The best node for `pod`, or `None` if no `Ready` node has room for it.
pub fn pick_node<'a>(pod: &Pod, nodes: &'a [Node], spread: &SpreadCounts) -> Option<&'a Node> {
    let request = &pod.spec.resources;
    // Pods of the same deployment already on `node` (0 for standalone pods).
    let siblings = |node: &Node| match &pod.deployment {
        Some(d) => spread
            .get(&(d.clone(), node.name.clone()))
            .copied()
            .unwrap_or(0),
        None => 0,
    };
    nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Ready && n.allocatable.fits(request))
        // `max_by` keeps the node that compares greatest, so each rule is
        // written as "a is better than b => Greater".
        .max_by(|a, b| {
            siblings(b)
                .cmp(&siblings(a)) // fewer siblings is better
                .then_with(|| score(a, request).total_cmp(&score(b, request)))
                .then_with(|| b.name.cmp(&a.name)) // lower name wins ties
        })
}

/// Bindings for every unscheduled `Pending` pod in `pods` that fits
/// somewhere. `pods` should be *all* pods: the scheduled ones are used to
/// count how replicas are already spread.
///
/// Each binding is taken into account before placing the next pod (free
/// resources and spread counts are updated), so one tick never overbooks a
/// node or piles new replicas onto the same node.
pub fn schedule(pods: &[Pod], nodes: &[Node]) -> Vec<Binding> {
    let mut nodes: Vec<Node> = nodes.to_vec();
    let mut spread = spread_counts(pods);
    let mut pending: Vec<&Pod> = pods
        .iter()
        .filter(|p| !p.is_scheduled() && p.phase == PodPhase::Pending)
        .collect();
    // Oldest first, so a pod that has waited longest gets space first.
    pending.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));

    let mut bindings = Vec::new();
    for pod in pending {
        let Some(name) = pick_node(pod, &nodes, &spread).map(|n| n.name.clone()) else {
            continue; // No room anywhere: stays Pending, retried next tick.
        };
        if let Some(node) = nodes.iter_mut().find(|n| n.name == name) {
            node.allocatable = node.allocatable.saturating_sub(&pod.spec.resources);
        }
        if let Some(deployment) = &pod.deployment {
            *spread
                .entry((deployment.clone(), name.clone()))
                .or_default() += 1;
        }
        bindings.push(Binding {
            pod_id: pod.id.clone(),
            node: name,
        });
    }
    bindings
}

/// How empty `node` would be after placing a pod needing `request`:
/// free CPU fraction + free memory fraction, from 0.0 (full) to 2.0 (empty).
/// Fractions (not absolute amounts) so small and large nodes compare fairly.
fn score(node: &Node, request: &Resources) -> f64 {
    let left = node.allocatable.saturating_sub(request);
    fraction(left.cpu_millis, node.capacity.cpu_millis)
        + fraction(left.memory_mb, node.capacity.memory_mb)
}

fn fraction(part: u32, whole: u32) -> f64 {
    if whole == 0 {
        0.0
    } else {
        f64::from(part) / f64::from(whole)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{node, pod};

    #[test]
    fn no_nodes_means_no_binding() {
        let pods = vec![pod("web-1", Some("web"), 250, 128)];
        assert!(schedule(&pods, &[]).is_empty());
    }

    #[test]
    fn pod_too_big_for_every_node_stays_pending() {
        let nodes = vec![node("worker-1", 1000, 1024), node("worker-2", 1000, 1024)];
        let pods = vec![pod("big-1", None, 2000, 128)];
        assert!(schedule(&pods, &nodes).is_empty());
    }

    #[test]
    fn not_ready_node_is_skipped() {
        let mut down = node("worker-1", 4000, 4096);
        down.status = NodeStatus::NotReady;
        let nodes = vec![down, node("worker-2", 1000, 1024)];
        let pods = vec![pod("web-1", Some("web"), 250, 128)];
        assert_eq!(
            schedule(&pods, &nodes),
            vec![Binding {
                pod_id: "web-1".into(),
                node: "worker-2".into()
            }]
        );
    }

    #[test]
    fn prefers_the_emptier_node() {
        let mut busy = node("worker-1", 2000, 2048);
        busy.allocatable = Resources::new(500, 512);
        let nodes = vec![busy, node("worker-2", 2000, 2048)];
        let p = pod("web-1", Some("web"), 250, 128);
        assert_eq!(
            pick_node(&p, &nodes, &SpreadCounts::new()).unwrap().name,
            "worker-2"
        );
    }

    #[test]
    fn already_scheduled_pods_are_ignored() {
        let nodes = vec![node("worker-1", 1000, 1024)];
        let mut bound = pod("web-1", Some("web"), 250, 128);
        bound.node = Some("worker-1".into());
        assert!(schedule(&[bound], &nodes).is_empty());
    }

    #[test]
    fn three_replicas_spread_over_three_equal_nodes() {
        let nodes = vec![
            node("worker-1", 1000, 1024),
            node("worker-2", 1000, 1024),
            node("worker-3", 1000, 1024),
        ];
        let pods: Vec<Pod> = (1..=3)
            .map(|i| pod(&format!("web-{i}"), Some("web"), 250, 128))
            .collect();
        let mut used: Vec<String> = schedule(&pods, &nodes)
            .into_iter()
            .map(|b| b.node)
            .collect();
        used.sort();
        assert_eq!(used, vec!["worker-1", "worker-2", "worker-3"]);
    }

    #[test]
    fn does_not_overbook_a_node_within_one_tick() {
        // Room for exactly two pods in total.
        let nodes = vec![node("worker-1", 500, 1024)];
        let pods: Vec<Pod> = (1..=3)
            .map(|i| pod(&format!("web-{i}"), Some("web"), 250, 128))
            .collect();
        let bindings = schedule(&pods, &nodes);
        assert_eq!(bindings.len(), 2);
    }

    #[test]
    fn oldest_pod_is_scheduled_first_when_space_is_short() {
        let nodes = vec![node("worker-1", 250, 1024)];
        let mut newer = pod("web-new", Some("web"), 250, 128);
        newer.created_at = 200;
        let mut older = pod("web-old", Some("web"), 250, 128);
        older.created_at = 100;
        let bindings = schedule(&[newer, older], &nodes);
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].pod_id, "web-old");
    }

    // --- Spreading replicas across nodes ----------------------------------

    /// A pod of `deployment` already bound to `node` with the given phase.
    fn placed(id: &str, deployment: &str, node: &str, phase: PodPhase) -> Pod {
        let mut p = pod(id, Some(deployment), 250, 128);
        p.node = Some(node.into());
        p.phase = phase;
        p
    }

    /// Nodes chosen for each pod, sorted, for order-independent checks.
    fn nodes_used(bindings: Vec<Binding>) -> Vec<String> {
        let mut used: Vec<String> = bindings.into_iter().map(|b| b.node).collect();
        used.sort();
        used
    }

    #[test]
    fn replicas_spread_even_when_one_node_is_much_bigger() {
        // Without spreading, the big node would stay "emptiest" and take
        // all three replicas; losing it would take down the whole app.
        let nodes = vec![
            node("big", 8000, 8192),
            node("small-1", 1000, 1024),
            node("small-2", 1000, 1024),
        ];
        let pods: Vec<Pod> = (1..=3)
            .map(|i| pod(&format!("web-{i}"), Some("web"), 250, 128))
            .collect();
        assert_eq!(
            nodes_used(schedule(&pods, &nodes)),
            vec!["big", "small-1", "small-2"]
        );
    }

    #[test]
    fn replacement_avoids_nodes_that_already_run_a_replica() {
        // worker-1 is the emptiest, but already runs a "web" replica;
        // worker-2 runs one too. The replacement belongs on worker-3.
        let mut w3 = node("worker-3", 1000, 1024);
        w3.allocatable = Resources::new(300, 300);
        let nodes = vec![
            node("worker-1", 4000, 4096),
            node("worker-2", 1000, 1024),
            w3,
        ];
        let pods = vec![
            placed("web-1", "web", "worker-1", PodPhase::Running),
            placed("web-2", "web", "worker-2", PodPhase::Running),
            pod("web-3", Some("web"), 250, 128),
        ];
        assert_eq!(nodes_used(schedule(&pods, &nodes)), vec!["worker-3"]);
    }

    #[test]
    fn other_deployments_do_not_affect_spreading() {
        // worker-1 is full of "api" pods but has no "web" pod, same as
        // worker-2; the emptier node still wins for "web".
        let mut w1 = node("worker-1", 1000, 1024);
        w1.allocatable = Resources::new(500, 512);
        let nodes = vec![w1, node("worker-2", 1000, 1024)];
        let pods = vec![
            placed("api-1", "api", "worker-2", PodPhase::Running),
            placed("api-2", "api", "worker-2", PodPhase::Running),
            pod("web-1", Some("web"), 250, 128),
        ];
        assert_eq!(nodes_used(schedule(&pods, &nodes)), vec!["worker-2"]);
    }

    #[test]
    fn leaving_pods_do_not_count_toward_spread() {
        // The replica on worker-1 is Terminating and the one on worker-2
        // Failed, so neither node "has" a web replica any more.
        let mut w2 = node("worker-2", 1000, 1024);
        w2.allocatable = Resources::new(500, 512);
        let nodes = vec![node("worker-1", 1000, 1024), w2];
        let pods = vec![
            placed("web-1", "web", "worker-1", PodPhase::Terminating),
            placed("web-2", "web", "worker-2", PodPhase::Failed),
            pod("web-3", Some("web"), 250, 128),
        ];
        assert_eq!(nodes_used(schedule(&pods, &nodes)), vec!["worker-1"]);
    }

    #[test]
    fn more_replicas_than_nodes_stack_evenly() {
        let nodes = vec![node("worker-1", 2000, 2048), node("worker-2", 2000, 2048)];
        let pods: Vec<Pod> = (1..=4)
            .map(|i| pod(&format!("web-{i}"), Some("web"), 250, 128))
            .collect();
        assert_eq!(
            nodes_used(schedule(&pods, &nodes)),
            vec!["worker-1", "worker-1", "worker-2", "worker-2"]
        );
    }

    #[test]
    fn spread_never_overrides_resource_limits() {
        // worker-2 has no web replica but also no room, so the pod goes
        // next to its sibling on worker-1.
        let mut full = node("worker-2", 1000, 1024);
        full.allocatable = Resources::new(100, 100);
        let nodes = vec![node("worker-1", 1000, 1024), full];
        let pods = vec![
            placed("web-1", "web", "worker-1", PodPhase::Running),
            pod("web-2", Some("web"), 250, 128),
        ];
        assert_eq!(nodes_used(schedule(&pods, &nodes)), vec!["worker-1"]);
    }

    #[test]
    fn only_pending_unscheduled_pods_are_placed() {
        let nodes = vec![node("worker-1", 1000, 1024)];
        let mut leaving = pod("web-1", Some("web"), 250, 128);
        leaving.phase = PodPhase::Terminating;
        assert!(schedule(&[leaving], &nodes).is_empty());
    }

    #[test]
    fn spread_counts_ignores_unscheduled_and_standalone_pods() {
        let pods = vec![
            placed("web-1", "web", "worker-1", PodPhase::Running),
            placed("web-2", "web", "worker-1", PodPhase::Pending),
            pod("web-3", Some("web"), 250, 128), // unscheduled
            {
                let mut p = pod("debug-1", None, 250, 128);
                p.node = Some("worker-1".into());
                p
            },
        ];
        let counts = spread_counts(&pods);
        assert_eq!(counts.len(), 1);
        assert_eq!(counts[&("web".to_string(), "worker-1".to_string())], 2);
    }
}
