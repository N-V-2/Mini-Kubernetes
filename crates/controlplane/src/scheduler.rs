use common::{Node, NodeStatus, Pod, Resources};


#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub pod_id: String,
    pub node: String,
}


pub fn pick_node<'a>(pod: &Pod, nodes: &'a [Node]) -> Option<&'a Node> {
    let request = &pod.spec.resources;
    nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Ready && n.allocatable.fits(request))
        .max_by(|a, b| {
            score(a, request)
                .total_cmp(&score(b, request))
                .then_with(|| b.name.cmp(&a.name))
        })
}

pub fn schedule(pods: &[Pod], nodes: &[Node]) -> Vec<Binding> {
    let mut nodes: Vec<Node> = nodes.to_vec();
    let mut pending: Vec<&Pod> = pods.iter().filter(|p| !p.is_scheduled()).collect();
    pending.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));

    let mut bindings = Vec::new();
    for pod in pending {
        let Some(name) = pick_node(pod, &nodes).map(|n| n.name.clone()) else {
            continue;
        };
        if let Some(node) = nodes.iter_mut().find(|n| n.name == name) {
            node.allocatable = node.allocatable.saturating_sub(&pod.spec.resources);
        }
        bindings.push(Binding {
            pod_id: pod.id.clone(),
            node: name,
        });
    }
    bindings
}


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
        assert_eq!(pick_node(&p, &nodes).unwrap().name, "worker-2");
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
}