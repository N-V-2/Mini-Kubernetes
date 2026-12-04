use common::{Node, NodeStatus, Timestamp, NODE_TIMEOUT_SECS};


pub const NODE_TIMEOUT_MS: u64 = NODE_TIMEOUT_SECS * 1000;

pub fn stale_nodes(nodes: &[Node], now: Timestamp) -> Vec<String> {
    nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Ready && is_stale(n, now))
        .map(|n| n.name.clone())
        .collect()
}

pub fn is_stale(node: &Node, now: Timestamp) -> bool {
    now.saturating_sub(node.last_heartbeat) > NODE_TIMEOUT_MS
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::node;

    fn node_at(name: &str, last_heartbeat: Timestamp, status: NodeStatus) -> Node {
        let mut n = node(name, 1000, 1024);
        n.last_heartbeat = last_heartbeat;
        n.status = status;
        n
    }

    #[test]
    fn fresh_node_is_not_stale() {
        let nodes = vec![node_at("worker-1", 10_000, NodeStatus::Ready)];
        assert!(stale_nodes(&nodes, 12_000).is_empty());
    }

    #[test]
    fn exactly_at_timeout_is_not_stale_yet() {
        let nodes = vec![node_at("worker-1", 0, NodeStatus::Ready)];
        assert!(stale_nodes(&nodes, NODE_TIMEOUT_MS).is_empty());
    }

    #[test]
    fn past_timeout_is_stale() {
        let nodes = vec![node_at("worker-1", 0, NodeStatus::Ready)];
        assert_eq!(stale_nodes(&nodes, NODE_TIMEOUT_MS + 1), vec!["worker-1"]);
    }

    #[test]
    fn already_not_ready_is_not_reported_again() {
        let nodes = vec![node_at("worker-1", 0, NodeStatus::NotReady)];
        assert!(stale_nodes(&nodes, NODE_TIMEOUT_MS * 10).is_empty());
    }

    #[test]
    fn heartbeat_in_the_future_is_fresh() {
        let nodes = vec![node_at("worker-1", 50_000, NodeStatus::Ready)];
        assert!(stale_nodes(&nodes, 10_000).is_empty());
    }

    #[test]
    fn only_the_dead_node_is_reported() {
        let now = 100_000;
        let nodes = vec![
            node_at("worker-1", now - 1_000, NodeStatus::Ready),
            node_at("worker-2", now - NODE_TIMEOUT_MS - 5_000, NodeStatus::Ready),
            node_at("worker-3", now - 4_000, NodeStatus::Ready),
        ];
        assert_eq!(stale_nodes(&nodes, now), vec!["worker-2"]);
    }
}