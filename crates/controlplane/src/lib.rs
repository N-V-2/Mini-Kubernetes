pub mod controller;
pub mod node_monitor;
pub mod scheduler;

#[cfg(test)]
pub(crate) mod test_util {
    use common::*;
    use std::collections::BTreeMap;

    pub fn node(name: &str, cpu: u32, mem: u32) -> Node {
        Node {
            name: name.into(),
            address: format!("{name}:10250"),
            capacity: Resources::new(cpu, mem),
            allocatable: Resources::new(cpu, mem),
            status: NodeStatus::Ready,
            last_heartbeat: 0,
        }
    }

    pub fn spec(cpu: u32, mem: u32) -> PodSpec {
        PodSpec {
            image: "nginx:1.27".into(),
            resources: Resources::new(cpu, mem),
            ports: vec![],
            env: BTreeMap::new(),
        }
    }

    pub fn pod(id: &str, deployment: Option<&str>, cpu: u32, mem: u32) -> Pod {
        Pod {
            id: id.into(),
            deployment: deployment.map(Into::into),
            spec: spec(cpu, mem),
            node: None,
            phase: PodPhase::Pending,
            container_id: None,
            message: None,
            created_at: 0,
        }
    }

    pub fn deployment(name: &str, replicas: u32) -> Deployment {
        Deployment {
            name: name.into(),
            replicas,
            template: spec(250, 128),
        }
    }
}