//! Node records.

use common::{Node, NodeStatus, RegisterNodeRequest, Resources, Timestamp};
use rusqlite::{params, Connection, OptionalExtension, Row};

use super::{conversion_error, Store};
use crate::watch::WatchEvent;

/// Columns in the order `node_from_row` expects.
const SELECT_NODE: &str = "SELECT name, address, capacity_cpu_millis, capacity_memory_mb,
    allocatable_cpu_millis, allocatable_memory_mb, status, last_heartbeat FROM nodes";

impl Store {
    /// Inserts the node, or updates it if the name already exists.
    ///
    /// Either way the node becomes `Ready` with `last_heartbeat = now`, and
    /// `allocatable` is `capacity` minus the resources of pods still bound
    /// to it.
    pub fn register_node(
        &self,
        request: &RegisterNodeRequest,
        now: Timestamp,
    ) -> rusqlite::Result<Node> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let existed = find_node(&tx, &request.name)?.is_some();
        let in_use = resources_in_use_on(&tx, &request.name)?;
        let node = Node {
            name: request.name.clone(),
            address: request.address.clone(),
            capacity: request.capacity,
            allocatable: request.capacity.saturating_sub(&in_use),
            status: NodeStatus::Ready,
            last_heartbeat: now,
        };

        tx.execute(
            "INSERT INTO nodes (name, address, capacity_cpu_millis, capacity_memory_mb,
                 allocatable_cpu_millis, allocatable_memory_mb, status, last_heartbeat)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(name) DO UPDATE SET
                 address = excluded.address,
                 capacity_cpu_millis = excluded.capacity_cpu_millis,
                 capacity_memory_mb = excluded.capacity_memory_mb,
                 allocatable_cpu_millis = excluded.allocatable_cpu_millis,
                 allocatable_memory_mb = excluded.allocatable_memory_mb,
                 status = excluded.status,
                 last_heartbeat = excluded.last_heartbeat",
            params![
                node.name,
                node.address,
                node.capacity.cpu_millis,
                node.capacity.memory_mb,
                node.allocatable.cpu_millis,
                node.allocatable.memory_mb,
                node_status_to_str(node.status),
                node.last_heartbeat,
            ],
        )?;
        tx.commit()?;

        let event = if existed {
            WatchEvent::modified(node.clone())
        } else {
            WatchEvent::added(node.clone())
        };
        self.publish(vec![event]);
        Ok(node)
    }

    /// Records a heartbeat: `last_heartbeat = now` and the node becomes
    /// `Ready`. Returns `false` if no node has this name.
    pub fn record_heartbeat(&self, name: &str, now: Timestamp) -> rusqlite::Result<bool> {
        let conn = self.conn();
        let changed = conn.execute(
            "UPDATE nodes SET last_heartbeat = ?1, status = ?2 WHERE name = ?3",
            params![now, node_status_to_str(NodeStatus::Ready), name],
        )?;
        if changed == 0 {
            return Ok(false);
        }
        if let Some(node) = find_node(&conn, name)? {
            self.publish(vec![WatchEvent::modified(node)]);
        }
        Ok(true)
    }

    /// Sets the node's status. Returns the updated node, or `None` if no
    /// node has this name.
    pub fn set_node_status(
        &self,
        name: &str,
        status: NodeStatus,
    ) -> rusqlite::Result<Option<Node>> {
        let conn = self.conn();
        let changed = conn.execute(
            "UPDATE nodes SET status = ?1 WHERE name = ?2",
            params![node_status_to_str(status), name],
        )?;
        if changed == 0 {
            return Ok(None);
        }
        let node = find_node(&conn, name)?;
        if let Some(node) = &node {
            self.publish(vec![WatchEvent::modified(node.clone())]);
        }
        Ok(node)
    }

    pub fn get_node(&self, name: &str) -> rusqlite::Result<Option<Node>> {
        find_node(&self.conn(), name)
    }

    /// All nodes, sorted by name.
    pub fn list_nodes(&self) -> rusqlite::Result<Vec<Node>> {
        let conn = self.conn();
        let mut statement = conn.prepare(&format!("{SELECT_NODE} ORDER BY name"))?;
        let nodes = statement.query_map([], node_from_row)?;
        nodes.collect()
    }
}

/// Looks up one node using a connection the caller has already locked.
pub(super) fn find_node(conn: &Connection, name: &str) -> rusqlite::Result<Option<Node>> {
    conn.query_row(
        &format!("{SELECT_NODE} WHERE name = ?1"),
        [name],
        node_from_row,
    )
    .optional()
}

/// Recalculates a node's `allocatable` as its capacity minus the resources
/// in use by its pods.
///
/// Called (inside the same transaction) after every change to which pods are
/// on a node or what phase they are in, so `allocatable` never drifts.
///
/// Returns the updated node if `allocatable` changed (so the caller can
/// publish it to watchers), or `None` if nothing changed or the node is gone.
pub(super) fn refresh_allocatable(conn: &Connection, name: &str) -> rusqlite::Result<Option<Node>> {
    let Some(mut node) = find_node(conn, name)? else {
        return Ok(None); // The node is gone, so there is nothing to update.
    };
    let allocatable = node
        .capacity
        .saturating_sub(&resources_in_use_on(conn, name)?);
    if allocatable == node.allocatable {
        return Ok(None);
    }
    conn.execute(
        "UPDATE nodes SET allocatable_cpu_millis = ?1, allocatable_memory_mb = ?2
         WHERE name = ?3",
        params![allocatable.cpu_millis, allocatable.memory_mb, name],
    )?;
    node.allocatable = allocatable;
    Ok(Some(node))
}

/// Total resources of the pods bound to `node` that still hold resources.
/// This is the one place that decides which pods use a node's resources:
///
/// - `Pending` and `Running` pods are (or will be) running there.
/// - `Terminating` pods count until the kubelet confirms the container
///   stopped (docs/API.md, `DELETE /pods/{id}`).
/// - `Failed` pods have no running container, so they don't count.
fn resources_in_use_on(conn: &Connection, node: &str) -> rusqlite::Result<Resources> {
    conn.query_row(
        "SELECT COALESCE(SUM(cpu_millis), 0), COALESCE(SUM(memory_mb), 0)
         FROM pods
         WHERE node = ?1 AND phase IN ('Pending', 'Running', 'Terminating')",
        [node],
        |row| {
            Ok(Resources {
                cpu_millis: row.get(0)?,
                memory_mb: row.get(1)?,
            })
        },
    )
}

fn node_from_row(row: &Row) -> rusqlite::Result<Node> {
    Ok(Node {
        name: row.get("name")?,
        address: row.get("address")?,
        capacity: Resources {
            cpu_millis: row.get("capacity_cpu_millis")?,
            memory_mb: row.get("capacity_memory_mb")?,
        },
        allocatable: Resources {
            cpu_millis: row.get("allocatable_cpu_millis")?,
            memory_mb: row.get("allocatable_memory_mb")?,
        },
        status: node_status_from_row(row)?,
        last_heartbeat: row.get("last_heartbeat")?,
    })
}

fn node_status_to_str(status: NodeStatus) -> &'static str {
    match status {
        NodeStatus::Ready => "Ready",
        NodeStatus::NotReady => "NotReady",
    }
}

fn node_status_from_row(row: &Row) -> rusqlite::Result<NodeStatus> {
    let text: String = row.get("status")?;
    match text.as_str() {
        "Ready" => Ok(NodeStatus::Ready),
        "NotReady" => Ok(NodeStatus::NotReady),
        other => Err(conversion_error(
            row,
            "status",
            format!("unknown node status '{other}'"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn insert_pod(store: &Store, id: &str, node: Option<&str>, phase: &str, cpu: u32, mem: u32) {
        store
            .conn()
            .execute(
                "INSERT INTO pods (id, deployment, image, cpu_millis, memory_mb, ports, env,
                     node, phase, container_id, message, created_at)
                 VALUES (?1, 'web', 'nginx:1.27', ?2, ?3, '[]', '{}', ?4, ?5, NULL, NULL, 0)",
                params![id, cpu, mem, node, phase],
            )
            .unwrap();
    }

    fn register(store: &Store, cpu: u32, mem: u32) -> Node {
        let request = RegisterNodeRequest {
            name: "worker-1".into(),
            address: "10.0.0.11:10250".into(),
            capacity: Resources::new(cpu, mem),
        };
        store.register_node(&request, 1_000).unwrap()
    }

    #[test]
    fn allocatable_subtracts_pods_that_still_hold_resources() {
        let store = Store::open_in_memory().unwrap();
        // Count: bound to worker-1 and not Failed.
        insert_pod(&store, "p1", Some("worker-1"), "Pending", 100, 10);
        insert_pod(&store, "p2", Some("worker-1"), "Running", 200, 20);
        insert_pod(&store, "p3", Some("worker-1"), "Terminating", 300, 30);
        // Don't count.
        insert_pod(&store, "p4", Some("worker-1"), "Failed", 1000, 1000);
        insert_pod(&store, "p5", Some("worker-2"), "Running", 1000, 1000);
        insert_pod(&store, "p6", None, "Pending", 1000, 1000);

        let node = register(&store, 2000, 2048);
        assert_eq!(node.capacity, Resources::new(2000, 2048));
        assert_eq!(node.allocatable, Resources::new(1400, 1988));
        assert_eq!(store.get_node("worker-1").unwrap(), Some(node));
    }

    #[test]
    fn allocatable_never_goes_below_zero() {
        let store = Store::open_in_memory().unwrap();
        insert_pod(&store, "p1", Some("worker-1"), "Running", 500, 500);

        let node = register(&store, 400, 1000);
        assert_eq!(node.allocatable, Resources::new(0, 500));
    }
}
