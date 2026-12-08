//! Pod records: creating, listing, binding, status reports and deletion.
//!
//! Every change that affects which resources are used on a node (binding,
//! a pod failing, a pod being removed) recalculates that node's
//! `allocatable` in the same transaction (see `refresh_allocatable`).
//!
//! Each change also produces `WatchEvent`s (for the pod and, if its
//! `allocatable` changed, its node), published after the commit.

use common::{
    CreatePodRequest, NodeStatus, Pod, PodPhase, PodSpec, PodStatusUpdate, Resources, Timestamp,
};
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use serde::Deserialize;
use uuid::Uuid;

use super::nodes::{find_node, refresh_allocatable};
use super::{conversion_error, json_column, to_json, Store, StoreError};
use crate::watch::WatchEvent;

/// Columns in the order `pod_from_row` expects.
const SELECT_POD: &str = "SELECT id, deployment, image, cpu_millis, memory_mb, ports, env,
    node, phase, container_id, message, created_at FROM pods";

/// Filters for listing pods. `None` means "don't filter on this".
///
/// This is also the query string of `GET /pods`, e.g.
/// `?node=worker-1&deployment=web` or `?unscheduled=true`.
#[derive(Debug, Default, Deserialize)]
pub struct PodFilter {
    /// Only pods bound to this node.
    pub node: Option<String>,
    /// `true`: only pods that are not scheduled yet. `false`: only scheduled pods.
    pub unscheduled: Option<bool>,
    /// Only pods owned by this deployment.
    pub deployment: Option<String>,
}

impl Store {
    /// Creates a new pod: `Pending`, not scheduled, with a generated id.
    pub fn create_pod(
        &self,
        request: &CreatePodRequest,
        now: Timestamp,
    ) -> Result<Pod, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let prefix = request.deployment.as_deref().unwrap_or("pod");
        let pod = Pod {
            id: unused_pod_id(&tx, prefix)?,
            deployment: request.deployment.clone(),
            spec: request.spec.clone(),
            node: None,
            phase: PodPhase::Pending,
            container_id: None,
            message: None,
            created_at: now,
        };
        insert_pod(&tx, &pod)?;

        tx.commit()?;
        self.publish(vec![WatchEvent::added(pod.clone())]);
        Ok(pod)
    }

    pub fn get_pod(&self, id: &str) -> rusqlite::Result<Option<Pod>> {
        find_pod(&self.conn(), id)
    }

    /// Pods that match every filter given, oldest first.
    pub fn list_pods(&self, filter: &PodFilter) -> rusqlite::Result<Vec<Pod>> {
        query_pods(&self.conn(), filter)
    }

    /// Binds a pod to a node and reserves the pod's resources there
    /// (`PUT /pods/{id}/binding`).
    ///
    /// The checks and the update happen in one transaction, so two schedulers
    /// can never bind the same pod twice or overbook a node.
    pub fn bind_pod(&self, id: &str, node_name: &str) -> Result<Pod, StoreError> {
        let mut conn = self.conn();
        // IMMEDIATE takes SQLite's write lock before the first read, so
        // nothing can change the pod or the node between our checks and our
        // update, even if another process opened the same database file.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut pod = find_pod(&tx, id)?.ok_or_else(|| pod_not_found(id))?;
        if let Some(current) = &pod.node {
            return Err(StoreError::Conflict(format!(
                "pod '{id}' is already bound to node '{current}'"
            )));
        }
        if pod.phase != PodPhase::Pending {
            return Err(StoreError::Conflict(format!(
                "pod '{id}' is {}; only Pending pods can be bound",
                phase_to_str(pod.phase)
            )));
        }

        let node = find_node(&tx, node_name)?
            .ok_or_else(|| StoreError::Conflict(format!("node '{node_name}' does not exist")))?;
        if node.status != NodeStatus::Ready {
            return Err(StoreError::Conflict(format!(
                "node '{node_name}' is NotReady"
            )));
        }
        let needed = pod.spec.resources;
        let free = node.allocatable;
        if !free.fits(&needed) {
            return Err(StoreError::Conflict(format!(
                "node '{node_name}' does not have enough free resources: pod '{id}' needs \
                 {}m CPU / {} MB, node has {}m CPU / {} MB free",
                needed.cpu_millis, needed.memory_mb, free.cpu_millis, free.memory_mb
            )));
        }

        tx.execute(
            "UPDATE pods SET node = ?1 WHERE id = ?2",
            params![node_name, id],
        )?;
        pod.node = Some(node_name.to_string());
        let mut events = vec![WatchEvent::modified(pod.clone())];
        if let Some(node) = refresh_allocatable(&tx, node_name)? {
            events.push(WatchEvent::modified(node));
        }
        tx.commit()?;

        self.publish(events);
        Ok(pod)
    }

    /// Applies a status report from the kubelet (`PUT /pods/{id}/status`)
    /// and returns the pod as it is now.
    ///
    /// Rules:
    /// - **"Stopped" signal.** For a pod that is `Terminating`, a report of
    ///   `phase: Terminating` with `container_id: None` means "the container
    ///   has been stopped and removed (or was never started)". The pod record
    ///   is then deleted and its resources go back to the node; the response
    ///   is the pod's final state, and later requests for it get `404`.
    ///   `Terminating` with `Some(container_id)` means "still stopping" and
    ///   just updates the fields.
    /// - A `Terminating` pod can't be reported as anything but `Terminating`,
    ///   so a late "Running" report can't undo a delete.
    /// - Only `DELETE /pods/{id}` makes a pod `Terminating`.
    /// - A `Failed` pod can't become `Pending` or `Running` again; the
    ///   controller manager replaces it with a new pod instead.
    /// - A pod that becomes `Failed` gives its resources back to its node.
    pub fn update_pod_status(&self, id: &str, update: &PodStatusUpdate) -> Result<Pod, StoreError> {
        use PodPhase::{Failed, Pending, Running, Terminating};

        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let mut pod = find_pod(&tx, id)?.ok_or_else(|| pod_not_found(id))?;
        match (pod.phase, update.phase) {
            (Terminating, Terminating) => {}
            (Terminating, _) => {
                return Err(StoreError::Conflict(format!(
                    "pod '{id}' is being deleted; only Terminating can be reported for it"
                )));
            }
            (_, Terminating) => {
                return Err(StoreError::Conflict(format!(
                    "pod '{id}' can only become Terminating through DELETE /pods/{id}"
                )));
            }
            (Failed, Pending | Running) => {
                return Err(StoreError::Conflict(format!(
                    "pod '{id}' has Failed and cannot be restarted; it will be replaced"
                )));
            }
            _ => {}
        }

        pod.phase = update.phase;
        pod.container_id = update.container_id.clone();
        pod.message = update.message.clone();

        let stopped = pod.phase == Terminating && pod.container_id.is_none();
        let mut events = Vec::new();
        if stopped {
            tx.execute("DELETE FROM pods WHERE id = ?1", [id])?;
            events.push(WatchEvent::deleted(pod.clone()));
        } else {
            tx.execute(
                "UPDATE pods SET phase = ?1, container_id = ?2, message = ?3 WHERE id = ?4",
                params![phase_to_str(pod.phase), pod.container_id, pod.message, id],
            )?;
            events.push(WatchEvent::modified(pod.clone()));
        }
        // Removing a pod or marking it Failed frees its resources.
        if let Some(node_name) = &pod.node {
            if let Some(node) = refresh_allocatable(&tx, node_name)? {
                events.push(WatchEvent::modified(node));
            }
        }

        tx.commit()?;
        self.publish(events);
        Ok(pod)
    }

    /// Deletes a pod (`DELETE /pods/{id}`).
    ///
    /// The record is removed right away when no kubelet needs to stop a
    /// container first:
    /// - the pod is not scheduled,
    /// - its node is `NotReady` (or no longer exists), or
    /// - the pod is `Failed` (its container has already exited).
    ///
    /// Otherwise the pod becomes `Terminating`: the kubelet stops the
    /// container and confirms with the "stopped" signal described on
    /// `update_pod_status`. Deleting a `Terminating` pod again is allowed.
    ///
    /// Resources: nothing is "added back" here. `refresh_allocatable`
    /// recomputes the node's `allocatable` from the pods that still hold
    /// resources (see `resources_in_use_on`), so a pod's resources come back
    /// exactly once, whichever path removes it: an unscheduled pod never
    /// counted, a `Failed` pod stopped counting when it failed, and a
    /// `Terminating` pod stops counting when its record is deleted.
    pub fn delete_pod(&self, id: &str) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let pod = find_pod(&tx, id)?.ok_or_else(|| pod_not_found(id))?;
        let mut events = Vec::new();
        delete_pod_in(&tx, &pod, &mut events)?;

        tx.commit()?;
        self.publish(events);
        Ok(())
    }
}

/// The rules of `Store::delete_pod`, using a connection (or transaction) the
/// caller has already locked. Deleting a deployment uses this for each of its
/// pods, so both deletes follow exactly the same rules.
///
/// Adds what changed to `events`; the caller publishes them after committing.
pub(super) fn delete_pod_in(
    conn: &Connection,
    pod: &Pod,
    events: &mut Vec<WatchEvent>,
) -> rusqlite::Result<()> {
    let remove_now = match &pod.node {
        None => true,
        Some(node_name) => {
            let node_ready =
                find_node(conn, node_name)?.is_some_and(|node| node.status == NodeStatus::Ready);
            !node_ready || pod.phase == PodPhase::Failed
        }
    };

    if remove_now {
        conn.execute("DELETE FROM pods WHERE id = ?1", [&pod.id])?;
        events.push(WatchEvent::deleted(pod.clone()));
    } else if pod.phase != PodPhase::Terminating {
        conn.execute(
            "UPDATE pods SET phase = ?1 WHERE id = ?2",
            params![phase_to_str(PodPhase::Terminating), pod.id],
        )?;
        let mut terminating = pod.clone();
        terminating.phase = PodPhase::Terminating;
        events.push(WatchEvent::modified(terminating));
    }
    // Otherwise the pod is already Terminating on a Ready node: nothing to do.

    if let Some(node_name) = &pod.node {
        if let Some(node) = refresh_allocatable(conn, node_name)? {
            events.push(WatchEvent::modified(node));
        }
    }
    Ok(())
}

fn pod_not_found(id: &str) -> StoreError {
    StoreError::NotFound(format!("pod '{id}' not found"))
}

/// Looks up one pod using a connection the caller has already locked.
fn find_pod(conn: &Connection, id: &str) -> rusqlite::Result<Option<Pod>> {
    conn.query_row(&format!("{SELECT_POD} WHERE id = ?1"), [id], pod_from_row)
        .optional()
}

/// Pods that match every filter given, oldest first, using a connection the
/// caller has already locked.
pub(super) fn query_pods(conn: &Connection, filter: &PodFilter) -> rusqlite::Result<Vec<Pod>> {
    // Each condition is switched off when its parameter is NULL (filter
    // not given), so one query covers every combination of filters.
    let mut statement = conn.prepare(&format!(
        "{SELECT_POD}
         WHERE (?1 IS NULL OR node = ?1)
           AND (?2 IS NULL OR (node IS NULL) = ?2)
           AND (?3 IS NULL OR deployment = ?3)
         ORDER BY created_at, id"
    ))?;
    let pods = statement.query_map(
        params![filter.node, filter.unscheduled, filter.deployment],
        pod_from_row,
    )?;
    pods.collect()
}

/// A new id `<prefix>-<6 random hex digits>` that no pod is using yet.
fn unused_pod_id(conn: &Connection, prefix: &str) -> Result<String, StoreError> {
    // 6 hex digits give 16.7 million ids, so a clash is very unlikely, but
    // check anyway. (The first 6 hex digits of a v4 UUID are fully random.)
    for _ in 0..10 {
        let random = Uuid::new_v4().simple().to_string();
        let id = format!("{prefix}-{}", &random[..6]);
        if find_pod(conn, &id)?.is_none() {
            return Ok(id);
        }
    }
    Err(StoreError::Conflict(format!(
        "could not find an unused pod id for '{prefix}'"
    )))
}

fn insert_pod(conn: &Connection, pod: &Pod) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO pods (id, deployment, image, cpu_millis, memory_mb, ports, env,
             node, phase, container_id, message, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            pod.id,
            pod.deployment,
            pod.spec.image,
            pod.spec.resources.cpu_millis,
            pod.spec.resources.memory_mb,
            to_json(&pod.spec.ports)?,
            to_json(&pod.spec.env)?,
            pod.node,
            phase_to_str(pod.phase),
            pod.container_id,
            pod.message,
            pod.created_at,
        ],
    )?;
    Ok(())
}

fn pod_from_row(row: &Row) -> rusqlite::Result<Pod> {
    Ok(Pod {
        id: row.get("id")?,
        deployment: row.get("deployment")?,
        spec: spec_from_row(row)?,
        node: row.get("node")?,
        phase: phase_from_row(row)?,
        container_id: row.get("container_id")?,
        message: row.get("message")?,
        created_at: row.get("created_at")?,
    })
}

/// Reads a `PodSpec` from the `image`, `cpu_millis`, `memory_mb`, `ports`
/// and `env` columns. Pods and deployments store their spec the same way.
pub(super) fn spec_from_row(row: &Row) -> rusqlite::Result<PodSpec> {
    Ok(PodSpec {
        image: row.get("image")?,
        resources: Resources {
            cpu_millis: row.get("cpu_millis")?,
            memory_mb: row.get("memory_mb")?,
        },
        ports: json_column(row, "ports")?,
        env: json_column(row, "env")?,
    })
}

fn phase_to_str(phase: PodPhase) -> &'static str {
    match phase {
        PodPhase::Pending => "Pending",
        PodPhase::Running => "Running",
        PodPhase::Failed => "Failed",
        PodPhase::Terminating => "Terminating",
    }
}

fn phase_from_row(row: &Row) -> rusqlite::Result<PodPhase> {
    let text: String = row.get("phase")?;
    match text.as_str() {
        "Pending" => Ok(PodPhase::Pending),
        "Running" => Ok(PodPhase::Running),
        "Failed" => Ok(PodPhase::Failed),
        "Terminating" => Ok(PodPhase::Terminating),
        other => Err(conversion_error(
            row,
            "phase",
            format!("unknown pod phase '{other}'"),
        )),
    }
}
