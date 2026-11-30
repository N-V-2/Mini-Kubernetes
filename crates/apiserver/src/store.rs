//! SQLite state store.
//!
//! The API server is the only component that touches the database. Every
//! object from `common` (Node, Pod, Deployment) is stored as one row with:
//!
//! - a few plain columns we filter on in SQL (name/id, node, deployment,
//!   phase, status), and
//! - a `data` column holding the full object serialized as JSON.
//!
//! The JSON column means adding a field to a `common` type needs no schema
//! change; the plain columns let us write `WHERE node = ?` queries. Whenever
//! an object is written, both must be updated together.
//!
//! Typed methods (e.g. `get_node`, `list_pods`) are added here as the
//! endpoints that need them are implemented.

use std::path::Path;
use std::sync::{Arc, Mutex};

use common::{Node, NodeStatus, Pod, PodPhase, RegisterNodeRequest, Resources, Timestamp};
use rusqlite::{Connection, OptionalExtension};

/// Creates the tables if they don't exist yet. Safe to run on every startup.
///
/// There are deliberately no foreign keys: a pod may still point at a node
/// that was removed, or at a deployment that was deleted while its pods are
/// still `Terminating`.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS nodes (
    name   TEXT PRIMARY KEY,
    status TEXT NOT NULL,           -- NodeStatus: Ready | NotReady
    data   TEXT NOT NULL            -- full common::Node as JSON
);

CREATE TABLE IF NOT EXISTS pods (
    id         TEXT PRIMARY KEY,
    deployment TEXT,                -- owning deployment, NULL if none
    node       TEXT,                -- bound node, NULL = unscheduled
    phase      TEXT NOT NULL,       -- PodPhase: Pending | Running | ...
    data       TEXT NOT NULL        -- full common::Pod as JSON
);
CREATE INDEX IF NOT EXISTS pods_by_node ON pods (node);
CREATE INDEX IF NOT EXISTS pods_by_deployment ON pods (deployment);

CREATE TABLE IF NOT EXISTS deployments (
    name TEXT PRIMARY KEY,
    data TEXT NOT NULL              -- full common::Deployment as JSON
);
";

/// Anything that can go wrong inside the store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("stored object is not valid JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("database lock is poisoned (an earlier query panicked)")]
    Poisoned,

    #[error("database task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
}

/// Handle to the database, shared by all axum handlers.
///
/// Cloning is cheap: every clone points at the same connection.
///
/// ## Why `Arc<Mutex<Connection>>` + `spawn_blocking`
///
/// - A `rusqlite::Connection` can't be used from two threads at once, so it
///   sits behind a `Mutex`; `Arc` lets every handler hold a reference to it.
/// - One connection means every query runs one at a time. That is fine for
///   our load (a few nodes and dozens of pods) and makes multi-step updates
///   such as pod binding easy to reason about: nothing else can touch the
///   database in between.
/// - SQLite calls are blocking (disk I/O, fsync on commit). Running them
///   directly in an async handler would stall a tokio worker thread, so every
///   query goes through [`Store::call`], which runs it on tokio's blocking
///   thread pool with `spawn_blocking`. This keeps the rule in one place, and
///   because the lock is taken inside the blocking closure it is never held
///   across an `.await`.
/// - It's a `std::sync::Mutex` (not `tokio::sync::Mutex`) because it is only
///   ever locked from blocking code.
#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    /// Opens (or creates) the database file at `path` and creates any
    /// missing tables.
    ///
    /// This is a plain blocking call: it runs once at startup, before the
    /// server accepts requests.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::from_connection(Connection::open(path)?)
    }

    /// A fresh, empty database that lives only in memory. Used by tests.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> Result<Self, StoreError> {
        migrate(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Health check: runs a query that reads the database schema, which
    /// fails if the file is unreadable or the lock is poisoned.
    pub async fn ping(&self) -> Result<(), StoreError> {
        self.call(|conn| {
            conn.query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| {
                row.get::<_, i64>(0)
            })?;
            Ok(())
        })
        .await
    }

    // -----------------------------------------------------------------------
    // Nodes
    // -----------------------------------------------------------------------

    /// Registers a node, or re-registers it if the name already exists
    /// (a kubelet restarting). Either way the node ends up `Ready`, with
    /// `last_heartbeat = now` and `allocatable` recomputed from the pods
    /// already bound to it.
    pub async fn register_node(
        &self,
        request: RegisterNodeRequest,
        now: Timestamp,
    ) -> Result<Node, StoreError> {
        self.call(move |conn| {
            let reserved = resources_reserved_on(conn, &request.name)?;
            let node = Node {
                allocatable: request.capacity.saturating_sub(&reserved),
                name: request.name,
                address: request.address,
                capacity: request.capacity,
                status: NodeStatus::Ready,
                last_heartbeat: now,
            };
            write_node(conn, &node)?;
            Ok(node)
        })
        .await
    }

    /// Records a heartbeat: sets `last_heartbeat = now` and marks the node
    /// `Ready` (it may have been `NotReady`). Returns `None` if no node has
    /// this name.
    pub async fn heartbeat_node(
        &self,
        name: String,
        now: Timestamp,
    ) -> Result<Option<Node>, StoreError> {
        self.call(move |conn| {
            let Some(mut node) = read_node(conn, &name)? else {
                return Ok(None);
            };
            node.last_heartbeat = now;
            node.status = NodeStatus::Ready;
            write_node(conn, &node)?;
            Ok(Some(node))
        })
        .await
    }

    /// Sets a node's status. Returns `None` if no node has this name.
    pub async fn set_node_status(
        &self,
        name: String,
        status: NodeStatus,
    ) -> Result<Option<Node>, StoreError> {
        self.call(move |conn| {
            let Some(mut node) = read_node(conn, &name)? else {
                return Ok(None);
            };
            node.status = status;
            write_node(conn, &node)?;
            Ok(Some(node))
        })
        .await
    }

    /// The node with this name, or `None`.
    pub async fn get_node(&self, name: String) -> Result<Option<Node>, StoreError> {
        self.call(move |conn| read_node(conn, &name)).await
    }

    /// All nodes, sorted by name.
    pub async fn list_nodes(&self) -> Result<Vec<Node>, StoreError> {
        self.call(|conn| {
            let mut stmt = conn.prepare("SELECT data FROM nodes ORDER BY name")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            let mut nodes = Vec::new();
            for json in rows {
                nodes.push(serde_json::from_str(&json?)?);
            }
            Ok(nodes)
        })
        .await
    }

    /// Runs `f` with exclusive access to the connection on tokio's blocking
    /// thread pool (see the type-level docs for why).
    ///
    /// `f` gets `&mut Connection` so it can open a transaction with
    /// `conn.transaction()` when it needs several statements to succeed or
    /// fail together.
    async fn call<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        F: FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
        T: Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().map_err(|_| StoreError::Poisoned)?;
            f(&mut conn)
        })
        .await?
    }
}

/// Creates missing tables and indexes.
fn migrate(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(SCHEMA)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Row helpers. These take a `&Connection` so the public methods can combine
// several of them inside one `Store::call` (one lock, nothing in between).
// ---------------------------------------------------------------------------

/// Value of the `nodes.status` column.
fn node_status_column(status: NodeStatus) -> &'static str {
    match status {
        NodeStatus::Ready => "Ready",
        NodeStatus::NotReady => "NotReady",
    }
}

/// Reads one node, or `None` if the name is unknown.
fn read_node(conn: &Connection, name: &str) -> Result<Option<Node>, StoreError> {
    let json: Option<String> = conn
        .query_row("SELECT data FROM nodes WHERE name = ?1", [name], |row| {
            row.get(0)
        })
        .optional()?;
    match json {
        Some(json) => Ok(Some(serde_json::from_str(&json)?)),
        None => Ok(None),
    }
}

/// Inserts the node, or overwrites the existing row with the same name.
fn write_node(conn: &Connection, node: &Node) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO nodes (name, status, data) VALUES (?1, ?2, ?3)
         ON CONFLICT (name) DO UPDATE SET status = excluded.status, data = excluded.data",
        (
            &node.name,
            node_status_column(node.status),
            serde_json::to_string(node)?,
        ),
    )?;
    Ok(())
}

/// True if a pod in this phase still has resources reserved on its node.
///
/// `Terminating` pods count: their container keeps running until the kubelet
/// confirms it has stopped it. `Failed` pods don't: their container has
/// already exited.
fn holds_resources(phase: PodPhase) -> bool {
    match phase {
        PodPhase::Pending | PodPhase::Running | PodPhase::Terminating => true,
        PodPhase::Failed => false,
    }
}

/// Total resources of the pods bound to `node_name` that still hold them.
fn resources_reserved_on(conn: &Connection, node_name: &str) -> Result<Resources, StoreError> {
    let mut stmt = conn.prepare("SELECT data FROM pods WHERE node = ?1")?;
    let rows = stmt.query_map([node_name], |row| row.get::<_, String>(0))?;

    let mut total = Resources::default();
    for json in rows {
        let pod: Pod = serde_json::from_str(&json?)?;
        if holds_resources(pod.phase) {
            total.cpu_millis = total
                .cpu_millis
                .saturating_add(pod.spec.resources.cpu_millis);
            total.memory_mb = total
                .memory_mb
                .saturating_add(pod.spec.resources.memory_mb);
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::PodSpec;
    use std::collections::BTreeMap;

    /// Names of all user tables, sorted.
    fn table_names(store: &Store) -> Vec<String> {
        let conn = store.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn open_creates_all_tables() {
        let store = Store::open_in_memory().unwrap();
        assert_eq!(table_names(&store), ["deployments", "nodes", "pods"]);
    }

    #[test]
    fn migrate_is_idempotent() {
        let store = Store::open_in_memory().unwrap();
        // Running the schema again (as on every restart) must not fail.
        migrate(&store.conn.lock().unwrap()).unwrap();
        assert_eq!(table_names(&store), ["deployments", "nodes", "pods"]);
    }

    #[tokio::test]
    async fn ping_succeeds() {
        let store = Store::open_in_memory().unwrap();
        store.ping().await.unwrap();
    }

    #[test]
    fn node_round_trips_through_json_column() {
        let store = Store::open_in_memory().unwrap();
        let node = Node {
            name: "worker-1".into(),
            address: "10.0.0.11:10250".into(),
            capacity: Resources::new(2000, 2048),
            allocatable: Resources::new(2000, 2048),
            status: NodeStatus::Ready,
            last_heartbeat: 0,
        };

        let conn = store.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO nodes (name, status, data) VALUES (?1, ?2, ?3)",
            (&node.name, "Ready", serde_json::to_string(&node).unwrap()),
        )
        .unwrap();

        let json: String = conn
            .query_row(
                "SELECT data FROM nodes WHERE status = 'Ready' AND name = ?1",
                ["worker-1"],
                |row| row.get(0),
            )
            .unwrap();
        let back: Node = serde_json::from_str(&json).unwrap();
        assert_eq!(back, node);
    }

    // Pod endpoints don't exist yet, so these tests insert pod rows directly
    // to check that registration subtracts the right pods.

    fn insert_pod(store: &Store, id: &str, node: Option<&str>, phase: PodPhase, cpu: u32, mem: u32) {
        let pod = Pod {
            id: id.into(),
            deployment: None,
            spec: PodSpec {
                image: "nginx:1.27".into(),
                resources: Resources::new(cpu, mem),
                ports: vec![],
                env: BTreeMap::new(),
            },
            node: node.map(String::from),
            phase,
            container_id: None,
            message: None,
            created_at: 0,
        };
        let phase_column = serde_json::to_value(phase).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO pods (id, deployment, node, phase, data) VALUES (?1, NULL, ?2, ?3, ?4)",
                (
                    id,
                    node,
                    phase_column.as_str().unwrap(),
                    serde_json::to_string(&pod).unwrap(),
                ),
            )
            .unwrap();
    }

    fn register_request(name: &str, cpu: u32, mem: u32) -> RegisterNodeRequest {
        RegisterNodeRequest {
            name: name.into(),
            address: "10.0.0.11:10250".into(),
            capacity: Resources::new(cpu, mem),
        }
    }

    #[tokio::test]
    async fn register_subtracts_pods_that_hold_resources() {
        let store = Store::open_in_memory().unwrap();
        insert_pod(&store, "a", Some("worker-1"), PodPhase::Pending, 100, 10);
        insert_pod(&store, "b", Some("worker-1"), PodPhase::Running, 200, 20);
        insert_pod(&store, "c", Some("worker-1"), PodPhase::Terminating, 300, 30);
        // Not counted: exited, on another node, or not scheduled.
        insert_pod(&store, "d", Some("worker-1"), PodPhase::Failed, 1000, 1000);
        insert_pod(&store, "e", Some("worker-2"), PodPhase::Running, 1000, 1000);
        insert_pod(&store, "f", None, PodPhase::Pending, 1000, 1000);

        let node = store
            .register_node(register_request("worker-1", 2000, 2048), 42)
            .await
            .unwrap();

        assert_eq!(node.capacity, Resources::new(2000, 2048));
        assert_eq!(node.allocatable, Resources::new(1400, 1988));
        assert_eq!(node.status, NodeStatus::Ready);
        assert_eq!(node.last_heartbeat, 42);
    }

    #[tokio::test]
    async fn allocatable_never_goes_below_zero() {
        let store = Store::open_in_memory().unwrap();
        insert_pod(&store, "a", Some("worker-1"), PodPhase::Running, 3000, 100);

        let node = store
            .register_node(register_request("worker-1", 2000, 2048), 0)
            .await
            .unwrap();

        assert_eq!(node.allocatable, Resources::new(0, 1948));
    }

    #[tokio::test]
    async fn status_column_follows_the_node() {
        let store = Store::open_in_memory().unwrap();
        store
            .register_node(register_request("worker-1", 2000, 2048), 0)
            .await
            .unwrap();
        store
            .set_node_status("worker-1".into(), NodeStatus::NotReady)
            .await
            .unwrap();

        let column: String = store
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT status FROM nodes WHERE name = 'worker-1'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(column, "NotReady");
    }
}
