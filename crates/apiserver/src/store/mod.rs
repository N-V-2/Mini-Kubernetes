//! The SQLite state store. This is the only code in the project that talks
//! to the database.
//!
//! - `mod.rs` (this file): opening the database, the schema, shared helpers.
//! - `nodes.rs`: node records.
//! - `pods.rs`: pod records, binding and deletion.
//! - `deployments.rs`: deployment records (desired state only).
//!
//! Methods take the current time as a parameter instead of reading the clock
//! themselves, so tests can use fixed timestamps.
//!
//! Every method that changes something also publishes what changed, for
//! `GET /watch` (see `watch.rs`): it collects `WatchEvent`s while it works
//! and calls `publish` after its transaction commits.

mod deployments;
mod nodes;
mod pods;

pub use pods::PodFilter;

use std::error::Error;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};

use rusqlite::types::Type;
use rusqlite::{Connection, Row};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::sync::broadcast;

use crate::watch::WatchEvent;

/// How many events the watch channel keeps for watchers that fall behind.
const WATCH_BUFFER: usize = 1024;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS nodes (
    name                   TEXT PRIMARY KEY,
    address                TEXT NOT NULL,
    capacity_cpu_millis    INTEGER NOT NULL,
    capacity_memory_mb     INTEGER NOT NULL,
    allocatable_cpu_millis INTEGER NOT NULL,
    allocatable_memory_mb  INTEGER NOT NULL,
    status                 TEXT NOT NULL,     -- 'Ready' | 'NotReady'
    last_heartbeat         INTEGER NOT NULL   -- Unix ms
);

CREATE TABLE IF NOT EXISTS pods (
    id           TEXT PRIMARY KEY,
    deployment   TEXT,
    image        TEXT NOT NULL,
    cpu_millis   INTEGER NOT NULL,
    memory_mb    INTEGER NOT NULL,
    ports        TEXT NOT NULL,               -- JSON array
    env          TEXT NOT NULL,               -- JSON object
    node         TEXT,                        -- NULL = not scheduled
    phase        TEXT NOT NULL,               -- 'Pending' | 'Running' | 'Failed' | 'Terminating'
    container_id TEXT,
    message      TEXT,
    created_at   INTEGER NOT NULL             -- Unix ms
);

-- The pod template is stored in the same columns as a pod's spec.
CREATE TABLE IF NOT EXISTS deployments (
    name       TEXT PRIMARY KEY,
    replicas   INTEGER NOT NULL,
    image      TEXT NOT NULL,
    cpu_millis INTEGER NOT NULL,
    memory_mb  INTEGER NOT NULL,
    ports      TEXT NOT NULL,                 -- JSON array
    env        TEXT NOT NULL                  -- JSON object
);
";

pub struct Store {
    // rusqlite connections can't be shared between threads, so requests take
    // turns through this lock.
    conn: Mutex<Connection>,
    /// Every committed change goes out here, for `GET /watch`.
    events: broadcast::Sender<WatchEvent>,
}

impl Store {
    /// Opens (or creates) the database file at `path`.
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Store> {
        Store::init(Connection::open(path)?)
    }

    /// A fresh, empty database that lives only in memory (for tests).
    pub fn open_in_memory() -> rusqlite::Result<Store> {
        Store::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> rusqlite::Result<Store> {
        conn.execute_batch(SCHEMA)?;
        let (events, _) = broadcast::channel(WATCH_BUFFER);
        Ok(Store {
            conn: Mutex::new(conn),
            events,
        })
    }

    /// A receiver for every change committed from now on (`GET /watch`).
    pub fn subscribe(&self) -> broadcast::Receiver<WatchEvent> {
        self.events.subscribe()
    }

    /// Sends committed changes to every watcher.
    ///
    /// Call it only after the transaction has committed, and while still
    /// holding the lock from `conn()`, so watchers never see a change that
    /// was rolled back and see changes in the order they were committed.
    fn publish(&self, events: Vec<WatchEvent>) {
        for event in events {
            // `send` only fails when nobody is watching, which is fine.
            self.events.send(event).ok();
        }
    }

    /// Runs a trivial query to check the database answers (`GET /healthz`).
    pub fn ping(&self) -> rusqlite::Result<()> {
        self.conn().query_row("SELECT 1", [], |_| Ok(()))
    }

    fn conn(&self) -> MutexGuard<'_, Connection> {
        // The lock is "poisoned" if a thread panicked while holding it. The
        // connection itself is still usable (SQLite rolls back unfinished
        // transactions), so keep going instead of failing every later request.
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Why a store operation that checks rules (e.g. binding) did not happen.
#[derive(Debug)]
pub enum StoreError {
    /// The object named in the request does not exist.
    NotFound(String),
    /// The request conflicts with the current state (e.g. the node is full).
    Conflict(String),
    /// The database itself failed.
    Db(rusqlite::Error),
}

impl From<rusqlite::Error> for StoreError {
    fn from(err: rusqlite::Error) -> Self {
        StoreError::Db(err)
    }
}

/// The error for a value in `column` that can't be turned into its Rust
/// type (e.g. an unknown status string).
fn conversion_error(
    row: &Row,
    column: &str,
    cause: impl Into<Box<dyn Error + Send + Sync>>,
) -> rusqlite::Error {
    match row.as_ref().column_index(column) {
        Ok(index) => rusqlite::Error::FromSqlConversionFailure(index, Type::Text, cause.into()),
        Err(err) => err,
    }
}

/// Lists and maps (a pod's ports and env) are stored as JSON text.
fn to_json<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|err| rusqlite::Error::ToSqlConversionFailure(err.into()))
}

/// Reads a JSON text column written by `to_json`.
fn json_column<T: DeserializeOwned>(row: &Row, column: &str) -> rusqlite::Result<T> {
    let text: String = row.get(column)?;
    serde_json::from_str(&text).map_err(|err| conversion_error(row, column, err))
}
