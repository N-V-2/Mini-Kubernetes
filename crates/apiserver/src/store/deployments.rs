//! Deployment records.
//!
//! A deployment is only the *desired* state ("keep N copies of this pod").
//! Nothing here creates pods: the controller manager (`crates/controlplane`)
//! compares each deployment's `replicas` with its active pods and calls
//! `POST /pods` / `DELETE /pods/{id}` to close the gap. The one exception is
//! deleting a deployment, which also deletes its pods (docs/API.md).

use common::Deployment;
use rusqlite::{params, Connection, OptionalExtension, Row};

use super::pods::{delete_pod_in, query_pods, spec_from_row, PodFilter};
use super::{to_json, Store, StoreError};
use crate::watch::WatchEvent;

/// Columns in the order `deployment_from_row` expects.
const SELECT_DEPLOYMENT: &str =
    "SELECT name, replicas, image, cpu_millis, memory_mb, ports, env FROM deployments";

impl Store {
    /// Inserts the deployment, or replaces its `replicas` and `template` if
    /// the name already exists (`POST /apply`).
    ///
    /// Existing pods are not touched: pods already created from the old
    /// template keep running with it.
    pub fn apply_deployment(&self, deployment: &Deployment) -> rusqlite::Result<Deployment> {
        let spec = &deployment.template;
        let conn = self.conn();
        let existed = find_deployment(&conn, &deployment.name)?.is_some();
        conn.execute(
            "INSERT INTO deployments (name, replicas, image, cpu_millis, memory_mb, ports, env)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(name) DO UPDATE SET
                 replicas = excluded.replicas,
                 image = excluded.image,
                 cpu_millis = excluded.cpu_millis,
                 memory_mb = excluded.memory_mb,
                 ports = excluded.ports,
                 env = excluded.env",
            params![
                deployment.name,
                deployment.replicas,
                spec.image,
                spec.resources.cpu_millis,
                spec.resources.memory_mb,
                to_json(&spec.ports)?,
                to_json(&spec.env)?,
            ],
        )?;

        let event = if existed {
            WatchEvent::modified(deployment.clone())
        } else {
            WatchEvent::added(deployment.clone())
        };
        self.publish(vec![event]);
        Ok(deployment.clone())
    }

    pub fn get_deployment(&self, name: &str) -> rusqlite::Result<Option<Deployment>> {
        find_deployment(&self.conn(), name)
    }

    /// All deployments, sorted by name.
    pub fn list_deployments(&self) -> rusqlite::Result<Vec<Deployment>> {
        let conn = self.conn();
        let mut statement = conn.prepare(&format!("{SELECT_DEPLOYMENT} ORDER BY name"))?;
        let deployments = statement.query_map([], deployment_from_row)?;
        deployments.collect()
    }

    /// Sets the deployment's `replicas`. Returns the updated deployment, or
    /// `None` if no deployment has this name.
    pub fn scale_deployment(
        &self,
        name: &str,
        replicas: u32,
    ) -> rusqlite::Result<Option<Deployment>> {
        let conn = self.conn();
        let changed = conn.execute(
            "UPDATE deployments SET replicas = ?1 WHERE name = ?2",
            params![replicas, name],
        )?;
        if changed == 0 {
            return Ok(None);
        }
        let deployment = find_deployment(&conn, name)?;
        if let Some(deployment) = &deployment {
            self.publish(vec![WatchEvent::modified(deployment.clone())]);
        }
        Ok(deployment)
    }

    /// Deletes the deployment and deletes each of its pods with the same
    /// rules as `DELETE /pods/{id}` (see `Store::delete_pod`): pods that
    /// have a container to stop become `Terminating`, the rest are removed
    /// right away.
    ///
    /// Everything happens in one transaction, so a failure part-way through
    /// leaves the deployment and all its pods as they were.
    pub fn delete_deployment(&self, name: &str) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let Some(deployment) = find_deployment(&tx, name)? else {
            return Err(StoreError::NotFound(format!(
                "deployment '{name}' not found"
            )));
        };
        tx.execute("DELETE FROM deployments WHERE name = ?1", [name])?;
        let mut events = vec![WatchEvent::deleted(deployment)];

        let owned = PodFilter {
            deployment: Some(name.to_string()),
            ..PodFilter::default()
        };
        for pod in query_pods(&tx, &owned)? {
            delete_pod_in(&tx, &pod, &mut events)?;
        }

        tx.commit()?;
        self.publish(events);
        Ok(())
    }
}

/// Looks up one deployment using a connection the caller has already locked.
fn find_deployment(conn: &Connection, name: &str) -> rusqlite::Result<Option<Deployment>> {
    conn.query_row(
        &format!("{SELECT_DEPLOYMENT} WHERE name = ?1"),
        [name],
        deployment_from_row,
    )
    .optional()
}

fn deployment_from_row(row: &Row) -> rusqlite::Result<Deployment> {
    Ok(Deployment {
        name: row.get("name")?,
        replicas: row.get("replicas")?,
        template: spec_from_row(row)?,
    })
}
