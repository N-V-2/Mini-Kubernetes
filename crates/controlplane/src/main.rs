//! `controlplane` binary: runs the scheduler, controller manager and node
//! monitor as three independent polling loops (intervals from docs/API.md).
//!
//! Owner: Member 2 (Orchestration & Failure Recovery)
//!
//! Each loop does the same three steps every tick:
//! 1. read a snapshot of the cluster from the API server,
//! 2. ask a pure function in this crate what to change,
//! 3. send those changes back to the API server.
//!
//! A failed tick (API server down, timeout, ...) is logged and the loop just
//! tries again next tick. Nothing is kept between ticks: the API server is
//! the only source of truth.
//!
//! Environment:
//! - `MINIK8S_API`: API server address (default `http://127.0.0.1:6443`).
//! - `RUST_LOG`: log filter (default `info`), e.g. `RUST_LOG=debug`.

use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use common::{NodeStatus, Timestamp, DEFAULT_API_PORT};
use controlplane::api::{ApiClient, BindOutcome};
use controlplane::backoff::CrashBackoff;
use controlplane::controller::{self, Action};
use controlplane::{node_monitor, scheduler};
use tokio::time::{interval, MissedTickBehavior};
use tracing::{info, warn};

const SCHEDULER_INTERVAL: Duration = Duration::from_secs(1);
const CONTROLLER_INTERVAL: Duration = Duration::from_secs(2);
const NODE_MONITOR_INTERVAL: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let server = std::env::var("MINIK8S_API")
        .unwrap_or_else(|_| format!("http://127.0.0.1:{DEFAULT_API_PORT}"));
    let api = ApiClient::new(&server)?;
    info!("controlplane using API server at {}", api.base_url());

    // The controller's memory of recent crashes, kept between its ticks.
    // Only the controller loop uses it; the Mutex just lets the loop's
    // closure borrow it.
    let backoff = Mutex::new(CrashBackoff::default());

    // The three loops run side by side; none of them ever returns.
    tokio::join!(
        run_every("scheduler", SCHEDULER_INTERVAL, || scheduler_tick(&api)),
        run_every("controller", CONTROLLER_INTERVAL, || {
            controller_tick(&api, &backoff)
        }),
        run_every("node-monitor", NODE_MONITOR_INTERVAL, || {
            node_monitor_tick(&api)
        }),
    );
    Ok(())
}

/// Calls `tick` every `period` forever, logging (not stopping on) errors.
async fn run_every<F, Fut>(name: &str, period: Duration, mut tick: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut timer = interval(period);
    // If a tick runs long, wait a full period before the next one instead of
    // firing a burst of catch-up ticks.
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        timer.tick().await;
        if let Err(err) = tick().await {
            warn!("{name}: {err:#}");
        }
    }
}

/// Scheduler: bind every unscheduled pod to the best `Ready` node,
/// spreading each deployment's replicas across nodes.
async fn scheduler_tick(api: &ApiClient) -> Result<()> {
    // Cheap check first: most ticks there is nothing to schedule.
    if api.list_unscheduled_pods().await?.is_empty() {
        return Ok(());
    }
    // All pods, not just unscheduled ones: the scheduler counts where each
    // deployment's replicas already run so it can spread new ones out.
    let pods = api.list_pods().await?;
    let nodes = api.list_nodes().await?;

    for binding in scheduler::schedule(&pods, &nodes) {
        match api.bind_pod(&binding.pod_id, &binding.node).await? {
            BindOutcome::Bound => info!("scheduler: bound {} to {}", binding.pod_id, binding.node),
            // Someone else changed the node or pod since our snapshot. The
            // pod is still unscheduled, so it is retried next tick.
            BindOutcome::Conflict(why) => {
                warn!("scheduler: could not bind {}: {why}", binding.pod_id)
            }
        }
    }
    Ok(())
}

/// Controller manager: make each deployment's pod count match `replicas`,
/// replacing pods that failed (with a growing delay if they keep failing)
/// or whose node is gone.
async fn controller_tick(api: &ApiClient, backoff: &Mutex<CrashBackoff>) -> Result<()> {
    let deployments = api.list_deployments().await?;
    let pods = api.list_pods().await?;
    let nodes = api.list_nodes().await?;

    // `reconcile` is not async, so the lock is released before any request
    // below is awaited. (A poisoned lock only means an earlier tick panicked;
    // the crash history is still usable.)
    let actions = {
        let mut backoff = backoff
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        controller::reconcile(&deployments, &pods, &nodes, &mut backoff, now_millis())
    };

    for action in actions {
        match action {
            Action::CreatePod { deployment, spec } => {
                let pod = api.create_pod(&deployment, &spec).await?;
                info!("controller: created {} for {deployment}", pod.id);
            }
            Action::DeletePod { id, reason } => {
                api.delete_pod(&id).await?;
                info!("controller: deleted {id} ({reason:?})");
            }
            Action::BackOff {
                deployment,
                crashed,
                retry_in_ms,
            } => {
                info!(
                    "controller: {deployment} keeps crashing; keeping {crashed} failed pod(s), \
                     replacing in {}s",
                    retry_in_ms.div_ceil(1000)
                );
            }
        }
    }
    Ok(())
}

/// Node monitor: mark nodes that stopped sending heartbeats `NotReady`.
/// (A node becomes `Ready` again by itself when its heartbeats resume: the
/// API server does that on `POST /nodes/{name}/heartbeat`.)
async fn node_monitor_tick(api: &ApiClient) -> Result<()> {
    let nodes = api.list_nodes().await?;
    for name in node_monitor::stale_nodes(&nodes, now_millis()) {
        api.set_node_status(&name, NodeStatus::NotReady).await?;
        warn!("node-monitor: {name} missed heartbeats, marked NotReady");
    }
    Ok(())
}

/// Current Unix time in milliseconds.
///
/// `last_heartbeat` is stamped by the API server's clock and compared with
/// ours, so the control plane should run on the same machine as the API
/// server (it does in our setup) or on one with a synced clock.
fn now_millis() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as Timestamp)
        .unwrap_or(0)
}
