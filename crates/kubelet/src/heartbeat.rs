//! Node registration, heartbeats and host metrics.
//!
//! 1. At startup the kubelet measures how much CPU/memory pods can use
//!    ([`measure_capacity`]: Docker first, the host as a fallback), subtracts
//!    a reserve for the OS ([`reported_capacity`], unless overridden by flags)
//!    and registers the node ([`register_until_ok`], retrying with backoff
//!    while the API server is down).
//! 2. [`run_heartbeat_loop`] then sends `POST /nodes/{name}/heartbeat` every
//!    interval with current usage. If the server no longer knows the node
//!    (e.g. its database was reset) the loop registers it again.
//!
//! Nothing here ever gives up: an unreachable API server is logged once and
//! retried, so the kubelet survives control-plane restarts.

use std::time::Duration;

use common::{HeartbeatRequest, Node, RegisterNodeRequest, Resources};
use sysinfo::System;
use tokio::sync::watch;
use tokio::time::{interval, MissedTickBehavior};

use crate::api_client::{ApiClient, ApiError, Backoff, HeartbeatOutcome};
use crate::runtime::DockerRuntime;

/// Where the measured capacity came from (shown in the startup log).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapacitySource {
    /// `docker info`: what containers can actually use (on macOS/Windows,
    /// Docker Desktop's VM rather than the whole machine).
    Docker,
    /// The machine itself, measured with `sysinfo` (Docker not reachable).
    Host,
}

/// Capacity to report to the API server.
///
/// Each override, if given, is reported as-is (for demos: "pretend this
/// worker has 2000m / 2048 MB"). Otherwise it's the measured amount minus
/// the reserve for the OS and the kubelet, never below zero.
pub fn reported_capacity(
    measured: Resources,
    reserve: Resources,
    cpu_override: Option<u32>,
    memory_override: Option<u32>,
) -> Resources {
    let after_reserve = measured.saturating_sub(&reserve);
    Resources::new(
        cpu_override.unwrap_or(after_reserve.cpu_millis),
        memory_override.unwrap_or(after_reserve.memory_mb),
    )
}

/// Whole CPUs to millicores (1 core = 1000m).
pub fn cores_to_millis(cores: usize) -> u32 {
    u32::try_from(cores.saturating_mul(1000)).unwrap_or(u32::MAX)
}

/// Bytes to MB (MiB: 1024 × 1024 bytes), rounded down.
pub fn bytes_to_mb(bytes: u64) -> u32 {
    u32::try_from(bytes / (1024 * 1024)).unwrap_or(u32::MAX)
}

/// Number of CPUs this process can use (respects container CPU quotas on Linux).
fn host_cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// CPU and total memory of the machine the kubelet runs on.
pub fn host_capacity() -> Resources {
    let memory_mb = System::new()
        .map(|mut system| {
            system.refresh_memory();
            bytes_to_mb(system.total_memory())
        })
        .unwrap_or(0);
    Resources::new(cores_to_millis(host_cores()), memory_mb)
}

/// Measures the capacity pods can use: Docker's view if Docker answers
/// (works the same on Linux, macOS and Windows), otherwise the machine.
pub async fn measure_capacity(docker: &DockerRuntime) -> (Resources, CapacitySource) {
    match docker.host_resources().await {
        Ok(resources) => (resources, CapacitySource::Docker),
        Err(error) => {
            tracing::warn!(%error, "Docker not reachable; measuring the host's capacity instead");
            (host_capacity(), CapacitySource::Host)
        }
    }
}

/// Current CPU and memory usage of the machine (informational: sent with
/// each heartbeat; the scheduler uses `allocatable`, not live usage).
pub struct UsageSampler {
    system: Option<System>,
    cpu_millis_total: u32,
}

impl UsageSampler {
    pub fn new() -> Self {
        let system = System::new().ok().map(|mut system| {
            // CPU usage is a difference between two refreshes: take the first
            // one now, so the first heartbeat already has a real value.
            system.refresh_cpu_usage();
            system.refresh_memory();
            system
        });
        Self {
            system,
            cpu_millis_total: cores_to_millis(host_cores()),
        }
    }

    /// Usage since the previous sample.
    pub fn sample(&mut self) -> Resources {
        let Some(system) = self.system.as_mut() else {
            return Resources::default();
        };
        system.refresh_cpu_usage();
        system.refresh_memory();
        let percent = f64::from(system.global_cpu_usage()).clamp(0.0, 100.0);
        let cpu_millis = (percent / 100.0 * f64::from(self.cpu_millis_total)).round() as u32;
        Resources::new(cpu_millis, bytes_to_mb(system.used_memory()))
    }
}

impl Default for UsageSampler {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolves once shutdown has been requested (`true` sent on the channel),
/// or once the sender is gone.
pub async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow_and_update() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

/// Sleeps for `delay`; returns `true` if shutdown was requested meanwhile.
async fn sleep_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(delay) => false,
        () = wait_for_shutdown(shutdown) => true,
    }
}

/// Registers the node, retrying with `backoff` until it works.
///
/// - `Ok(Some(node))`: registered.
/// - `Ok(None)`: shutdown was requested before it worked.
/// - `Err(..)`: the server rejected the request itself (400, e.g. an invalid
///   node name). Retrying can't fix that, so the caller should stop.
pub async fn register_until_ok(
    client: &ApiClient,
    request: &RegisterNodeRequest,
    mut backoff: Backoff,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<Node>, ApiError> {
    loop {
        match client.register(request).await {
            Ok(node) => {
                tracing::info!(
                    node = %node.name,
                    address = %node.address,
                    cpu_millis = node.capacity.cpu_millis,
                    memory_mb = node.capacity.memory_mb,
                    "registered with the API server"
                );
                return Ok(Some(node));
            }
            Err(error @ ApiError::Http { status: 400, .. }) => return Err(error),
            Err(error) => {
                let delay = backoff.next_delay();
                tracing::warn!(node = %request.name, %error, retry_in = ?delay, "registration failed");
                if sleep_or_shutdown(delay, shutdown).await {
                    return Ok(None);
                }
            }
        }
    }
}

/// Sends a heartbeat every `period` until shutdown.
///
/// `usage` is called before each heartbeat (a [`UsageSampler`] in the real
/// kubelet, a fixed value in tests). If the server answers that the node is
/// unknown, the node is registered again with `registration`.
pub async fn run_heartbeat_loop<F>(
    client: ApiClient,
    registration: RegisterNodeRequest,
    period: Duration,
    mut usage: F,
    mut shutdown: watch::Receiver<bool>,
) where
    F: FnMut() -> Resources + Send,
{
    let node = registration.name.clone();
    let mut timer = interval(period);
    // A slow heartbeat delays the next one instead of causing a burst.
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    timer.tick().await; // the first tick is immediate; we just registered

    let mut reachable = true;
    loop {
        tokio::select! {
            _ = timer.tick() => {}
            () = wait_for_shutdown(&mut shutdown) => break,
        }

        let request = HeartbeatRequest { used: usage() };
        match client.heartbeat(&node, &request).await {
            Ok(HeartbeatOutcome::Ok) => {
                if !reachable {
                    tracing::info!(%node, "API server reachable again; heartbeats resumed");
                    reachable = true;
                }
                tracing::debug!(
                    %node,
                    used_cpu_millis = request.used.cpu_millis,
                    used_memory_mb = request.used.memory_mb,
                    "heartbeat sent"
                );
            }
            Ok(HeartbeatOutcome::NodeUnknown) => {
                if !reachable {
                    tracing::info!(%node, "API server reachable again");
                    reachable = true;
                }
                tracing::warn!(%node, "API server does not know this node; registering again");
                match client.register(&registration).await {
                    Ok(_) => tracing::info!(%node, "registered again"),
                    Err(error) => {
                        tracing::warn!(%node, %error, "re-registration failed; will retry")
                    }
                }
            }
            Err(error) => {
                // Log the outage once, not every few seconds.
                if reachable {
                    tracing::warn!(%node, %error, "heartbeat failed; retrying every {period:?}");
                    reachable = false;
                } else {
                    tracing::debug!(%node, %error, "heartbeat failed again");
                }
            }
        }
    }
    tracing::info!(%node, "heartbeat loop stopped");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserve_is_subtracted() {
        let measured = Resources::new(8000, 7936);
        let reserve = Resources::new(100, 256);
        assert_eq!(
            reported_capacity(measured, reserve, None, None),
            Resources::new(7900, 7680)
        );
    }

    #[test]
    fn reserve_larger_than_host_gives_zero_not_negative() {
        let measured = Resources::new(1000, 200);
        let reserve = Resources::new(2000, 256);
        assert_eq!(
            reported_capacity(measured, reserve, None, None),
            Resources::new(0, 0)
        );
    }

    #[test]
    fn overrides_are_reported_as_is() {
        let measured = Resources::new(8000, 7936);
        let reserve = Resources::new(100, 256);
        assert_eq!(
            reported_capacity(measured, reserve, Some(2000), Some(2048)),
            Resources::new(2000, 2048)
        );
        // Each override works on its own.
        assert_eq!(
            reported_capacity(measured, reserve, Some(2000), None),
            Resources::new(2000, 7680)
        );
        assert_eq!(
            reported_capacity(measured, reserve, None, Some(512)),
            Resources::new(7900, 512)
        );
    }

    #[test]
    fn unit_conversions() {
        assert_eq!(cores_to_millis(4), 4000);
        assert_eq!(cores_to_millis(0), 0);
        assert_eq!(cores_to_millis(usize::MAX), u32::MAX);
        assert_eq!(bytes_to_mb(8 * 1024 * 1024 * 1024), 8192);
        assert_eq!(bytes_to_mb(1024 * 1024 - 1), 0);
        assert_eq!(bytes_to_mb(u64::MAX), u32::MAX);
    }

    #[test]
    fn host_capacity_is_measured() {
        let capacity = host_capacity();
        assert!(capacity.cpu_millis >= 1000, "{capacity:?}");
        assert!(capacity.memory_mb > 0, "{capacity:?}");
    }

    #[test]
    fn usage_is_within_the_machine() {
        let mut sampler = UsageSampler::new();
        let used = sampler.sample();
        assert!(used.cpu_millis <= cores_to_millis(host_cores()), "{used:?}");
        assert!(used.memory_mb > 0, "{used:?}");
        assert!(used.memory_mb <= host_capacity().memory_mb, "{used:?}");
    }
}
