//! Worker node agent: heartbeats, pod sync and Docker container runtime
//!
//! Owner: Member 3 (Worker Node & Container Runtime)
//! See docs/API.md for the endpoints this component uses.
//!
//! Startup: read config → measure capacity → register with the API server
//! (retrying until it is up) → send heartbeats until Ctrl+C / SIGTERM.
//! Containers are never stopped on shutdown; a restarted kubelet adopts them.

use anyhow::Context;
use clap::Parser;
use common::RegisterNodeRequest;
use kubelet::api_client::{ApiClient, Backoff};
use kubelet::config::Config;
use kubelet::heartbeat::{self, UsageSampler};
use kubelet::runtime::DockerRuntime;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    tracing::info!(
        node = %config.node_name,
        api_server = %config.api_base(),
        listen_addr = %config.listen_addr,
        advertise_addr = %config.advertise_addr(),
        heartbeat_interval = ?config.heartbeat_interval,
        sync_interval = ?config.sync_interval,
        "kubelet starting"
    );

    let client = ApiClient::new(config.api_base()).context("API server URL")?;
    let docker = DockerRuntime::connect(config.node_name.clone()).context("Docker client")?;

    // How much pods may use on this node.
    let (measured, source) = heartbeat::measure_capacity(&docker).await;
    let capacity = heartbeat::reported_capacity(
        measured,
        config.reserve(),
        config.capacity_cpu_millis,
        config.capacity_memory_mb,
    );
    tracing::info!(
        ?source,
        measured_cpu_millis = measured.cpu_millis,
        measured_memory_mb = measured.memory_mb,
        reserve = ?config.reserve(),
        reported_cpu_millis = capacity.cpu_millis,
        reported_memory_mb = capacity.memory_mb,
        "node capacity"
    );

    // Ctrl+C / SIGTERM flips this to `true`; every loop watches it.
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        tracing::info!("shutdown requested");
        let _ = shutdown_tx.send(true);
    });

    let registration = RegisterNodeRequest {
        name: config.node_name.clone(),
        address: config.advertise_addr(),
        capacity,
    };
    let registered =
        heartbeat::register_until_ok(&client, &registration, Backoff::default(), &mut shutdown_rx)
            .await
            .context("the API server rejected the node registration")?;
    if registered.is_none() {
        tracing::info!("stopped before the node was registered");
        return Ok(());
    }

    let mut sampler = UsageSampler::new();
    heartbeat::run_heartbeat_loop(
        client,
        registration,
        config.heartbeat_interval,
        move || sampler.sample(),
        shutdown_rx,
    )
    .await;

    tracing::info!("kubelet stopped (containers are left running)");
    Ok(())
}

/// Resolves on Ctrl+C, or SIGTERM on Unix (what `docker stop`, systemd and
/// `kill` send).
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(%error, "cannot listen for Ctrl+C");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}
