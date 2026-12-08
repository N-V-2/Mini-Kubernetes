//! Worker node agent: heartbeats, pod sync and Docker container runtime
//!
//! Owner: Member 3 (Worker Node & Container Runtime)
//! See docs/API.md for the endpoints this component uses.

mod config;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use crate::config::Config;

fn main() -> anyhow::Result<()> {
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
        reserve = ?config.reserve(),
        "kubelet configured (loops not implemented yet)"
    );

    Ok(())
}
