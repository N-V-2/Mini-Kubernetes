//! `apiserver` binary: reads config, opens the state store and serves the
//! HTTP API built by the `apiserver` library.

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use apiserver::store::Store;
use apiserver::AppState;
use clap::Parser;
use tracing_subscriber::EnvFilter;

/// Mini-Kubernetes API server.
///
/// Every flag can also be set with the environment variable shown in --help.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Config {
    /// TCP port to listen on (all interfaces).
    #[arg(long, env = "APISERVER_PORT", default_value_t = common::DEFAULT_API_PORT)]
    port: u16,

    /// Path to the SQLite database file. Created if it doesn't exist.
    #[arg(long, env = "APISERVER_DB", default_value = "./mini-k8s.db")]
    db: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Log level comes from RUST_LOG (e.g. RUST_LOG=debug); default is info.
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let config = Config::parse();

    let store = Store::open(&config.db)
        .with_context(|| format!("could not open database {}", config.db.display()))?;
    let app = apiserver::router(AppState { store });

    // 0.0.0.0 so kubelets on other machines can reach us.
    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("could not listen on {addr}"))?;

    tracing::info!(%addr, db = %config.db.display(), "apiserver listening");
    axum::serve(listener, app).await?;
    Ok(())
}
