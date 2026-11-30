//! `apiserver` binary: opens the state store and serves the REST API.
//!
//! Environment:
//! - `MINIK8S_DB`: path to the SQLite file (default `mini-k8s.db`).

use std::net::SocketAddr;

use apiserver::store::Store;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let db_path = std::env::var("MINIK8S_DB").unwrap_or_else(|_| "mini-k8s.db".to_string());
    let store = Store::open(&db_path)?;

    let addr = SocketAddr::from(([0, 0, 0, 0], common::DEFAULT_API_PORT));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("apiserver listening on {addr} (state: {db_path})");

    axum::serve(listener, apiserver::router(store)).await?;
    Ok(())
}
