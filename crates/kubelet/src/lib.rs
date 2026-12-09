//! Worker node agent: heartbeats, pod sync and Docker container runtime.
//!
//! See docs/API.md for the endpoints this component uses.
//!
//! Layout:
//! - [`config`]: command-line flags / `KUBELET_*` environment variables.
//! - [`api_client`]: HTTP client for the API server (timeouts, status codes
//!   mapped to outcomes, backoff).
//! - [`heartbeat`]: capacity measurement, node registration and the
//!   heartbeat loop.
//! - [`runtime`]: the `ContainerRuntime` trait, the Docker implementation and
//!   an in-memory fake for tests.
//! - [`sync`]: pod reconciliation: `plan()` decides what to start, stop and
//!   report so Docker matches the API server; `SyncLoop` carries it out.
//! - [`server`]: the kubelet's HTTP API (`/healthz`, container logs for
//!   `mkctl logs`).
//!
//! The `kubelet` binary (`main.rs`) only wires these together.

pub mod api_client;
pub mod config;
pub mod heartbeat;
pub mod runtime;
pub mod server;
pub mod sync;
