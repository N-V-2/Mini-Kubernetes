//! Kubelet configuration: command-line flags, each with a `KUBELET_*`
//! environment variable fallback.

use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use common::{Resources, DEFAULT_API_PORT};

/// Default port the kubelet's own HTTP server listens on (see docs/API.md).
pub const DEFAULT_KUBELET_PORT: u16 = 10250;

#[derive(Parser, Debug, Clone)]
#[command(
    name = "kubelet",
    version,
    about = "Mini-Kubernetes worker agent: registers the node, sends heartbeats and runs pods in Docker"
)]
pub struct Config {
    /// Unique name of this node, e.g. "worker-1".
    #[arg(long, env = "KUBELET_NODE_NAME")]
    pub node_name: String,

    /// Base URL of the API server.
    #[arg(long, env = "KUBELET_API_SERVER", default_value_t = format!("http://127.0.0.1:{DEFAULT_API_PORT}"))]
    pub api_server: String,

    /// Address the kubelet's HTTP server (healthz, logs) binds to.
    #[arg(long, env = "KUBELET_LISTEN_ADDR", default_value_t = SocketAddr::from(([0, 0, 0, 0], DEFAULT_KUBELET_PORT)))]
    pub listen_addr: SocketAddr,

    /// "host:port" the API server uses to reach this kubelet (stored as the
    /// node's address). Defaults to 127.0.0.1 plus the listen port.
    #[arg(long, env = "KUBELET_ADVERTISE_ADDR")]
    pub advertise_addr: Option<String>,

    /// How often to send a heartbeat, e.g. "5s", "500ms" or "5".
    // Default matches `common::HEARTBEAT_INTERVAL_SECS` (checked by a test).
    #[arg(long, env = "KUBELET_HEARTBEAT_INTERVAL", default_value = "5s", value_parser = parse_duration)]
    pub heartbeat_interval: Duration,

    /// How often to sync pods with Docker, e.g. "2s".
    #[arg(long, env = "KUBELET_SYNC_INTERVAL", default_value = "2s", value_parser = parse_duration)]
    pub sync_interval: Duration,

    /// CPU (millicores) kept back for the OS and the kubelet; not offered to pods.
    #[arg(long, env = "KUBELET_RESERVE_CPU_MILLIS", default_value_t = 100)]
    pub reserve_cpu_millis: u32,

    /// Memory (MB) kept back for the OS and the kubelet; not offered to pods.
    #[arg(long, env = "KUBELET_RESERVE_MEMORY_MB", default_value_t = 256)]
    pub reserve_memory_mb: u32,

    /// Report exactly this much CPU (millicores) instead of measuring it
    /// (the reserve is not subtracted). For demos, e.g. 2000.
    #[arg(long, env = "KUBELET_CAPACITY_CPU_MILLIS")]
    pub capacity_cpu_millis: Option<u32>,

    /// Report exactly this much memory (MB) instead of measuring it
    /// (the reserve is not subtracted). For demos, e.g. 2048.
    #[arg(long, env = "KUBELET_CAPACITY_MEMORY_MB")]
    pub capacity_memory_mb: Option<u32>,
}

impl Config {
    /// The address to register with the API server.
    pub fn advertise_addr(&self) -> String {
        self.advertise_addr
            .clone()
            .unwrap_or_else(|| format!("127.0.0.1:{}", self.listen_addr.port()))
    }

    /// Resources reserved for the host, subtracted from the reported capacity.
    pub fn reserve(&self) -> Resources {
        Resources::new(self.reserve_cpu_millis, self.reserve_memory_mb)
    }

    /// API server URL without a trailing slash, so paths can be appended.
    pub fn api_base(&self) -> &str {
        self.api_server.trim_end_matches('/')
    }
}

/// Parses "5s", "500ms", "2m" or a bare number of seconds ("5").
fn parse_duration(text: &str) -> Result<Duration, String> {
    let text = text.trim();
    let (number, unit) = match text.find(|c: char| !c.is_ascii_digit()) {
        Some(split) => text.split_at(split),
        None => (text, "s"),
    };
    let value: u64 = number
        .parse()
        .map_err(|_| format!("invalid duration '{text}': expected e.g. 5s, 500ms, 2m"))?;
    let duration = match unit {
        "ms" => Duration::from_millis(value),
        "s" => Duration::from_secs(value),
        "m" => Duration::from_secs(value * 60),
        _ => return Err(format!("invalid duration unit in '{text}': use ms, s or m")),
    };
    if duration.is_zero() {
        return Err("duration must be greater than zero".to_string());
    }
    Ok(duration)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Config {
        let mut full = vec!["kubelet"];
        full.extend_from_slice(args);
        Config::try_parse_from(full).expect("valid arguments")
    }

    #[test]
    fn defaults() {
        let config = parse(&["--node-name", "worker-1"]);
        assert_eq!(config.api_base(), "http://127.0.0.1:6443");
        assert_eq!(config.listen_addr.port(), 10250);
        assert_eq!(config.advertise_addr(), "127.0.0.1:10250");
        assert_eq!(
            config.heartbeat_interval,
            Duration::from_secs(common::HEARTBEAT_INTERVAL_SECS)
        );
        assert_eq!(config.sync_interval, Duration::from_secs(2));
        assert_eq!(config.reserve(), Resources::new(100, 256));
        assert_eq!(config.capacity_cpu_millis, None);
        assert_eq!(config.capacity_memory_mb, None);
    }

    #[test]
    fn capacity_overrides() {
        let config = parse(&[
            "--node-name",
            "w",
            "--capacity-cpu-millis",
            "2000",
            "--capacity-memory-mb",
            "2048",
        ]);
        assert_eq!(config.capacity_cpu_millis, Some(2000));
        assert_eq!(config.capacity_memory_mb, Some(2048));
    }

    #[test]
    fn flags_override_defaults() {
        let config = parse(&[
            "--node-name",
            "worker-2",
            "--api-server",
            "http://10.0.0.1:6443/",
            "--listen-addr",
            "0.0.0.0:10252",
            "--advertise-addr",
            "10.0.0.12:10252",
            "--heartbeat-interval",
            "500ms",
            "--sync-interval",
            "3",
            "--reserve-cpu-millis",
            "0",
            "--reserve-memory-mb",
            "512",
        ]);
        assert_eq!(config.api_base(), "http://10.0.0.1:6443");
        assert_eq!(config.advertise_addr(), "10.0.0.12:10252");
        assert_eq!(config.heartbeat_interval, Duration::from_millis(500));
        assert_eq!(config.sync_interval, Duration::from_secs(3));
        assert_eq!(config.reserve(), Resources::new(0, 512));
    }

    #[test]
    fn advertise_defaults_to_listen_port() {
        let config = parse(&["--node-name", "w", "--listen-addr", "0.0.0.0:10251"]);
        assert_eq!(config.advertise_addr(), "127.0.0.1:10251");
    }

    #[test]
    fn node_name_is_required() {
        assert!(Config::try_parse_from(["kubelet"]).is_err());
    }

    #[test]
    fn duration_parsing() {
        assert_eq!(parse_duration("5s"), Ok(Duration::from_secs(5)));
        assert_eq!(parse_duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(parse_duration("2m"), Ok(Duration::from_secs(120)));
        assert_eq!(parse_duration("7"), Ok(Duration::from_secs(7)));
        assert!(parse_duration("0s").is_err());
        assert!(parse_duration("5h").is_err());
        assert!(parse_duration("abc").is_err());
        assert!(parse_duration("").is_err());
    }
}
