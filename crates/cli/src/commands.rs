//! What each `mkctl` command does. Each function returns the text to print,
//! so `main.rs` only parses arguments and prints.
//!
//! The `*_table` functions only format data (no HTTP), so they are easy to
//! unit-test with fixed timestamps.

use std::fmt;
use std::io::Write;
use std::path::Path;

use common::{Deployment, Manifest, Node, NodeStatus, Pod, PodPhase, Resources, Timestamp};

use crate::client::{ApiClient, ClientError, PodEvent};
use crate::style::{event_color, node_status_color, phase_color, Color, Style};
use crate::table::{format_age, render_styled};

/// Why a command failed.
#[derive(Debug)]
pub enum CliError {
    /// The request to the API server failed.
    Client(ClientError),
    /// The manifest file could not be read or parsed.
    Manifest(String),
    /// Writing to the terminal failed (e.g. `mkctl ... | head` closed it).
    Output(std::io::Error),
}

impl From<ClientError> for CliError {
    fn from(err: ClientError) -> Self {
        CliError::Client(err)
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliError::Client(err) => write!(f, "{err}"),
            CliError::Manifest(message) => write!(f, "{message}"),
            CliError::Output(err) => write!(f, "cannot write output: {err}"),
        }
    }
}

// ---------------------------------------------------------------------------
// apply
// ---------------------------------------------------------------------------

/// `mkctl apply -f <file>`
pub fn apply(client: &ApiClient, file: &Path) -> Result<String, CliError> {
    let manifest = read_manifest(file)?;
    let deployment = client.apply(&manifest)?;
    Ok(format!(
        "deployment/{} applied ({} {})\n",
        deployment.name,
        deployment.replicas,
        plural(deployment.replicas, "replica", "replicas")
    ))
}

/// Reads a YAML manifest like `examples/nginx.yaml`.
pub fn read_manifest(file: &Path) -> Result<Manifest, CliError> {
    let text = std::fs::read_to_string(file)
        .map_err(|err| CliError::Manifest(format!("cannot read {}: {err}", file.display())))?;
    serde_saphyr::from_str(&text).map_err(|err| {
        // The parser's message starts with its own "error: ", and main.rs
        // already prints one.
        let details = err.to_string();
        let details = details.strip_prefix("error: ").unwrap_or(&details);
        CliError::Manifest(format!(
            "{} is not a valid manifest:\n{details}",
            file.display()
        ))
    })
}

// ---------------------------------------------------------------------------
// get
// ---------------------------------------------------------------------------

/// `mkctl get nodes`
pub fn get_nodes(client: &ApiClient, now: Timestamp, style: Style) -> Result<String, CliError> {
    let nodes = client.list_nodes()?;
    if nodes.is_empty() {
        return Ok("No nodes found.\n".to_string());
    }
    Ok(nodes_table(&nodes, now, style))
}

/// `mkctl get pods [--deployment <name>]`
pub fn get_pods(
    client: &ApiClient,
    deployment: Option<&str>,
    now: Timestamp,
    style: Style,
) -> Result<String, CliError> {
    let pods = client.list_pods(deployment)?;
    if pods.is_empty() {
        return Ok(match deployment {
            Some(name) => format!("No pods found for deployment {name}.\n"),
            None => "No pods found.\n".to_string(),
        });
    }
    Ok(pods_table(&pods, now, style))
}

/// `mkctl get pods --watch [--deployment <name>]`: prints the pods like
/// `get pods`, then one line per pod change as it happens, until the user
/// presses Ctrl-C. Lines are written to `out` as they arrive.
pub fn watch_pods(
    client: &ApiClient,
    deployment: Option<&str>,
    now: Timestamp,
    style: Style,
    out: &mut impl Write,
) -> Result<(), CliError> {
    // Open the watch before listing, so a change made in between is not
    // missed (at worst it shows up in the table and again as an event).
    let events = client.watch_pods()?;

    let table = get_pods(client, deployment, now, style)?;
    write!(out, "{table}").map_err(CliError::Output)?;
    out.flush().map_err(CliError::Output)?;

    for event in events {
        let event = event?;
        if deployment.is_some_and(|name| event.object.deployment.as_deref() != Some(name)) {
            continue;
        }
        writeln!(out, "{}", pod_event_line(&event, style)).map_err(CliError::Output)?;
        out.flush().map_err(CliError::Output)?;
    }

    Err(CliError::Client(ClientError::Other(
        "the API server closed the watch connection".to_string(),
    )))
}

/// One line of `get pods --watch` output:
/// `Modified   web-1a2b3c   Running       worker-1`.
pub fn pod_event_line(event: &PodEvent, style: Style) -> String {
    let pod = &event.object;
    let event_type = match event_color(&event.event_type) {
        Some(color) => padded(style, &event.event_type, 8, color),
        None => format!("{:<8}", event.event_type),
    };
    let line = format!(
        "{event_type}   {:<12}   {}   {:<10}   {}",
        pod.id,
        padded(style, phase_name(pod.phase), 11, phase_color(pod.phase)),
        pod.node.as_deref().unwrap_or("<none>"),
        pod.message.as_deref().unwrap_or_default(),
    );
    line.trim_end().to_string()
}

/// `text` coloured, then padded with spaces to `width` characters (the
/// colour codes don't count towards the width).
fn padded(style: Style, text: &str, width: usize, color: Color) -> String {
    let pad = width.saturating_sub(text.chars().count());
    format!("{}{}", style.paint(text, color), " ".repeat(pad))
}

/// `mkctl get deployments`
pub fn get_deployments(client: &ApiClient, style: Style) -> Result<String, CliError> {
    let deployments = client.list_deployments()?;
    if deployments.is_empty() {
        return Ok("No deployments found.\n".to_string());
    }
    // READY needs each deployment's pods, so fetch all pods once.
    let pods = client.list_pods(None)?;
    Ok(deployments_table(&deployments, &pods, style))
}

pub fn nodes_table(nodes: &[Node], now: Timestamp, style: Style) -> String {
    let rows: Vec<Vec<String>> = nodes
        .iter()
        .map(|node| {
            vec![
                node.name.clone(),
                node_status_name(node.status).to_string(),
                format!(
                    "{}/{}",
                    cpu(node.allocatable.cpu_millis),
                    cpu(node.capacity.cpu_millis)
                ),
                format!(
                    "{}/{}",
                    memory(node.allocatable.memory_mb),
                    memory(node.capacity.memory_mb)
                ),
                node.address.clone(),
                format_age(node.last_heartbeat, now),
            ]
        })
        .collect();
    render_styled(
        &[
            "NAME",
            "STATUS",
            "CPU (FREE/TOTAL)",
            "MEMORY (FREE/TOTAL)",
            "ADDRESS",
            "LAST HEARTBEAT",
        ],
        &rows,
        style,
        |column, cell| match (column, cell) {
            (1, "Ready") => Some(node_status_color(NodeStatus::Ready)),
            (1, _) => Some(node_status_color(NodeStatus::NotReady)),
            _ => None,
        },
    )
}

pub fn pods_table(pods: &[Pod], now: Timestamp, style: Style) -> String {
    let rows: Vec<Vec<String>> = pods
        .iter()
        .map(|pod| {
            vec![
                pod.id.clone(),
                phase_name(pod.phase).to_string(),
                pod.node.clone().unwrap_or_else(|| "<none>".to_string()),
                pod.spec.image.clone(),
                format_age(pod.created_at, now),
                pod.message.clone().unwrap_or_default(),
            ]
        })
        .collect();
    render_styled(
        &["NAME", "STATUS", "NODE", "IMAGE", "AGE", "MESSAGE"],
        &rows,
        style,
        |column, cell| match column {
            1 => phase_from_name(cell).map(phase_color),
            2 if cell == "<none>" => Some(Color::Grey),
            _ => None,
        },
    )
}

/// READY is "Running pods / desired replicas", like `kubectl get deployments`.
pub fn deployments_table(deployments: &[Deployment], pods: &[Pod], style: Style) -> String {
    let rows: Vec<Vec<String>> = deployments
        .iter()
        .map(|deployment| {
            let running = pods
                .iter()
                .filter(|pod| pod.deployment.as_deref() == Some(deployment.name.as_str()))
                .filter(|pod| pod.phase == PodPhase::Running)
                .count();
            let resources: Resources = deployment.template.resources;
            vec![
                deployment.name.clone(),
                format!("{running}/{}", deployment.replicas),
                deployment.template.image.clone(),
                cpu(resources.cpu_millis),
                memory(resources.memory_mb),
            ]
        })
        .collect();
    // READY: green when every replica runs, yellow otherwise.
    render_styled(
        &["NAME", "READY", "IMAGE", "CPU", "MEMORY"],
        &rows,
        style,
        |column, cell| match (column, cell.split_once('/')) {
            (1, Some((running, wanted))) if running == wanted => Some(Color::Green),
            (1, Some(_)) => Some(Color::Yellow),
            _ => None,
        },
    )
}

// ---------------------------------------------------------------------------
// logs
// ---------------------------------------------------------------------------

/// `mkctl logs <pod-id> [--tail N]`: the API server fetches them from the
/// kubelet on the pod's node.
pub fn logs(client: &ApiClient, id: &str, tail: Option<usize>) -> Result<String, CliError> {
    Ok(client.pod_logs(id, tail)?)
}

// ---------------------------------------------------------------------------
// scale, delete
// ---------------------------------------------------------------------------

/// `mkctl scale deployment <name> --replicas <n>`
pub fn scale_deployment(client: &ApiClient, name: &str, replicas: u32) -> Result<String, CliError> {
    let deployment = client.scale(name, replicas)?;
    Ok(format!(
        "deployment/{} scaled to {} {}\n",
        deployment.name,
        deployment.replicas,
        plural(deployment.replicas, "replica", "replicas")
    ))
}

/// `mkctl delete deployment <name>`
pub fn delete_deployment(client: &ApiClient, name: &str) -> Result<String, CliError> {
    client.delete_deployment(name)?;
    Ok(format!("deployment/{name} deleted\n"))
}

/// `mkctl delete pod <id>`
pub fn delete_pod(client: &ApiClient, id: &str) -> Result<String, CliError> {
    client.delete_pod(id)?;
    Ok(format!("pod/{id} deleted\n"))
}

// ---------------------------------------------------------------------------
// Small formatting helpers
// ---------------------------------------------------------------------------

fn cpu(millis: u32) -> String {
    format!("{millis}m")
}

fn memory(mb: u32) -> String {
    format!("{mb}MB")
}

fn plural<'a>(count: u32, one: &'a str, many: &'a str) -> &'a str {
    if count == 1 {
        one
    } else {
        many
    }
}

fn phase_name(phase: PodPhase) -> &'static str {
    match phase {
        PodPhase::Pending => "Pending",
        PodPhase::Running => "Running",
        PodPhase::Failed => "Failed",
        PodPhase::Terminating => "Terminating",
    }
}

fn phase_from_name(name: &str) -> Option<PodPhase> {
    [
        PodPhase::Pending,
        PodPhase::Running,
        PodPhase::Failed,
        PodPhase::Terminating,
    ]
    .into_iter()
    .find(|phase| phase_name(*phase) == name)
}

fn node_status_name(status: NodeStatus) -> &'static str {
    match status {
        NodeStatus::Ready => "Ready",
        NodeStatus::NotReady => "NotReady",
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use common::{ManifestKind, PodSpec};

    use super::*;

    const NOW: Timestamp = 10_000_000;

    fn spec(image: &str) -> PodSpec {
        PodSpec {
            image: image.into(),
            resources: Resources::new(250, 128),
            ports: vec![80],
            env: BTreeMap::new(),
        }
    }

    fn pod(id: &str, deployment: &str, node: Option<&str>, phase: PodPhase) -> Pod {
        Pod {
            id: id.into(),
            deployment: Some(deployment.into()),
            spec: spec("nginx:1.27"),
            node: node.map(String::from),
            phase,
            container_id: None,
            message: None,
            created_at: NOW - 125_000, // 2m ago
        }
    }

    /// A path to a file in the repository's `examples/` directory.
    fn example(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples")
            .join(name)
    }

    #[test]
    fn example_manifest_parses() {
        let manifest = read_manifest(&example("nginx.yaml")).unwrap();
        assert_eq!(manifest.kind, ManifestKind::Deployment);
        assert_eq!(manifest.name, "web");
        assert_eq!(manifest.replicas, 3);
        assert_eq!(manifest.image, "nginx:1.27");
        assert_eq!(manifest.resources, Resources::new(250, 128));
        assert_eq!(manifest.ports, vec![80]);
        assert_eq!(
            manifest.env.get("GREETING").map(String::as_str),
            Some("hello")
        );
    }

    #[test]
    fn missing_or_invalid_manifest_names_the_file() {
        let missing = read_manifest(Path::new("no/such/file.yaml")).unwrap_err();
        assert!(missing
            .to_string()
            .contains("cannot read no/such/file.yaml"));

        // Cargo.toml exists but is not a manifest.
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let invalid = read_manifest(&path).unwrap_err().to_string();
        assert!(invalid.contains("is not a valid manifest"), "{invalid}");
    }

    #[test]
    fn nodes_table_shows_free_and_total_resources() {
        let node = Node {
            name: "worker-1".into(),
            address: "10.0.0.11:10250".into(),
            capacity: Resources::new(2000, 2048),
            allocatable: Resources::new(1750, 1920),
            status: NodeStatus::Ready,
            last_heartbeat: NOW - 3_000,
        };
        assert_eq!(
            nodes_table(&[node], NOW, Style::PLAIN),
            "NAME       STATUS   CPU (FREE/TOTAL)   MEMORY (FREE/TOTAL)   ADDRESS           LAST HEARTBEAT\n\
             worker-1   Ready    1750m/2000m        1920MB/2048MB         10.0.0.11:10250   3s\n"
        );
    }

    #[test]
    fn pods_table_shows_none_for_unscheduled_and_the_message() {
        let mut failed = pod("web-2b", "web", Some("worker-2"), PodPhase::Failed);
        failed.message = Some("exit code 1".into());
        let pods = [
            pod("web-1a", "web", Some("worker-1"), PodPhase::Running),
            failed,
            pod("web-3c", "web", None, PodPhase::Pending),
        ];
        assert_eq!(
            pods_table(&pods, NOW, Style::PLAIN),
            "NAME     STATUS    NODE       IMAGE        AGE   MESSAGE\n\
             web-1a   Running   worker-1   nginx:1.27   2m\n\
             web-2b   Failed    worker-2   nginx:1.27   2m    exit code 1\n\
             web-3c   Pending   <none>     nginx:1.27   2m\n"
        );
    }

    #[test]
    fn pod_event_line_shows_type_pod_and_message() {
        let mut failed = pod("web-1a2b3c", "web", Some("worker-1"), PodPhase::Failed);
        failed.message = Some("exit code 1".into());
        let event = PodEvent {
            event_type: "Modified".into(),
            object: failed,
        };
        assert_eq!(
            pod_event_line(&event, Style::PLAIN),
            "Modified   web-1a2b3c     Failed        worker-1     exit code 1"
        );

        let event = PodEvent {
            event_type: "Added".into(),
            object: pod("web-9f8e7d", "web", None, PodPhase::Pending),
        };
        assert_eq!(
            pod_event_line(&event, Style::PLAIN),
            "Added      web-9f8e7d     Pending       <none>"
        );
    }

    #[test]
    fn deployments_table_counts_only_running_pods_of_each_deployment() {
        let deployments = [
            Deployment {
                name: "api".into(),
                replicas: 1,
                template: spec("api:2"),
            },
            Deployment {
                name: "web".into(),
                replicas: 3,
                template: spec("nginx:1.27"),
            },
        ];
        let pods = [
            pod("web-1", "web", Some("worker-1"), PodPhase::Running),
            pod("web-2", "web", Some("worker-2"), PodPhase::Running),
            pod("web-3", "web", None, PodPhase::Pending),
            pod("web-4", "web", Some("worker-1"), PodPhase::Terminating),
            pod("other-1", "other", Some("worker-1"), PodPhase::Running),
        ];
        assert_eq!(
            deployments_table(&deployments, &pods, Style::PLAIN),
            "NAME   READY   IMAGE        CPU    MEMORY\n\
             api    0/1     api:2        250m   128MB\n\
             web    2/3     nginx:1.27   250m   128MB\n"
        );
    }

    #[test]
    fn colored_pods_table_colors_status_and_keeps_alignment() {
        let pods = [
            pod("web-1a", "web", Some("worker-1"), PodPhase::Running),
            pod("web-3c", "web", None, PodPhase::Pending),
        ];
        let colored = pods_table(&pods, NOW, Style::COLOR);
        assert!(colored.contains("\x1b[32mRunning\x1b[0m"), "{colored:?}");
        assert!(colored.contains("\x1b[33mPending\x1b[0m"), "{colored:?}");
        assert!(colored.contains("\x1b[90m<none>\x1b[0m"), "{colored:?}");
        // Removing the colour codes gives exactly the plain table.
        assert_eq!(strip_ansi(&colored), pods_table(&pods, NOW, Style::PLAIN));
    }

    #[test]
    fn colored_event_line_keeps_columns() {
        let event = PodEvent {
            event_type: "Deleted".into(),
            object: pod("web-1a2b3c", "web", Some("worker-1"), PodPhase::Terminating),
        };
        let colored = pod_event_line(&event, Style::COLOR);
        assert!(
            colored.starts_with("\x1b[1;31mDeleted\x1b[0m"),
            "{colored:?}"
        );
        assert_eq!(strip_ansi(&colored), pod_event_line(&event, Style::PLAIN));
    }

    fn strip_ansi(text: &str) -> String {
        let mut out = String::new();
        let mut chars = text.chars();
        while let Some(c) = chars.next() {
            if c == '\x1b' {
                for c in chars.by_ref() {
                    if c == 'm' {
                        break;
                    }
                }
            } else {
                out.push(c);
            }
        }
        out
    }
}
