//! `mkctl`: the Mini-Kubernetes command-line tool.
//!
//! Owner: Member 1 (Control Plane API, State & CLI)
//! See docs/API.md for the endpoints this component uses.
//!
//! Layout:
//! - `main.rs` (this file): command-line arguments and printing.
//! - `commands.rs`: what each command does.
//! - `client.rs`: the HTTP calls to the API server.
//! - `table.rs`: aligned tables and ages like `2m`.
//!
//! Examples:
//! ```text
//! mkctl apply -f examples/nginx.yaml
//! mkctl get pods --deployment web
//! mkctl get pods --watch
//! mkctl scale deployment web --replicas 5
//! mkctl delete pod web-1a2b3c
//! mkctl logs web-1a2b3c --tail 20
//! ```

mod client;
mod commands;
mod style;
mod table;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use common::Timestamp;

use crate::client::ApiClient;
use crate::commands::CliError;
use crate::style::{Color, Style};

#[derive(Parser)]
#[command(name = "mkctl", version, about = "Control a Mini-Kubernetes cluster")]
struct Cli {
    /// API server address
    #[arg(long, global = true, env = "MKCTL_SERVER", default_value_t = default_server())]
    server: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create or update a deployment from a YAML manifest
    Apply {
        /// The manifest file, e.g. examples/nginx.yaml
        #[arg(short = 'f', long = "filename", value_name = "FILE")]
        file: PathBuf,
    },
    /// List nodes, pods or deployments
    Get {
        #[command(subcommand)]
        resource: GetResource,
    },
    /// Change how many replicas a deployment runs
    Scale {
        #[command(subcommand)]
        resource: ScaleResource,
    },
    /// Delete a deployment (and its pods) or a single pod
    Delete {
        #[command(subcommand)]
        resource: DeleteResource,
    },
    /// Print a pod's container logs
    Logs {
        /// The pod id, e.g. web-1a2b3c
        id: String,
        /// Only the last N lines
        #[arg(long, value_name = "N")]
        tail: Option<usize>,
    },
}

#[derive(Subcommand)]
enum GetResource {
    /// List nodes
    #[command(visible_alias = "node")]
    Nodes,
    /// List pods
    #[command(visible_aliases = ["pod", "po"])]
    Pods {
        /// Only pods of this deployment
        #[arg(long)]
        deployment: Option<String>,
        /// Keep running and print a line each time a pod changes (Ctrl-C to stop)
        #[arg(short = 'w', long)]
        watch: bool,
    },
    /// List deployments
    #[command(visible_aliases = ["deployment", "deploy"])]
    Deployments,
}

#[derive(Subcommand)]
enum ScaleResource {
    /// Scale a deployment
    #[command(visible_alias = "deploy")]
    Deployment {
        name: String,
        /// The new number of replicas
        #[arg(long)]
        replicas: u32,
    },
}

#[derive(Subcommand)]
enum DeleteResource {
    /// Delete a deployment and its pods
    #[command(visible_alias = "deploy")]
    Deployment { name: String },
    /// Delete one pod (its deployment will create a replacement)
    #[command(visible_alias = "po")]
    Pod { id: String },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(output) => {
            print!("{output}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{} {err}", Style::for_stderr().paint("error:", Color::Red));
            ExitCode::FAILURE
        }
    }
}

/// Runs one command and returns what to print.
fn run(cli: Cli) -> Result<String, CliError> {
    let client = ApiClient::new(&cli.server)?;
    let style = Style::for_stdout();
    match cli.command {
        Command::Apply { file } => commands::apply(&client, &file),
        Command::Get { resource } => match resource {
            GetResource::Nodes => commands::get_nodes(&client, now_millis(), style),
            GetResource::Pods {
                deployment,
                watch: false,
            } => commands::get_pods(&client, deployment.as_deref(), now_millis(), style),
            GetResource::Pods {
                deployment,
                watch: true,
            } => {
                // A watch prints as it goes instead of returning its output.
                let mut out = std::io::stdout();
                commands::watch_pods(
                    &client,
                    deployment.as_deref(),
                    now_millis(),
                    style,
                    &mut out,
                )?;
                Ok(String::new())
            }
            GetResource::Deployments => commands::get_deployments(&client, style),
        },
        Command::Scale { resource } => match resource {
            ScaleResource::Deployment { name, replicas } => {
                commands::scale_deployment(&client, &name, replicas)
            }
        },
        Command::Delete { resource } => match resource {
            DeleteResource::Deployment { name } => commands::delete_deployment(&client, &name),
            DeleteResource::Pod { id } => commands::delete_pod(&client, &id),
        },
        Command::Logs { id, tail } => commands::logs(&client, &id, tail),
    }
}

fn default_server() -> String {
    format!("http://127.0.0.1:{}", common::DEFAULT_API_PORT)
}

/// The current time as Unix milliseconds (to show ages like `2m`).
fn now_millis() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as Timestamp)
        // Only fails if the system clock is set before 1970.
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn command_line_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn kubectl_style_arguments_parse() {
        let cli = Cli::try_parse_from(["mkctl", "scale", "deployment", "web", "--replicas", "5"])
            .unwrap();
        assert!(matches!(
            cli.command,
            Command::Scale {
                resource: ScaleResource::Deployment { ref name, replicas: 5 }
            } if name == "web"
        ));

        let cli = Cli::try_parse_from(["mkctl", "get", "po", "--deployment", "web"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Get {
                resource: GetResource::Pods { deployment: Some(ref d), watch: false }
            } if d == "web"
        ));

        let cli = Cli::try_parse_from(["mkctl", "get", "pods", "-w"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Get {
                resource: GetResource::Pods {
                    deployment: None,
                    watch: true
                }
            }
        ));

        let cli = Cli::try_parse_from(["mkctl", "apply", "-f", "x.yaml"]).unwrap();
        assert!(
            matches!(cli.command, Command::Apply { ref file } if file == &PathBuf::from("x.yaml"))
        );
    }

    #[test]
    fn logs_takes_a_pod_id_and_optional_tail() {
        let cli = Cli::try_parse_from(["mkctl", "logs", "web-1a", "--tail", "20"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Logs { ref id, tail: Some(20) } if id == "web-1a"
        ));
        let cli = Cli::try_parse_from(["mkctl", "logs", "web-1a"]).unwrap();
        assert!(matches!(cli.command, Command::Logs { tail: None, .. }));
        assert!(Cli::try_parse_from(["mkctl", "logs"]).is_err());
    }

    #[test]
    fn server_flag_works_after_the_subcommand() {
        let cli =
            Cli::try_parse_from(["mkctl", "get", "nodes", "--server", "10.0.0.10:6443"]).unwrap();
        assert_eq!(cli.server, "10.0.0.10:6443");
    }

    #[test]
    fn negative_or_missing_replicas_is_a_usage_error() {
        assert!(
            Cli::try_parse_from(["mkctl", "scale", "deployment", "web", "--replicas", "-1"])
                .is_err()
        );
        assert!(Cli::try_parse_from(["mkctl", "scale", "deployment", "web"]).is_err());
    }
}
