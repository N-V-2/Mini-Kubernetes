//! [`ContainerRuntime`] backed by the Docker Engine API (via `bollard`).

use std::collections::HashMap;

use async_trait::async_trait;
use bollard::container::{
    Config, CreateContainerOptions, ListContainersOptions, LogsOptions, RemoveContainerOptions,
    StopContainerOptions,
};
use bollard::errors::Error as BollardError;
use bollard::image::CreateImageOptions;
use bollard::models::{ContainerStateStatusEnum, HostConfig, PortBinding};
use bollard::Docker;
use common::{Pod, Resources};
use futures_util::StreamExt;

use super::{
    always_pull, container_name, env_list, labels, memory_bytes, nano_cpus, split_image,
    ContainerRuntime, ContainerState, ManagedContainer, PortMapping, Result, RuntimeError,
    LABEL_MANAGED, LABEL_NODE, LABEL_POD_ID,
};

/// Runs pods as Docker containers on the local Docker daemon.
#[derive(Clone)]
pub struct DockerRuntime {
    docker: Docker,
    /// This kubelet's node name; containers are labelled and listed with it.
    node: String,
}

impl DockerRuntime {
    /// Connects to the local Docker daemon (`DOCKER_HOST`, or the default
    /// socket). Connecting is lazy: use [`DockerRuntime::ping`] to check it.
    pub fn connect(node: impl Into<String>) -> Result<Self> {
        let docker = Docker::connect_with_local_defaults().map_err(docker_error)?;
        Ok(Self {
            docker,
            node: node.into(),
        })
    }

    /// Checks that the Docker daemon answers.
    pub async fn ping(&self) -> Result<()> {
        self.docker.ping().await.map_err(docker_error)?;
        Ok(())
    }

    /// CPUs and memory available to containers, as Docker reports them
    /// (`docker info`: NCPU, MemTotal). On Linux that's the machine; with
    /// Docker Desktop (macOS/Windows) it's Docker's VM, which is what pods
    /// can actually use.
    pub async fn host_resources(&self) -> Result<Resources> {
        let info = self.docker.info().await.map_err(docker_error)?;
        match (info.ncpu, info.mem_total) {
            (Some(cpus), Some(bytes)) if cpus > 0 && bytes > 0 => Ok(Resources::new(
                u32::try_from(cpus.saturating_mul(1000)).unwrap_or(u32::MAX),
                u32::try_from(bytes / (1024 * 1024)).unwrap_or(u32::MAX),
            )),
            _ => Err(RuntimeError::Docker(
                "docker info did not report NCPU/MemTotal".to_string(),
            )),
        }
    }

    /// `create_and_start`, with an optional command override. Pods have no
    /// command field; tests use the override to run e.g. `sh -c "exit 3"`.
    pub(crate) async fn create_and_start_with_cmd(
        &self,
        pod: &Pod,
        cmd: Option<Vec<String>>,
    ) -> Result<String> {
        let name = container_name(&pod.id);
        let config = self.container_config(pod, cmd);

        let id = match self.create(&name, config.clone()).await {
            Ok(id) => id,
            // A container with this name is left over from an earlier attempt
            // (e.g. the kubelet died between create and start). Replace it so
            // the pod never has two containers.
            Err(e) if status_code(&e) == Some(409) => {
                tracing::warn!(pod = %pod.id, container = %name, "replacing leftover container");
                self.remove(&name).await?;
                self.create(&name, config).await.map_err(docker_error)?
            }
            Err(e) => return Err(docker_error(e)),
        };

        if let Err(e) = self.docker.start_container::<String>(&id, None).await {
            // Don't leave a created-but-never-started container behind.
            if let Err(remove_error) = self.remove(&id).await {
                tracing::warn!(container_id = %id, error = %remove_error, "cleanup after failed start");
            }
            return Err(RuntimeError::StartFailed(docker_message(&e)));
        }
        Ok(id)
    }

    fn container_config(&self, pod: &Pod, cmd: Option<Vec<String>>) -> Config<String> {
        let spec = &pod.spec;

        // Publish each container port on a host port Docker picks (an empty
        // HostPort means "any free port"), so replicas on one node never clash.
        let port_keys: Vec<String> = spec.ports.iter().map(|p| format!("{p}/tcp")).collect();
        let exposed_ports = (!port_keys.is_empty()).then(|| {
            port_keys
                .iter()
                .map(|key| (key.clone(), HashMap::new()))
                .collect()
        });
        let port_bindings = (!port_keys.is_empty()).then(|| {
            port_keys
                .iter()
                .map(|key| {
                    let any_port = PortBinding {
                        host_ip: None,
                        host_port: Some(String::new()),
                    };
                    (key.clone(), Some(vec![any_port]))
                })
                .collect()
        });

        // 0 means "no limit" to Docker. Swap is capped at the memory limit so
        // a container can't escape its limit by swapping (and gets OOM-killed).
        let memory = memory_bytes(spec.resources.memory_mb);
        let host_config = HostConfig {
            nano_cpus: Some(nano_cpus(spec.resources.cpu_millis)),
            memory: (memory > 0).then_some(memory),
            memory_swap: (memory > 0).then_some(memory),
            port_bindings,
            ..Default::default()
        };

        Config {
            image: Some(spec.image.clone()),
            env: Some(env_list(&spec.env)),
            cmd,
            labels: Some(labels(&self.node, &pod.id)),
            exposed_ports,
            host_config: Some(host_config),
            ..Default::default()
        }
    }

    async fn create(
        &self,
        name: &str,
        config: Config<String>,
    ) -> std::result::Result<String, BollardError> {
        let options = CreateContainerOptions {
            name: name.to_string(),
            platform: None,
        };
        let response = self.docker.create_container(Some(options), config).await?;
        Ok(response.id)
    }

    /// Force-removes a container (stopping it if needed). Gone already = Ok.
    async fn remove(&self, id_or_name: &str) -> Result<()> {
        let options = RemoveContainerOptions {
            force: true,
            ..Default::default()
        };
        match self
            .docker
            .remove_container(id_or_name, Some(options))
            .await
        {
            Ok(()) => Ok(()),
            // 404: already gone. 409: removal already in progress.
            Err(e) if matches!(status_code(&e), Some(404 | 409)) => Ok(()),
            Err(e) => Err(docker_error(e)),
        }
    }
}

#[async_trait]
impl ContainerRuntime for DockerRuntime {
    async fn pull_image(&self, image: &str) -> Result<()> {
        if !always_pull(image) {
            match self.docker.inspect_image(image).await {
                Ok(_) => return Ok(()), // already present
                Err(e) if status_code(&e) == Some(404) => {}
                Err(e) => return Err(docker_error(e)),
            }
        }

        let (repository, tag) = split_image(image);
        let options = CreateImageOptions {
            from_image: repository.to_string(),
            tag: tag.to_string(),
            ..Default::default()
        };
        tracing::info!(image, "pulling image");
        let mut progress = self.docker.create_image(Some(options), None, None);
        while let Some(item) = progress.next().await {
            match item {
                Ok(info) => {
                    if let Some(error) = info.error {
                        return Err(RuntimeError::ImagePull(format!("pulling {image}: {error}")));
                    }
                }
                Err(e) => {
                    return Err(RuntimeError::ImagePull(format!(
                        "pulling {image}: {}",
                        docker_message(&e)
                    )))
                }
            }
        }
        Ok(())
    }

    async fn create_and_start(&self, pod: &Pod) -> Result<String> {
        self.create_and_start_with_cmd(pod, None).await
    }

    async fn stop_and_remove(&self, container_id: &str, grace_secs: Option<u64>) -> Result<()> {
        // No grace given: Docker's own default (10 s, or the image's StopTimeout).
        let options = grace_secs.map(|secs| StopContainerOptions {
            t: i64::try_from(secs).unwrap_or(i64::MAX),
        });
        match self.docker.stop_container(container_id, options).await {
            Ok(()) => {}
            Err(e) => match status_code(&e) {
                Some(304) => {}             // already stopped
                Some(404) => return Ok(()), // already gone
                _ => return Err(docker_error(e)),
            },
        }
        self.remove(container_id).await
    }

    async fn list_managed(&self) -> Result<Vec<ManagedContainer>> {
        let filters = HashMap::from([(
            "label".to_string(),
            vec![
                format!("{LABEL_MANAGED}=true"),
                format!("{LABEL_NODE}={}", self.node),
            ],
        )]);
        let options = ListContainersOptions {
            all: true,
            filters,
            ..Default::default()
        };
        let summaries = self
            .docker
            .list_containers(Some(options))
            .await
            .map_err(docker_error)?;

        let mut containers = Vec::with_capacity(summaries.len());
        for summary in summaries {
            let Some(container_id) = summary.id else {
                continue;
            };
            let Some(pod_id) = summary
                .labels
                .as_ref()
                .and_then(|labels| labels.get(LABEL_POD_ID))
                .cloned()
            else {
                continue;
            };

            // The list only has a status string; exit code and OOM need an
            // inspect, which we only pay for containers that aren't running.
            let state = if summary.state.as_deref() == Some("running") {
                ContainerState::Running
            } else {
                match self.inspect(&container_id).await {
                    Ok(state) => state,
                    Err(RuntimeError::NotFound(_)) => continue, // removed meanwhile
                    Err(e) => return Err(e),
                }
            };

            let mut ports: Vec<PortMapping> = summary
                .ports
                .unwrap_or_default()
                .iter()
                .filter_map(|port| {
                    Some(PortMapping {
                        container_port: port.private_port,
                        host_port: port.public_port?,
                    })
                })
                .collect();
            // Docker lists each binding once for IPv4 and once for IPv6.
            ports.sort_by_key(|p| (p.container_port, p.host_port));
            ports.dedup();

            containers.push(ManagedContainer {
                container_id,
                pod_id,
                state,
                created: summary.created.unwrap_or(0),
                ports,
            });
        }
        Ok(containers)
    }

    async fn inspect(&self, container_id: &str) -> Result<ContainerState> {
        let details = self
            .docker
            .inspect_container(container_id, None)
            .await
            .map_err(|e| not_found_or(e, container_id))?;

        let Some(state) = details.state else {
            return Ok(ContainerState::Other("unknown".to_string()));
        };
        Ok(match state.status {
            Some(ContainerStateStatusEnum::RUNNING) => ContainerState::Running,
            Some(ContainerStateStatusEnum::EXITED | ContainerStateStatusEnum::DEAD) => {
                ContainerState::Exited {
                    exit_code: state.exit_code.unwrap_or(-1),
                    oom_killed: state.oom_killed.unwrap_or(false),
                    error: state.error.filter(|e| !e.is_empty()),
                }
            }
            Some(other) => ContainerState::Other(other.to_string()),
            None if state.running == Some(true) => ContainerState::Running,
            None => ContainerState::Other("unknown".to_string()),
        })
    }

    async fn logs(&self, container_id: &str, tail: Option<usize>) -> Result<String> {
        let options = LogsOptions {
            stdout: true,
            stderr: true,
            tail: tail.map_or_else(|| "all".to_string(), |n| n.to_string()),
            ..Default::default()
        };
        let mut stream = self.docker.logs(container_id, Some(options));
        let mut text = String::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| not_found_or(e, container_id))?;
            text.push_str(&String::from_utf8_lossy(&chunk.into_bytes()));
        }
        Ok(text)
    }
}

/// HTTP status of a Docker API error, if it was one.
fn status_code(error: &BollardError) -> Option<u16> {
    match error {
        BollardError::DockerResponseServerError { status_code, .. } => Some(*status_code),
        _ => None,
    }
}

/// Docker's own message for API errors (clearer than bollard's wrapper).
fn docker_message(error: &BollardError) -> String {
    match error {
        BollardError::DockerResponseServerError { message, .. } => message.clone(),
        other => other.to_string(),
    }
}

fn docker_error(error: BollardError) -> RuntimeError {
    RuntimeError::Docker(docker_message(&error))
}

fn not_found_or(error: BollardError, container_id: &str) -> RuntimeError {
    if status_code(&error) == Some(404) {
        RuntimeError::NotFound(container_id.to_string())
    } else {
        docker_error(error)
    }
}

// ---------------------------------------------------------------------------
// Tests against a real Docker daemon. Ignored by default (CI has no Docker):
//     cargo test -p kubelet -- --ignored
// Each test uses its own node name, so it only sees its own containers.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use common::{PodPhase, PodSpec, Resources};

    use super::*;

    const NGINX: &str = "nginx:1.27";
    const ALPINE: &str = "alpine:3.20";

    /// A name no other test (or earlier run) uses. The clock alone is not
    /// enough: tests run in parallel and macOS clocks tick in microseconds.
    fn unique(prefix: &str) -> String {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}-{nanos:x}-{n}")
    }

    fn runtime() -> DockerRuntime {
        DockerRuntime::connect(unique("test-node")).expect("docker client")
    }

    fn pod(image: &str, cpu_millis: u32, memory_mb: u32, ports: Vec<u16>) -> Pod {
        Pod {
            id: unique("test"),
            deployment: None,
            spec: PodSpec {
                image: image.to_string(),
                resources: Resources::new(cpu_millis, memory_mb),
                ports,
                env: BTreeMap::from([("GREETING".to_string(), "hello".to_string())]),
            },
            node: None,
            phase: PodPhase::Pending,
            container_id: None,
            message: None,
            created_at: 0,
        }
    }

    fn sh(script: &str) -> Option<Vec<String>> {
        Some(vec!["sh".into(), "-c".into(), script.into()])
    }

    async fn wait_until_exited(rt: &DockerRuntime, id: &str) -> ContainerState {
        for _ in 0..60 {
            let state = rt.inspect(id).await.expect("inspect");
            if matches!(state, ContainerState::Exited { .. }) {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("container {id} did not exit within 30 s");
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn lifecycle_with_limits_labels_and_ports() {
        let rt = runtime();
        let pod = pod(NGINX, 250, 128, vec![80]);
        rt.pull_image(NGINX).await.expect("pull");

        let id = rt.create_and_start(&pod).await.expect("create");

        // Limits and labels as Docker sees them.
        let details = rt.docker.inspect_container(&id, None).await.unwrap();
        let host = details.host_config.unwrap();
        assert_eq!(host.nano_cpus, Some(250_000_000));
        assert_eq!(host.memory, Some(134_217_728));
        assert_eq!(host.memory_swap, Some(134_217_728));
        assert_eq!(
            details.name.as_deref(),
            Some(&*format!("/minik8s_{}", pod.id))
        );
        let config = details.config.unwrap();
        let container_labels = config.labels.unwrap();
        assert_eq!(container_labels[LABEL_MANAGED], "true");
        assert_eq!(container_labels[LABEL_POD_ID], pod.id);
        assert_eq!(container_labels[LABEL_NODE], rt.node);
        assert!(config.env.unwrap().contains(&"GREETING=hello".to_string()));

        // Listed as ours, running, with port 80 on some free host port.
        let listed = rt.list_managed().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].container_id, id);
        assert_eq!(listed[0].pod_id, pod.id);
        assert_eq!(listed[0].state, ContainerState::Running);
        assert_eq!(listed[0].ports.len(), 1);
        assert_eq!(listed[0].ports[0].container_port, 80);
        assert!(listed[0].ports[0].host_port > 0);

        // Stop + remove, twice (second time it's already gone).
        rt.stop_and_remove(&id, Some(5)).await.expect("stop");
        rt.stop_and_remove(&id, Some(5)).await.expect("stop again");
        assert!(rt.list_managed().await.unwrap().is_empty());
        assert_eq!(
            rt.inspect(&id).await,
            Err(RuntimeError::NotFound(id.clone()))
        );
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn nodes_only_see_their_own_containers() {
        let (a, b) = (runtime(), runtime());
        let pod = pod(ALPINE, 100, 32, vec![]);
        a.pull_image(ALPINE).await.expect("pull");
        let id = a
            .create_and_start_with_cmd(&pod, sh("sleep 30"))
            .await
            .expect("create");

        assert_eq!(a.list_managed().await.unwrap().len(), 1);
        assert!(b.list_managed().await.unwrap().is_empty());

        a.stop_and_remove(&id, Some(0)).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn exit_code_and_logs() {
        let rt = runtime();
        let pod = pod(ALPINE, 100, 32, vec![]);
        rt.pull_image(ALPINE).await.expect("pull");
        let id = rt
            .create_and_start_with_cmd(&pod, sh("echo hello; sleep 0.2; echo world >&2; exit 3"))
            .await
            .expect("create");

        let state = wait_until_exited(&rt, &id).await;
        assert!(
            matches!(
                state,
                ContainerState::Exited {
                    exit_code: 3,
                    oom_killed: false,
                    ..
                }
            ),
            "{state:?}"
        );
        // Exited containers are still listed (the sync loop reports them Failed).
        let listed = rt.list_managed().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].state, state);

        let all = rt.logs(&id, None).await.unwrap();
        assert!(all.contains("hello") && all.contains("world"), "{all:?}");
        assert_eq!(rt.logs(&id, Some(1)).await.unwrap(), "world\n");

        rt.stop_and_remove(&id, Some(0)).await.unwrap();
        assert!(matches!(
            rt.logs(&id, None).await,
            Err(RuntimeError::NotFound(_))
        ));
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn memory_hog_is_oom_killed() {
        let rt = runtime();
        let pod = pod(ALPINE, 100, 16, vec![]);
        rt.pull_image(ALPINE).await.expect("pull");
        // `tail` buffers /dev/zero (no newlines) until it runs out of memory.
        let id = rt
            .create_and_start_with_cmd(&pod, sh("tail /dev/zero"))
            .await
            .expect("create");

        let state = wait_until_exited(&rt, &id).await;
        assert!(
            matches!(
                state,
                ContainerState::Exited {
                    oom_killed: true,
                    ..
                }
            ),
            "{state:?}"
        );
        rt.stop_and_remove(&id, Some(0)).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn host_resources_come_from_docker() {
        let resources = runtime().host_resources().await.expect("docker info");
        assert!(resources.cpu_millis >= 1000, "{resources:?}");
        assert_eq!(resources.cpu_millis % 1000, 0, "whole CPUs");
        assert!(resources.memory_mb >= 256, "{resources:?}");
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn bad_image_is_an_image_pull_error() {
        let rt = runtime();
        let result = rt.pull_image("minik8s-no-such-image-xyz:1.0").await;
        assert!(
            matches!(result, Err(RuntimeError::ImagePull(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn creating_twice_replaces_the_leftover_container() {
        let rt = runtime();
        let pod = pod(ALPINE, 100, 32, vec![]);
        rt.pull_image(ALPINE).await.expect("pull");
        let first = rt
            .create_and_start_with_cmd(&pod, sh("sleep 30"))
            .await
            .unwrap();
        let second = rt
            .create_and_start_with_cmd(&pod, sh("sleep 30"))
            .await
            .unwrap();

        assert_ne!(first, second);
        let listed = rt.list_managed().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].container_id, second);

        rt.stop_and_remove(&second, Some(0)).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs a Docker daemon"]
    async fn failed_start_leaves_nothing_behind() {
        let rt = runtime();
        let pod = pod(ALPINE, 100, 32, vec![]);
        rt.pull_image(ALPINE).await.expect("pull");
        let cmd = Some(vec!["/no/such/binary".to_string()]);
        let result = rt.create_and_start_with_cmd(&pod, cmd).await;

        assert!(
            matches!(result, Err(RuntimeError::StartFailed(_))),
            "{result:?}"
        );
        assert!(rt.list_managed().await.unwrap().is_empty());
    }
}
