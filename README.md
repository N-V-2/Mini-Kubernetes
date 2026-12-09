# Mini-Kubernetes

A small container orchestrator in Rust that implements the core mechanics
of Kubernetes. It has an API server with a SQLite state store, a scheduler,
a controller manager, node failure detection, and a kubelet that runs
containers through Docker.

What it can do:

- `mkctl apply -f examples/hello.yaml` deploys a multi-replica app across
  3 worker nodes.
- `mkctl scale` changes the number of replicas up or down.
- Kill a container or stop a worker, and the cluster notices and puts the
  pods back on healthy nodes by itself.


## Architecture

```
mkctl (CLI) ──REST──▶ apiserver ◀──REST── controlplane (scheduler, controller, node monitor)
                         │  ▲
                   SQLite│  │REST (register, heartbeat, pod sync, status)
                         ▼  │
                       kubelet ×3 ──Docker API──▶ containers
```

- The **API server is the only component that uses SQLite.** Everything
  else talks to it over HTTP/JSON on port `6443`.
- The control plane and the kubelets **poll** the API server. `GET /watch`
  is a server-sent events stream that `mkctl get pods --watch` uses.
- The API server reaches a kubelet only to fetch container logs (port
  `10250`).
- The full REST contract is in [`docs/API.md`](docs/API.md), and the
  shared types are in [`crates/common`](crates/common/src/lib.rs).

## Layout

| Path | What | Owner |
|---|---|---|
| `crates/common` | Shared types: Pod, Node, Deployment, API bodies, constants | Everyone (review together) |
| `crates/apiserver` | REST API, SQLite state store, `/watch`, log proxy | Member 1 |
| `crates/cli` | `mkctl` command-line tool | Member 1 |
| `crates/controlplane` | Scheduler, controller manager, node monitor | Member 2 |
| `crates/kubelet` | Worker agent: registration, heartbeats, pod sync, Docker runtime, logs | Member 3 |
| `docs/API.md` | The REST contract between components | Everyone |
| `examples/` | Manifests for `mkctl apply -f`: `hello.yaml` (demo app), `nginx.yaml` | |
| `scripts/local-cluster.sh` | Whole cluster on one machine (apiserver, controlplane, 3 kubelets) | Member 3 |
| `scripts/demo.sh`, `crates/kubelet/DEMO.md` | The live demo, step by step, and its walkthrough | Member 3 |
| `scripts/smoke-test.sh` | API server + `mkctl` test with fake components | Member 1 |
| `scripts/failover-test.sh`, `scripts/lib.sh` | Failover test (fake or real kubelets) and shared test helpers | Member 2 |

## Requirements

- **Rust 1.95 or newer** (`rustup update stable`). Older versions can't
  build the kubelet's `sysinfo` dependency.
- **Docker**, running, for the kubelet (on Windows use WSL 2).
- **curl** and **jq** for the scripts (`apt install jq` / `brew install jq`).

## Quick start: a 3-node cluster on one machine

`scripts/local-cluster.sh` builds everything, then starts the API server
(fresh database), the control plane and 3 kubelets (`worker-1..3`, 2000m CPU
and 2048 MB each). All of them share your Docker, and each container is
labelled with its node.

```bash
scripts/local-cluster.sh up

target/debug/mkctl get nodes                 # 3 nodes, Ready
target/debug/mkctl apply -f examples/hello.yaml
target/debug/mkctl get pods                  # 3 pods, one per node
curl localhost:<port>                        # host port from the MESSAGE column; answers
                                             # with its own container id
target/debug/mkctl scale deployment hello --replicas 5

docker kill <container>                      # replaced within a few seconds
scripts/local-cluster.sh stop-node worker-2  # NotReady after ~20 s, its pods move
scripts/local-cluster.sh start-node worker-2 # Ready again; its old container is removed

scripts/local-cluster.sh down --clean        # stop everything, remove the containers
```

| `local-cluster.sh` command | What it does |
|---|---|
| `up` | Build, then start everything with a fresh database |
| `status` | What's running, plus `mkctl get nodes` / `get pods` |
| `stop-node NAME` / `start-node NAME` | Stop or start one kubelet (failure demo) |
| `restart-apiserver [SECONDS]` | Stop the API server, wait (default 5 s), start it with the **same** database: the state survives |
| `logs NAME` | Follow a log: `apiserver`, `controlplane` or `worker-N` |
| `down [--clean]` | Stop everything; `--clean` also removes every minik8s container |

Optional settings: `MINIK8S_NODES` (default 3), `MINIK8S_NODE_CPU` (2000),
`MINIK8S_NODE_MEM` (2048), `MINIK8S_CLUSTER_DIR` (logs, pids and database,
default `$TMPDIR/minik8s-cluster`). Kubelet ports are 10251, 10252, … .


## Using `mkctl`

```bash
export MKCTL_SERVER=http://127.0.0.1:6443  # default; or pass --server

mkctl apply -f examples/hello.yaml       # create or update a deployment
mkctl get nodes
mkctl get pods
mkctl get pods --deployment hello
mkctl get pods --watch                   # one line per pod change (Ctrl-C to stop)
mkctl get deployments
mkctl scale deployment hello --replicas 5
mkctl logs <pod-id> --tail 20            # fetched from the kubelet on the pod's node
mkctl delete pod <id>                    # the controller creates a replacement
mkctl delete deployment hello            # and all its pods
```

Output is coloured on a terminal; set `NO_COLOR=1` to turn that off.

A manifest looks like this (`examples/hello.yaml`):

```yaml
kind: Deployment
name: hello
replicas: 3
image: nginxdemos/hello:plain-text
resources:
  cpu_millis: 100   # 0.1 core
  memory_mb: 64
ports:
  - 80
```

Every change is also available as a server-sent events stream:
`curl -N http://127.0.0.1:6443/watch` (or `/watch?kind=Pod|Node|Deployment`).
Each message is `data: {"type":"Added|Modified|Deleted","kind":"Pod|Node|Deployment","object":{...}}`.

## How it works

### API server and state store
- The API server stores nodes, pods and deployments in SQLite, so the state
  survives a restart (`local-cluster.sh restart-apiserver`).
- It keeps each node's `allocatable` (capacity minus the pods that still
  hold resources) up to date.
- It refuses a binding that doesn't fit (`409`).
- Deleting a pod on a healthy node marks it `Terminating`. The record is
  removed once its kubelet reports the container stopped
  (`{"phase":"Terminating","container_id":null}`). On a `NotReady` node, or
  if the pod was never scheduled, the pod is removed at once.

### Scheduler (control plane, every 1 s)
For each `Pending` pod without a node, it picks a node like this:
1. **Filter:** only `Ready` nodes with enough free CPU and memory.
2. **Spread:** prefer the node running the fewest replicas of the same
   deployment, so one dead node takes out as few replicas as possible.
3. **Least loaded:** if that's a tie, prefer the node with the most free
   resources.
4. **Tie-break:** the lowest node name, so the result is always the same.

### Controller manager (control plane, every 2 s)
For each deployment, it compares the desired replica count with the pods
that exist:
- It **creates** pods when there are too few.
- On scale-down it **deletes** pods in this order: crashed pods first, then
  unscheduled ones, then `Pending` ones, then the newest.
- It **deletes and replaces** pods that are `Failed`, on a `NotReady` or
  unknown node, or whose deployment is gone. It never marks pods `Failed`
  itself; only the kubelet reports that.
- **Crash-loop backoff:** the first crash is replaced at once. If a
  deployment keeps crashing, it waits 5, 10, 20, 40, then at most 60 s
  between replacements, and the crashed pod stays visible (and its logs
  readable) while it waits. The wait resets after 2 minutes without a
  crash.

### Node monitor (control plane, every 5 s)
- A node whose last heartbeat is more than 20 s old (`NODE_TIMEOUT_SECS`)
  is marked `NotReady`. With 5 s heartbeats, a dead worker is noticed after
  about 20–25 s, and its pods are moved within a few seconds after that.
- It compares heartbeat times from the API server's clock with its own, so
  **run the control plane on the same machine as the API server.**

### Kubelet (each worker)
- It registers its node and sends a heartbeat every 5 s.
- Every 2 s it syncs: it starts containers for its new pods (pulling the
  image, applying the CPU/memory limits and publishing the ports) and
  reports them `Running` or `Failed`. It stops containers of `Terminating`
  pods and sends the "stopped" signal.
- It removes containers whose pod is gone, for example after the worker
  was down and its pods were moved elsewhere.
- It keeps an exited container until its pod is deleted, so `mkctl logs`
  still works on a crashed pod.
- It serves container logs on port `10250` for the API server.

### Timing in practice (`failover-test.sh --real`)

| Event | Time |
|---|---|
| `apply` → 3 replicas Running | 5–7 s |
| `docker kill` → replacement Running | 5–7 s |
| Worker stopped → `NotReady` | 20–24 s |
| `NotReady` → its pods Running elsewhere | 2–4 s |
| Worker restarted → `Ready`, leftover container removed | 1–2 s |

## Running the components by hand

Use this when the components run on separate machines. Start the API
server and the control plane on the same machine:

```bash
cargo build --workspace

MINIK8S_DB=/path/to/state.db target/debug/apiserver          # port 6443; default DB: ./mini-k8s.db
MINIK8S_API=http://127.0.0.1:6443 target/debug/controlplane  # RUST_LOG=info for more output
target/debug/kubelet --node-name worker-1 \
    --api-server http://<apiserver-host>:6443 \
    --advertise-addr <this-host>:10250
```

Useful kubelet options (each also has a `KUBELET_...` environment
variable; see `kubelet --help`):
- `--listen-addr` (default `0.0.0.0:10250`).
- `--heartbeat-interval` (5s) and `--sync-interval` (2s).
- `--capacity-cpu-millis` / `--capacity-memory-mb`: report a fixed size
  instead of measuring the machine.
- `--reserve-cpu-millis` / `--reserve-memory-mb`: kept back for the OS.

## Testing

```bash
cargo test --workspace                 # unit + integration tests, no Docker needed
scripts/smoke-test.sh                  # API server + mkctl, everything else faked (see below)
scripts/failover-test.sh               # real apiserver + controlplane, 3 fake kubelets, ~1 min
scripts/failover-test.sh --real        # the whole real cluster with Docker, ~75 s
```

**Unit tests:** the decision logic (scheduler, controller, backoff, node
monitor, kubelet sync) is written as pure functions, with tests named after
each scenario.

### Smoke test
`scripts/smoke-test.sh` checks the API server and `mkctl` end to end. It
plays the scheduler, controller manager and kubelets itself with `curl`:
- It registers 3 nodes and applies `examples/nginx.yaml`.
- It creates and binds the 3 pods and reports them `Running`.
- It prints `mkctl get nodes/pods/deployments` and checks every node's
  `allocatable`.

It needs an empty cluster, so start a fresh API server in another terminal
first:

```bash
cargo build -p apiserver -p cli
MINIK8S_DB="$(mktemp -d)/smoke.db" target/debug/apiserver   # terminal 1
scripts/smoke-test.sh                                       # terminal 2
```

To run it again, stop the API server (Ctrl+C) and start it with a new
`MINIK8S_DB`. Set `MKCTL_SERVER` or `MKCTL` to use a different server URL or
`mkctl` binary.

### Failover test 
`scripts/failover-test.sh` runs the **real** API server and control plane
and checks:
1. apply: one pod per node;
2. scale up to 5 (spread evenly) and down to 2;
3. a crashed container is replaced;
4. a stopped worker goes `NotReady`, its pods move to healthy nodes and its
   resources are freed;
5. the worker comes back and nothing moves back.

With `--real` it starts the cluster with `scripts/local-cluster.sh`,
crashes a pod with `docker kill`, and stops and starts a worker with
`stop-node` / `start-node`. After every step it also checks that the number
of containers matches the number of pods.

**Before running it:**
- Both modes start their own API server on port 6443 with a temporary
  database, so stop any other API server first.
- `--real` refuses to start while minik8s containers exist, because it
  removes all of them when it exits. It never touches your other
  containers.

It exits at the first failed check and prints the logs.

## Development

The CI runs on every PR with `RUSTFLAGS=-D warnings`, so any warning fails
the build. Before pushing, run:

```bash
cargo fmt --all
cargo clippy --workspace --all-targets
cargo test --workspace
cargo build --workspace
```

To use a shared dependency in a crate, add it as
`tokio = { workspace = true }`. The versions live in the root `Cargo.toml`.

Save files with LF line endings. With CRLF, `cargo fmt --check` fails in CI.


## Out of scope

Pod networking/DNS, persistent volumes, security, control-plane replication,
custom extensions.
