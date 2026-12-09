# Mini-Kubernetes

A lightweight container orchestrator in Rust that implements the core
mechanics of Kubernetes: an API server with a SQLite state store, a
scheduler, a controller manager, node failure detection, and a kubelet that
runs containers through Docker.

## Layout

| Path | What | Owner |
|---|---|---|
| `crates/common` | Shared types: Pod, Node, Deployment, API bodies | Everyone (review together) |
| `crates/apiserver` | REST API + SQLite state store + watch | Member 1 |
| `crates/cli` | `mkctl` command-line tool | Member 1 |
| `crates/controlplane` | Scheduler, controller manager, node monitor | Member 2 |
| `crates/kubelet` | Worker agent, heartbeats, Docker runtime | Member 3 |
| `docs/API.md` | The REST contract between components | Everyone |
| `examples/` | Sample manifests for `mkctl apply -f` | |
| `scripts/` | `smoke-test.sh` (see below); cluster setup scripts (to be added) | |

## Build and test

```bash
cargo build --workspace
cargo test --workspace
cargo fmt --all
cargo clippy --workspace --all-targets
```

Run a component: `cargo run -p apiserver`, `cargo run -p cli -- --help`,
`cargo run -p controlplane`, `cargo run -p kubelet`.

To use a shared dependency in a crate, add it as
`tokio = { workspace = true }` — versions live in the root `Cargo.toml`.

## Using `mkctl`

```bash
cargo build -p cli                       # builds target/debug/mkctl
export MKCTL_SERVER=http://127.0.0.1:6443  # default; or pass --server

mkctl apply -f examples/nginx.yaml
mkctl get nodes
mkctl get pods
mkctl get deployments
mkctl get pods --deployment web
mkctl get pods --watch                   # then one line per pod change (Ctrl-C to stop)
mkctl scale deployment web --replicas 5
mkctl delete pod <id>
mkctl delete deployment web
mkctl logs <pod-id> --tail 20            # fetched from the kubelet on the pod's node
```

Every change is also available as a server-sent events stream:
`curl -N http://127.0.0.1:6443/watch` (or `/watch?kind=Pod|Node|Deployment`).
Each message is `data: {"type":"Added|Modified|Deleted","kind":"Pod|Node|Deployment","object":{...}}`.

## Smoke test (no teammates needed)

`scripts/smoke-test.sh` checks the API server and `mkctl` end to end without
the real scheduler, controller manager or kubelets: it pretends to be all of
them with `curl`. It registers 3 nodes, applies `examples/nginx.yaml`,
creates and binds the 3 pods, reports them `Running`, prints
`mkctl get nodes/pods/deployments` and checks every node's `allocatable`.
It exits non-zero on the first failure.

Needs `curl` and `jq` (`brew install jq` / `apt install jq`). Use two
terminals, from the repository root:

```bash
# Terminal 1: start the API server on port 6443 with a fresh, throwaway database
cargo build -p apiserver -p cli
MINIK8S_DB="$(mktemp -d)/smoke.db" target/debug/apiserver

# Terminal 2: run the smoke test
scripts/smoke-test.sh
```

The script needs an empty cluster. To run it again, stop the API server
(Ctrl+C) and start it again with a new `MINIK8S_DB`. Set `MKCTL_SERVER` or
`MKCTL` to use a different server URL or `mkctl` binary.

## Failover test (milestones 3–4)

`scripts/failover-test.sh` runs the **real** API server and control plane
and checks: apply (one pod per node), scale up to 5 (spread evenly) and down
to 2, a crashed container being replaced, a stopped worker going `NotReady`
with its pods moved to healthy nodes and its resources freed, and that worker
coming back without anything moving back.

```bash
scripts/failover-test.sh          # 3 fake kubelets (curl), ~1 min; needs curl and jq
scripts/failover-test.sh --real   # real kubelets + Docker containers, ~2 min; also needs Docker
```

`--real` starts the whole cluster with `scripts/local-cluster.sh`, crashes a
pod with `docker kill`, stops a worker with `local-cluster.sh stop-node`, and
also checks that the number of containers always matches the number of pods
(including that a restarted worker removes its leftover container).

Both modes start their own API server on port 6443 with a temporary
database, so stop any other API server first. `--real` also refuses to start
while minik8s containers exist, because it removes all of them when it
exits. The script stops everything it started when it exits, and prints the
logs if a check fails.

## How we work (branching)

- `main` is protected: changes go in through a pull request with 1 approval
  and a green CI run. Nobody pushes to `main` directly.
- One short-lived branch per task: `feat/apiserver-pods`, `feat/scheduler`,
  `feat/kubelet-heartbeat`, `fix/...`, `docs/...`.
- Merge every few days. Small PRs are easier to review and conflict less.
- Changes to `crates/common` or `docs/API.md` go in their own small PR that
  all three members review.

```bash
git checkout main && git pull
git checkout -b feat/scheduler
# ...work, commit...
git fetch && git rebase origin/main
git push -u origin feat/scheduler    # then open a PR on GitHub
```

## Milestones

1. Kubelets register and heartbeat; `mkctl get nodes` shows 3 nodes.
2. `mkctl apply -f examples/nginx.yaml` (1 replica) → scheduled → container Running.
3. Multiple replicas, controller manager, `mkctl scale`.
4. Failure recovery: killed containers are replaced; pods on a stopped node move to healthy nodes.
5. Multi-VM setup scripts and demo rehearsal.

## Out of scope

Pod networking/DNS, persistent volumes, security, control-plane replication,
custom extensions.
