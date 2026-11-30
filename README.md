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
| `scripts/` | Cluster setup scripts (to be added) | |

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
