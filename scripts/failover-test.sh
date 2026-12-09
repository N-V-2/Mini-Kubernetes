#!/usr/bin/env bash
# Failover test: replicas, scaling and failure recovery (milestones 3-4),
# with the REAL apiserver and controlplane.
#
# What it checks:
#   1. `mkctl apply -f <manifest>`          -> 3 pods Running, one per node
#   2. `mkctl scale ... --replicas 5`       -> 5 Running, spread evenly
#   3. `mkctl scale ... --replicas 2`       -> exactly 2 left
#   4. a container crashes                  -> the pod is replaced
#   5. a worker stops (no more heartbeats)  -> NotReady within 40 s, its pods
#                                              move to healthy nodes and its
#                                              resources are freed
#   6. the worker starts again              -> Ready again; nothing moves back
#                                              (--real: its leftover container
#                                              is removed, so nothing runs twice)
# With --real, steps 1-6 also check that the number of Docker containers
# matches the number of pods. Exits non-zero at the first failed check and
# prints the logs.
#
# Usage (from anywhere; builds the binaries if needed):
#   scripts/failover-test.sh          3 FAKE kubelets (curl), about 1 minute.
#                                     Needs curl and jq.
#   scripts/failover-test.sh --real   3 REAL kubelets and Docker containers,
#                                     via scripts/local-cluster.sh, about
#                                     2 minutes. Also needs Docker; the first
#                                     run pulls nginxdemos/hello.
#
# Both modes start their own apiserver on port 6443 with a fresh database, so
# nothing else may use port 6443. --real also refuses to start while any
# minik8s container exists, because it removes all of them when it exits.
#
# The script has two parts:
#   - SETUP: one section per mode. Each starts the cluster and defines how
#     to crash a pod, stop a node and start it again.
#   - CHECKS: only use mkctl, the REST API and those functions, so they are
#     the same for both modes (and later for the multi-VM cluster).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=scripts/lib.sh
source "$REPO_ROOT/scripts/lib.sh"

case "${1:-}" in
"") MODE=local ;;
--real) MODE=real ;;
*) fail "unknown option '$1' (usage: $0 [--real])" ;;
esac

export MKCTL_SERVER="http://127.0.0.1:6443"
BIN="$REPO_ROOT/target/debug"
MKCTL="$BIN/mkctl"
NODES=(worker-1 worker-2 worker-3)

# Time limits for wait_for, in seconds. A dead node takes NODE_TIMEOUT_SECS
# (20 s) plus up to one node-monitor tick (5 s) to become NotReady.
NODE_DOWN=40
if [ "$MODE" = local ]; then
    MANIFEST="$REPO_ROOT/examples/nginx.yaml"
    DEPLOYMENT="web" # the name in $MANIFEST
    SETTLE=20
else
    # A small image that starts fast; each replica answers HTTP with its
    # own container ID.
    MANIFEST="$REPO_ROOT/examples/hello.yaml"
    DEPLOYMENT="hello"
    SETTLE=60 # real containers; the first run also pulls the image
fi

WORK="$(mktemp -d)"
track_file "$WORK"
LOG_DIR="$WORK" # where apiserver.log and controlplane.log are written

# Printed if any check fails, before cleanup deletes $WORK.
show_logs() {
    local f
    echo
    echo "---- last apiserver log lines ----"
    tail -n 15 "$LOG_DIR/apiserver.log" 2>/dev/null || true
    echo "---- last controlplane log lines ----"
    sed 's/\x1b\[[0-9;]*m//g' "$LOG_DIR/controlplane.log" 2>/dev/null | tail -n 25 || true
    if [ "$MODE" = real ]; then
        for f in "$LOG_DIR"/worker-*.log; do
            [ -e "$f" ] || continue
            echo "---- last $(basename "$f" .log) log lines ----"
            tail -n 10 "$f"
        done
        echo "---- minik8s containers ----"
        docker ps -a --filter label=minik8s.managed=true \
            --format 'table {{.Names}}\t{{.Label "minik8s.node"}}\t{{.Status}}' || true
    fi
    echo "---- mkctl get nodes / pods ----"
    "$MKCTL" get nodes 2>&1 || true
    "$MKCTL" get pods 2>&1 || true
}
on_failure show_logs

# ===========================================================================
# SETUP, mode 1 (default): real apiserver + controlplane, fake kubelets
# ===========================================================================

# fake_kubelet NODE: plays the kubelet of NODE once a second:
#   - sends a heartbeat,
#   - "starts" its Pending pods (reports them Running),
#   - "stops" its Terminating pods (sends the stopped signal, see API.md).
# It does nothing while $WORK/stopped-NODE exists, like a machine that is off.
fake_kubelet() {
    local node="$1" pods id
    while true; do
        if [ ! -e "$WORK/stopped-$node" ]; then
            curl -s -o /dev/null -X POST "$MKCTL_SERVER/nodes/$node/heartbeat" \
                -H 'Content-Type: application/json' \
                -d '{"used":{"cpu_millis":0,"memory_mb":0}}' || true
            pods="$(curl -s "$MKCTL_SERVER/pods?node=$node")" || pods="[]"
            for id in $(echo "$pods" | jq -r '.[] | select(.phase == "Pending") | .id'); do
                curl -s -o /dev/null -X PUT "$MKCTL_SERVER/pods/$id/status" \
                    -H 'Content-Type: application/json' \
                    -d "{\"phase\":\"Running\",\"container_id\":\"fake-$id\",\"message\":null}" || true
            done
            for id in $(echo "$pods" | jq -r '.[] | select(.phase == "Terminating") | .id'); do
                curl -s -o /dev/null -X PUT "$MKCTL_SERVER/pods/$id/status" \
                    -H 'Content-Type: application/json' \
                    -d '{"phase":"Terminating","container_id":null,"message":null}' || true
            done
        fi
        sleep 1
    done
}

# crash_pod_local ID: the pod's container exits with an error. We report it
# Failed as its kubelet would. (A real kubelet would overwrite a faked
# status, so --real uses `docker kill` instead.)
crash_pod_local() {
    api PUT "/pods/$1/status" 200 \
        "{\"phase\":\"Failed\",\"container_id\":\"fake-$1\",\"message\":\"exit code 137 (killed by test)\"}" >/dev/null
}

# kill_node_local NODE: the machine stops; its kubelet sends nothing any more.
kill_node_local() {
    touch "$WORK/stopped-$1"
}

# restart_node_local NODE: the machine is back; its kubelet carries on.
restart_node_local() {
    rm -f "$WORK/stopped-$1"
}

setup_local() {
    step "Setup: building and starting apiserver, controlplane and 3 fake kubelets"
    need_tools curl jq cargo
    if port_in_use 6443; then
        fail "port 6443 is already in use; stop the other apiserver first"
    fi
    (cd "$REPO_ROOT" && cargo build -q -p apiserver -p cli -p controlplane) ||
        fail "cargo build failed"

    MINIK8S_DB="$WORK/state.db" start_bg "$WORK/apiserver.log" "$BIN/apiserver"
    wait_for 10 "apiserver answers /healthz" \
        sh -c "curl -sf '$MKCTL_SERVER/healthz' >/dev/null"

    local i=0 node
    for node in "${NODES[@]}"; do
        i=$((i + 1))
        api POST /nodes 201 "$(jq -nc --arg name "$node" --arg addr "10.0.0.1$i:10250" \
            '{name: $name, address: $addr, capacity: {cpu_millis: 2000, memory_mb: 2048}}')" >/dev/null
        start_bg "$WORK/kubelet-$node.log" fake_kubelet "$node"
    done
    echo "ok: registered ${NODES[*]} (2000m CPU / 2048 MB each)"

    RUST_LOG=info start_bg "$WORK/controlplane.log" "$BIN/controlplane"
    echo "ok: controlplane started"
}

# ===========================================================================
# SETUP, mode 2 (--real): the whole cluster from scripts/local-cluster.sh,
# with real kubelets and real Docker containers on this machine
# ===========================================================================

CLUSTER="$REPO_ROOT/scripts/local-cluster.sh"

setup_real() {
    step "Setup: starting a real 3-node cluster with scripts/local-cluster.sh"
    need_tools curl jq cargo docker
    docker info >/dev/null 2>&1 || fail "Docker is not running"
    if port_in_use 6443; then
        fail "port 6443 is already in use; stop the other apiserver first"
    fi
    # We remove every minik8s container when we exit, so start from none:
    # that way we never delete containers of a cluster we didn't start.
    if [ -n "$(docker ps -aq --filter label=minik8s.managed=true)" ]; then
        fail "minik8s containers already exist; remove them first (scripts/local-cluster.sh down --clean)"
    fi

    # Our own cluster directory (logs, pids, database) inside $WORK, so we
    # never touch a cluster you started yourself.
    export MINIK8S_CLUSTER_DIR="$WORK/cluster"
    LOG_DIR="$MINIK8S_CLUSTER_DIR/logs"
    on_exit teardown_real
    "$CLUSTER" up >"$WORK/cluster-up.log" 2>&1 || {
        cat "$WORK/cluster-up.log"
        fail "scripts/local-cluster.sh up failed"
    }
    echo "ok: apiserver, controlplane and 3 kubelets running (logs in $LOG_DIR)"
}

# Runs on exit: stop the cluster and remove its containers.
teardown_real() {
    echo
    echo "==> Cleanup: stopping the cluster and removing its containers"
    "$CLUSTER" down --clean
}

# crash_pod_real ID: kill the pod's container, like `docker kill` in the demo.
crash_pod_real() {
    local cid
    cid="$(docker ps -q --filter "label=minik8s.pod.id=$1")"
    [ -n "$cid" ] || fail "no running container for pod $1"
    docker kill "$cid" >/dev/null || fail "docker kill $cid failed"
}

# kill_node_real NODE: stop the node's kubelet (its containers keep running,
# like on a worker that lost contact with the control plane).
kill_node_real() {
    "$CLUSTER" stop-node "$1" >/dev/null
}

restart_node_real() {
    "$CLUSTER" start-node "$1" >/dev/null
}

# running_containers_real [NODE]: how many minik8s containers are running
# (on NODE only, if given).
running_containers_real() {
    local filters=(--filter label=minik8s.managed=true)
    [ -z "${1:-}" ] || filters+=(--filter "label=minik8s.node=$1")
    docker ps -q "${filters[@]}" | wc -l | tr -d ' '
}

# The checks call these; they pick the function of the current mode.
crash_pod() { "crash_pod_$MODE" "$@"; }
kill_node() { "kill_node_$MODE" "$@"; }
restart_node() { "restart_node_$MODE" "$@"; }

# ===========================================================================
# Helpers for the checks
# ===========================================================================

# Prints the deployment's pods as JSON.
web_pods() {
    api GET "/pods?deployment=$DEPLOYMENT" 200
}

# has_exactly_running N: the deployment has exactly N pods, all Running.
has_exactly_running() {
    local pods
    pods="$(web_pods)" || return 1
    [ "$(echo "$pods" | jq 'length')" -eq "$1" ] &&
        [ "$(echo "$pods" | jq '[.[] | select(.phase == "Running")] | length')" -eq "$1" ]
}

# Prints how many of the deployment's pods each node runs, e.g. "1 2 2".
pods_per_node() {
    local pods node counts=()
    pods="$(web_pods)"
    for node in "${NODES[@]}"; do
        counts+=("$(echo "$pods" | jq --arg n "$node" '[.[] | select(.node == $n)] | length')")
    done
    echo "${counts[*]}"
}

# moved_off NODE N: no pod of the deployment is on NODE, and N are Running.
moved_off() {
    local pods
    pods="$(web_pods)" || return 1
    [ "$(echo "$pods" | jq --arg n "$1" '[.[] | select(.node == $n)] | length')" -eq 0 ] &&
        has_exactly_running "$2"
}

node_status_is() {
    [ "$(api GET "/nodes/$1" 200 | jq -r '.status')" = "$2" ]
}

# containers_are N [NODE]: exactly N containers are running (on NODE).
containers_are() {
    [ "$(running_containers_real "${2:-}")" -eq "$1" ]
}

# expect_containers N: (--real only) wait until exactly N containers run,
# one per pod. Containers stop a little after their pods are deleted.
expect_containers() {
    [ "$MODE" = real ] || return 0
    wait_for "$SETTLE" "exactly $1 containers running" containers_are "$1"
}

# ===========================================================================
# CHECKS
# ===========================================================================

check_apply() {
    step "1. mkctl apply -f examples/$(basename "$MANIFEST") (3 replicas)"
    "$MKCTL" apply -f "$MANIFEST" || fail "mkctl apply failed"
    wait_for "$SETTLE" "3 pods Running" has_exactly_running 3
    expect_eq "$(pods_per_node)" "1 1 1" "pods per node (${NODES[*]})"
    echo "ok: one pod on each node"
    expect_containers 3
}

check_scale() {
    step "2. mkctl scale deployment $DEPLOYMENT --replicas 5"
    "$MKCTL" scale deployment "$DEPLOYMENT" --replicas 5 || fail "mkctl scale failed"
    wait_for "$SETTLE" "5 pods Running" has_exactly_running 5
    local counts min max
    counts="$(pods_per_node)"
    min="$(tr ' ' '\n' <<<"$counts" | sort -n | head -n1)"
    max="$(tr ' ' '\n' <<<"$counts" | sort -n | tail -n1)"
    [ $((max - min)) -le 1 ] || fail "5 pods should be spread evenly, got $counts"
    echo "ok: spread evenly ($counts)"
    expect_containers 5

    step "3. mkctl scale deployment $DEPLOYMENT --replicas 2"
    "$MKCTL" scale deployment "$DEPLOYMENT" --replicas 2 || fail "mkctl scale failed"
    wait_for "$SETTLE" "exactly 2 pods left, both Running" has_exactly_running 2
    expect_containers 2
}

check_crash() {
    step "4. A container crashes"
    local victim
    victim="$(web_pods | jq -r '[.[] | select(.phase == "Running")][0].id')"
    crash_pod "$victim"
    echo "ok: $victim crashed"
    # The first crash of a deployment is replaced at once (see backoff.rs).
    wait_for "$SETTLE" "$victim removed and replaced (2 Running again)" \
        sh -c "! curl -sf '$MKCTL_SERVER/pods/$victim' >/dev/null &&
               [ \"\$(curl -s '$MKCTL_SERVER/pods?deployment=$DEPLOYMENT' |
                   jq '[.[] | select(.phase == \"Running\")] | length')\" -eq 2 ]"
    expect_containers 2 # the killed one is removed, the new one runs
}

check_node_failure() {
    step "5. A worker stops"
    local node
    # STOPPED_NODE is used again by check_node_restart.
    node="$(web_pods | jq -r '[.[] | select(.phase == "Running")][0].node')"
    kill_node "$node"
    echo "ok: stopped $node at $(date +%T)"
    wait_for "$NODE_DOWN" "$node marked NotReady" node_status_is "$node" NotReady
    # Right after NotReady its pods are still listed as Running until the
    # controller's next tick, so wait for both conditions together.
    wait_for "$SETTLE" "pods moved off $node (2 Running on other nodes)" \
        moved_off "$node" 2

    local node_json
    node_json="$(api GET "/nodes/$node" 200)"
    expect_eq "$(echo "$node_json" | jq -c '.allocatable')" \
        "$(echo "$node_json" | jq -c '.capacity')" "$node allocatable (should be all free)"
    echo "ok: $node's resources are free again"
    STOPPED_NODE="$node"
}

check_node_restart() {
    local node="$STOPPED_NODE"
    step "6. $node starts again"
    if [ "$MODE" = real ]; then
        echo "ok: before the restart, $node still runs $(running_containers_real "$node") leftover container(s)"
    fi
    restart_node "$node"
    wait_for "$SETTLE" "$node Ready again" node_status_is "$node" Ready
    if [ "$MODE" = real ]; then
        # Its old container kept running while the kubelet was off; the
        # restarted kubelet sees that the pod is gone and stops it.
        wait_for "$SETTLE" "$node's leftover container removed" containers_are 0 "$node"
    fi
    # The pods stay where they are: we don't move pods back (like Kubernetes).
    has_exactly_running 2 || fail "expected the 2 pods to keep running"
    expect_eq "$(web_pods | jq --arg n "$node" '[.[] | select(.node == $n)] | length')" \
        "0" "pods on $node after it came back"
    expect_containers 2
    echo "ok: 2 pods still running, none moved back to $node"
}

# ===========================================================================

"setup_$MODE"
check_apply
check_scale
check_crash
check_node_failure
check_node_restart

step "Final state"
"$MKCTL" get nodes
"$MKCTL" get pods

echo
echo "PASS: failover test succeeded ($MODE mode)"
