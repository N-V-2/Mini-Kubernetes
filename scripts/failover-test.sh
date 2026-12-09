#!/usr/bin/env bash
# Failover test: replicas, scaling and failure recovery (milestones 3-4),
# with the REAL apiserver and controlplane and 3 FAKE kubelets.
#
# What it checks:
#   1. `mkctl apply -f examples/nginx.yaml` -> 3 pods Running, one per node
#   2. `mkctl scale ... --replicas 5`       -> 5 Running, spread evenly
#   3. `mkctl scale ... --replicas 2`       -> exactly 2 left
#   4. a container crashes                  -> the pod is replaced
#   5. a worker stops (no more heartbeats)  -> NotReady within 40 s, its pods
#                                              move to healthy nodes and its
#                                              resources are freed
# Exits non-zero at the first failed check and prints the logs.
#
# Usage (from anywhere; needs curl and jq, builds the binaries if needed):
#   scripts/failover-test.sh
#
# The script starts its own apiserver on port 6443 (with a fresh temporary
# database) and its own controlplane, so nothing else may use port 6443.
#
# The script has two parts:
#   - SETUP (local): starts the cluster and fakes the kubelets. It also
#     defines how to crash a pod and how to kill a node.
#   - CHECKS: only use mkctl, the REST API, crash_pod and kill_node, so the
#     same checks can later run against a real cluster (crash_pod would use
#     `docker kill`, kill_node `scripts/kill-node.sh`).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=scripts/lib.sh
source "$REPO_ROOT/scripts/lib.sh"

export MKCTL_SERVER="http://127.0.0.1:6443"
BIN="$REPO_ROOT/target/debug"
MKCTL="$BIN/mkctl"
MANIFEST="$REPO_ROOT/examples/nginx.yaml"
DEPLOYMENT="web" # the name in $MANIFEST
NODES=(worker-1 worker-2 worker-3)

# Time limits for wait_for, in seconds. A dead node takes NODE_TIMEOUT_SECS
# (20 s) plus up to one node-monitor tick (5 s) to become NotReady.
SETTLE=20
NODE_DOWN=40

# ===========================================================================
# SETUP (local): real apiserver + controlplane, fake kubelets
# ===========================================================================

WORK="$(mktemp -d)"
track_file "$WORK"

# Printed if any check fails, before cleanup deletes $WORK.
show_logs() {
    echo
    echo "---- last apiserver log lines ----"
    tail -n 15 "$WORK/apiserver.log" 2>/dev/null || true
    echo "---- last controlplane log lines ----"
    sed 's/\x1b\[[0-9;]*m//g' "$WORK/controlplane.log" 2>/dev/null | tail -n 25 || true
    echo "---- mkctl get nodes / pods ----"
    "$MKCTL" get nodes 2>&1 || true
    "$MKCTL" get pods 2>&1 || true
}
on_failure show_logs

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

# crash_pod ID: the pod's container exits with an error.
# (Locally: report it Failed as its kubelet would. A real kubelet would
# overwrite a faked status, so a real cluster needs `docker kill` instead.)
crash_pod() {
    api PUT "/pods/$1/status" 200 \
        "{\"phase\":\"Failed\",\"container_id\":\"fake-$1\",\"message\":\"exit code 137 (killed by test)\"}" >/dev/null
}

# kill_node NODE: the machine stops; its kubelet sends nothing any more.
kill_node() {
    touch "$WORK/stopped-$1"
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

# ===========================================================================
# CHECKS
# ===========================================================================

check_apply() {
    step "1. mkctl apply -f examples/nginx.yaml (3 replicas)"
    "$MKCTL" apply -f "$MANIFEST" || fail "mkctl apply failed"
    wait_for "$SETTLE" "3 pods Running" has_exactly_running 3
    expect_eq "$(pods_per_node)" "1 1 1" "pods per node (${NODES[*]})"
    echo "ok: one pod on each node"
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

    step "3. mkctl scale deployment $DEPLOYMENT --replicas 2"
    "$MKCTL" scale deployment "$DEPLOYMENT" --replicas 2 || fail "mkctl scale failed"
    wait_for "$SETTLE" "exactly 2 pods left, both Running" has_exactly_running 2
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
}

check_node_failure() {
    step "5. A worker stops"
    local node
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
}

# ===========================================================================

setup_local
check_apply
check_scale
check_crash
check_node_failure

step "Final state"
"$MKCTL" get nodes
"$MKCTL" get pods

echo
echo "PASS: failover test succeeded"
