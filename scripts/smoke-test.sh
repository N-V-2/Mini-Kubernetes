#!/usr/bin/env bash
# Smoke test for the API server and mkctl, without the real scheduler,
# controller manager or kubelets.
#
# Against a RUNNING apiserver with an EMPTY database, this script pretends to
# be every other component:
#   1. 3 kubelets register worker-1..3 (2000m CPU / 2048 MB each)
#   2. the user runs `mkctl apply -f examples/nginx.yaml` (deployment "web")
#   3. the controller manager creates the deployment's pods
#   4. the scheduler binds each unscheduled pod to a node
#   5. the kubelets report their pods Running
#   6. prints `mkctl get nodes/pods/deployments` and checks that every
#      node's allocatable went down by exactly the pods bound to it
#
# Exits non-zero on the first failure. See README.md ("Smoke test") for how
# to start the apiserver and build mkctl first.
#
# Environment:
#   MKCTL_SERVER  API server URL (default http://127.0.0.1:6443)
#   MKCTL         path to the mkctl binary (default target/debug/mkctl)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export MKCTL_SERVER="${MKCTL_SERVER:-http://127.0.0.1:6443}"
MKCTL="${MKCTL:-$REPO_ROOT/target/debug/mkctl}"
MANIFEST="$REPO_ROOT/examples/nginx.yaml"
DEPLOYMENT="web" # the name in $MANIFEST

NODES=(worker-1 worker-2 worker-3)
NODE_CPU=2000
NODE_MEM=2048

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
#
# Note: results of `api` are always stored in a variable before use
# (x="$(api ...)"). With `set -e` that stops the script when a call fails;
# inside `for x in $(api ...)` a failure would be silently ignored.

BODY_FILE="$(mktemp)"
trap 'rm -f "$BODY_FILE"' EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

step() {
    echo
    echo "==> $*"
}

# api METHOD PATH EXPECTED_STATUS [JSON_BODY]
# Calls the API server, checks the HTTP status and prints the response body.
api() {
    local method="$1" path="$2" expected="$3" body="${4:-}"
    local status
    if [ -n "$body" ]; then
        status="$(curl -sS -X "$method" -o "$BODY_FILE" -w '%{http_code}' \
            -H 'Content-Type: application/json' --data "$body" \
            "$MKCTL_SERVER$path")" || fail "$method $path: cannot reach $MKCTL_SERVER"
    else
        status="$(curl -sS -X "$method" -o "$BODY_FILE" -w '%{http_code}' \
            "$MKCTL_SERVER$path")" || fail "$method $path: cannot reach $MKCTL_SERVER"
    fi
    if [ "$status" != "$expected" ]; then
        fail "$method $path: expected HTTP $expected, got $status: $(cat "$BODY_FILE")"
    fi
    cat "$BODY_FILE"
}

# expect_eq ACTUAL EXPECTED MESSAGE
expect_eq() {
    if [ "$1" != "$2" ]; then
        fail "$3: expected '$2', got '$1'"
    fi
}

# ---------------------------------------------------------------------------
# 0. Preconditions
# ---------------------------------------------------------------------------

step "Checking tools and the API server at $MKCTL_SERVER"
command -v curl >/dev/null || fail "curl is not installed"
command -v jq >/dev/null || fail "jq is not installed"
[ -x "$MKCTL" ] || fail "mkctl not found at $MKCTL (build it with: cargo build -p cli)"

health="$(api GET /healthz 200)"
expect_eq "$health" "ok" "GET /healthz"

pod_count="$(api GET /pods 200 | jq 'length')"
[ "$pod_count" -eq 0 ] ||
    fail "the cluster already has $pod_count pods; restart the apiserver with an empty database (see README.md)"
echo "ok: server is up and has no pods"

# ---------------------------------------------------------------------------
# 1. Kubelets register
# ---------------------------------------------------------------------------

step "Registering nodes: ${NODES[*]}"
i=0
for node in "${NODES[@]}"; do
    i=$((i + 1))
    request="$(jq -nc --arg name "$node" --arg address "10.0.0.1$i:10250" \
        --argjson cpu "$NODE_CPU" --argjson mem "$NODE_MEM" \
        '{name: $name, address: $address, capacity: {cpu_millis: $cpu, memory_mb: $mem}}')"
    registered="$(api POST /nodes 201 "$request")"
    expect_eq "$(echo "$registered" | jq -r '.status')" "Ready" "$node status"
    expect_eq "$(echo "$registered" | jq -c '.allocatable')" \
        "{\"cpu_millis\":$NODE_CPU,\"memory_mb\":$NODE_MEM}" "$node allocatable after registering"
    echo "ok: $node registered"
done

# ---------------------------------------------------------------------------
# 2. User applies the manifest
# ---------------------------------------------------------------------------

step "mkctl apply -f examples/nginx.yaml"
"$MKCTL" apply -f "$MANIFEST" || fail "mkctl apply failed"
deployment="$(api GET "/deployments/$DEPLOYMENT" 200)"
replicas="$(echo "$deployment" | jq '.replicas')"
pod_cpu="$(echo "$deployment" | jq '.template.resources.cpu_millis')"
pod_mem="$(echo "$deployment" | jq '.template.resources.memory_mb')"
echo "ok: deployment $DEPLOYMENT wants $replicas replicas of ${pod_cpu}m CPU / ${pod_mem} MB"

# ---------------------------------------------------------------------------
# 3. Controller manager creates the pods
# ---------------------------------------------------------------------------

step "Creating $replicas pods for $DEPLOYMENT (pretending to be the controller manager)"
# The pod spec is the deployment's template, exactly as the controller does it.
create_request="$(echo "$deployment" | jq -c '{deployment: .name, spec: .template}')"
n=0
while [ "$n" -lt "$replicas" ]; do
    n=$((n + 1))
    pod="$(api POST /pods 201 "$create_request")"
    expect_eq "$(echo "$pod" | jq -r '.phase')" "Pending" "new pod phase"
    expect_eq "$(echo "$pod" | jq -r '.node')" "null" "new pod node"
    echo "ok: created $(echo "$pod" | jq -r '.id')"
done

# ---------------------------------------------------------------------------
# 4. Scheduler binds every unscheduled pod
# ---------------------------------------------------------------------------

step "Binding unscheduled pods to nodes (pretending to be the scheduler)"
unscheduled="$(api GET '/pods?unscheduled=true' 200)"
expect_eq "$(echo "$unscheduled" | jq 'length')" "$replicas" "unscheduled pods"
unscheduled_ids="$(echo "$unscheduled" | jq -r '.[].id')"
i=0
for id in $unscheduled_ids; do
    node="${NODES[$((i % ${#NODES[@]}))]}" # round-robin over the nodes
    bound="$(api PUT "/pods/$id/binding" 200 "$(jq -nc --arg node "$node" '{node: $node}')")"
    expect_eq "$(echo "$bound" | jq -r '.node')" "$node" "$id node after binding"
    echo "ok: $id -> $node"
    i=$((i + 1))
done
left="$(api GET '/pods?unscheduled=true' 200 | jq 'length')"
expect_eq "$left" "0" "unscheduled pods after binding"

# ---------------------------------------------------------------------------
# 5. Kubelets start their pods and report Running
# ---------------------------------------------------------------------------

step "Reporting pods Running (pretending to be the kubelets)"
for node in "${NODES[@]}"; do
    pending="$(api GET "/pods?node=$node" 200 | jq -r '.[] | select(.phase == "Pending") | .id')"
    for id in $pending; do
        report="$(jq -nc --arg container "fake-$id" \
            '{phase: "Running", container_id: $container, message: null}')"
        running="$(api PUT "/pods/$id/status" 200 "$report")"
        expect_eq "$(echo "$running" | jq -r '.phase')" "Running" "$id phase"
        echo "ok: $node runs $id"
    done
done

# ---------------------------------------------------------------------------
# 6. Show the result and check resource accounting
# ---------------------------------------------------------------------------

step "mkctl get nodes"
"$MKCTL" get nodes || fail "mkctl get nodes failed"
step "mkctl get pods"
"$MKCTL" get pods || fail "mkctl get pods failed"
step "mkctl get deployments"
deployments_table="$("$MKCTL" get deployments)" || fail "mkctl get deployments failed"
echo "$deployments_table"

step "Checking results"
running_count="$(api GET "/pods?deployment=$DEPLOYMENT" 200 |
    jq '[.[] | select(.phase == "Running" and .node != null)] | length')"
expect_eq "$running_count" "$replicas" "Running pods of $DEPLOYMENT"
echo "ok: $running_count/$replicas pods Running"

echo "$deployments_table" | grep -Eq "^$DEPLOYMENT +$replicas/$replicas " ||
    fail "mkctl get deployments should show $DEPLOYMENT as $replicas/$replicas ready"
echo "ok: mkctl shows $DEPLOYMENT $replicas/$replicas ready"

for node in "${NODES[@]}"; do
    pods_here="$(api GET "/pods?node=$node" 200 | jq 'length')"
    expected="{\"cpu_millis\":$((NODE_CPU - pods_here * pod_cpu)),\"memory_mb\":$((NODE_MEM - pods_here * pod_mem))}"
    actual="$(api GET "/nodes/$node" 200 | jq -c '.allocatable')"
    expect_eq "$actual" "$expected" "$node allocatable with $pods_here pod(s)"
    echo "ok: $node allocatable $actual ($pods_here pod(s))"
done

echo
echo "PASS: smoke test succeeded"
