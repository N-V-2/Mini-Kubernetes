#!/usr/bin/env bash
# The ~5-minute live demo, one step at a time (see crates/kubelet/DEMO.md).
#
# Each step shows what it will run and what to point out, waits for Enter,
# then runs the real commands and waits until the cluster has done its part.
# Nothing has to be typed live.
#
# Usage:
#   scripts/demo.sh            start the cluster if needed, then the demo
#   DEMO_AUTO=1 scripts/demo.sh   no pauses (rehearsal / self-check)
#
# Keep a second terminal open with:  target/debug/mkctl get pods --watch
# The cluster is left running at the end (for questions);
# stop it with:  scripts/local-cluster.sh down --clean

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MK="$REPO_ROOT/target/debug/mkctl"
CLUSTER="$REPO_ROOT/scripts/local-cluster.sh"
MANIFEST="$REPO_ROOT/examples/hello.yaml"
APP="hello" # the deployment name in $MANIFEST
IMAGE="nginxdemos/hello:plain-text"
API="http://127.0.0.1:6443"
AUTO="${DEMO_AUTO:-}"

if [ -t 1 ] && [ -z "${NO_COLOR:-}" ]; then
    B=$'\033[1m' G=$'\033[32m' Y=$'\033[33m' R=$'\033[1;31m' C=$'\033[36m' D=$'\033[90m' X=$'\033[0m'
    EL=$'\033[K' # erase the rest of the line (progress messages)
else
    B='' G='' Y='' R='' C='' D='' X='' EL=''
fi

STEP=0
START_TIME=$(date +%s)

die() {
    echo "${R}error:${X} $*" >&2
    exit 1
}

# step TITLE: a numbered heading.
step() {
    STEP=$((STEP + 1))
    echo
    echo "${B}${C}━━━ Step $STEP: $* ━━━${X}"
}

# say TEXT...: what to tell the audience (one bullet per argument).
say() {
    local line
    for line in "$@"; do echo "  ${Y}▸${X} $line"; done
}

# pause: wait for Enter (or a short sleep with DEMO_AUTO=1).
pause() {
    if [ -n "$AUTO" ]; then
        sleep 1
    else
        printf '  %s[Enter]%s ' "$D" "$X"
        read -r _ </dev/tty
    fi
}

# run CMD...: print the command like a prompt (short paths, as you would
# type it from the repo root), then run it.
run() {
    local shown="$*"
    shown="${shown//$MK/mkctl}"
    shown="${shown//$REPO_ROOT\//}"
    echo "${G}\$${X} ${B}${shown}${X}"
    "$@"
}

# wait_until SECONDS WHAT CMD...: re-check CMD every second, showing progress.
wait_until() {
    local seconds="$1" what="$2" waited=0
    shift 2
    while ! "$@" >/dev/null 2>&1; do
        if [ "$waited" -ge "$seconds" ]; then
            echo
            die "timed out after ${seconds}s waiting for: $what"
        fi
        printf '\r  %s… waiting for %s (%ss)%s' "$D" "$what" "$waited" "$X"
        sleep 1
        waited=$((waited + 1))
    done
    printf '\r  %s✔ %s (%ss)%s%s\n' "$G" "$what" "$waited" "$X" "$EL"
}

# --- facts about the cluster (all from mkctl / docker, plain text) ---------

# pods_table: NAME STATUS NODE ... rows of the app's pods (no header).
pods_table() { "$MK" get pods --deployment "$APP" 2>/dev/null | awk 'NR > 1'; }
count_pods() { pods_table | wc -l | tr -d ' '; }
count_running() { pods_table | awk '$2 == "Running"' | wc -l | tr -d ' '; }
count_containers() { docker ps -q --filter label=minik8s.managed=true | wc -l | tr -d ' '; }
first_pod() { pods_table | awk '$2 == "Running" { print $1; exit }'; }
pods_on() { pods_table | awk -v n="$1" '$3 == n' | wc -l | tr -d ' '; }
node_status() { "$MK" get nodes | awk -v n="$1" '$1 == n { print $2 }'; }

exactly_running() { [ "$(count_pods)" -eq "$1" ] && [ "$(count_running)" -eq "$1" ]; }
pod_gone() { ! pods_table | awk '{ print $1 }' | grep -qx "$1"; }
containers_match_pods() { [ "$(count_containers)" -eq "$(count_pods)" ]; }
pods_and_containers() { [ "$(count_pods)" -eq "$1" ] && [ "$(count_containers)" -eq "$1" ]; }
node_ready() { [ "$(node_status "$1")" = Ready ]; }
moved_off() { [ "$(node_status "$1")" = NotReady ] && [ "$(pods_on "$1")" -eq 0 ] && exactly_running "$2"; }
nothing_left() { [ "$(count_pods)" -eq 0 ] && [ "$(count_containers)" -eq 0 ]; }

# ===========================================================================
# Preparation (before the audience; not part of the 5 minutes)
# ===========================================================================

echo "${B}Mini-Kubernetes demo${X} ${D}(crates/kubelet/DEMO.md has the talking points)${X}"
command -v docker >/dev/null || die "docker not found"
docker info >/dev/null 2>&1 || die "Docker is not running"
if ! curl -sf "$API/nodes" >/dev/null 2>&1; then
    echo "${D}Starting the cluster…${X}"
    "$CLUSTER" up >/dev/null || die "scripts/local-cluster.sh up failed"
fi
[ -x "$MK" ] || die "mkctl not built (run: scripts/local-cluster.sh up)"
if [ "$("$MK" get nodes | grep -c ' Ready ')" -lt 3 ]; then
    die "expected 3 Ready nodes; try: scripts/local-cluster.sh down --clean && scripts/local-cluster.sh up"
fi
if [ "$(count_pods)" -gt 0 ]; then
    echo "${D}Removing the '$APP' deployment from an earlier run…${X}"
    "$MK" delete deployment "$APP" >/dev/null
    wait_until 60 "old pods gone" nothing_left
fi
docker image inspect "$IMAGE" >/dev/null 2>&1 || docker pull -q "$IMAGE" >/dev/null
echo "${G}Ready.${X} Open a second terminal with: ${B}target/debug/mkctl get pods --watch${X}"
pause
START_TIME=$(date +%s)

# ===========================================================================
# The demo
# ===========================================================================

step "The cluster: 3 workers"
say "Each worker runs our kubelet; it registered itself and sends a heartbeat every 5 s." \
    "FREE/TOTAL is what the scheduler can still hand out on each node."
pause
run "$MK" get nodes

step "Deploy an app: 3 replicas"
say "We only save the wish. The controller creates 3 pods, the scheduler spreads them," \
    "and each kubelet starts its container with CPU/memory limits. (Watch the right terminal.)"
pause
run "$MK" apply -f "$MANIFEST"
wait_until 90 "3 pods Running" exactly_running 3
run "$MK" get pods

step "It's real: each replica is its own container"
say "Every request is answered by a different container, on a different worker."
pause
for port in $("$MK" get pods --deployment "$APP" | grep -o '80->[0-9]*' | cut -d'>' -f2); do
    echo "${G}\$${X} ${B}curl -s localhost:$port${X} ${D}| grep 'Server name'${X}"
    curl -s "localhost:$port" | grep "Server name" || true
done

step "Logs come from the worker that runs the pod"
POD="$(first_pod)"
say "mkctl → API server → the kubelet on that pod's node → Docker. The curl from the last step shows up."
pause
run "$MK" logs "$POD" --tail 2

step "A container crashes"
POD="$(first_pod)"
CID="$(docker ps -q --filter "label=minik8s.pod.id=$POD")"
say "We kill $POD's container behind the system's back." \
    "The kubelet reports it Failed — it never restarts it itself — and the controller replaces the pod."
pause
run docker kill "$CID"
wait_until 30 "crashed pod $POD replaced" pod_gone "$POD"
wait_until 60 "3 pods Running again" exactly_running 3
run "$MK" get pods

step "Scale up and down"
say "Up: new pods are created and spread. Down: pods go Terminating, the kubelet stops the container," \
    "and only then is the pod deleted and its CPU/memory given back."
pause
run "$MK" scale deployment "$APP" --replicas 6
wait_until 60 "6 pods Running" exactly_running 6
run "$MK" scale deployment "$APP" --replicas 3
wait_until 60 "back to 3 pods, 3 containers" pods_and_containers 3
run "$MK" get pods

# The node to "lose": worker-2 if it runs a pod, else any node that does.
VICTIM=worker-2
if [ "$(pods_on "$VICTIM")" -eq 0 ]; then
    VICTIM="$(pods_table | awk '{ print $3; exit }')"
fi

step "A whole worker dies: $VICTIM"
say "We stop $VICTIM's kubelet: its heartbeats stop." \
    "After 20 s the node monitor marks it NotReady; the controller recreates its pods on healthy workers."
pause
run "$CLUSTER" stop-node "$VICTIM"
wait_until 90 "$VICTIM NotReady and its pods moved" moved_off "$VICTIM" 3
run "$MK" get nodes
run "$MK" get pods

step "The worker comes back: no duplicates"
say "Its kubelet re-registers, finds a container whose pod now runs elsewhere, and removes it." \
    "Nothing runs twice, and new pods can land on $VICTIM again."
pause
run "$CLUSTER" start-node "$VICTIM"
wait_until 30 "$VICTIM Ready" node_ready "$VICTIM"
wait_until 30 "one container per pod (old one removed)" containers_match_pods
run docker ps --filter label=minik8s.managed=true --format 'table {{.Names}}\t{{.Label "minik8s.node"}}\t{{.Status}}'

step "Delete the app"
say "Every pod goes Terminating, every kubelet stops its containers, then the pods are deleted."
pause
run "$MK" delete deployment "$APP"
wait_until 60 "all pods and containers gone" nothing_left
run "$MK" get pods
echo "${G}\$${X} ${B}docker ps --filter label=minik8s.managed=true -q | wc -l${X}"
count_containers

ELAPSED=$(($(date +%s) - START_TIME))
echo
echo "${B}${G}Demo complete${X} ${D}($((ELAPSED / 60))m $((ELAPSED % 60))s). The cluster is still running for questions;${X}"
echo "${D}stop it with: scripts/local-cluster.sh down --clean${X}"
