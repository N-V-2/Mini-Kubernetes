#!/usr/bin/env bash
# Runs a whole Mini-Kubernetes cluster on ONE machine with ONE Docker:
# the API server, the control plane and 3 kubelets (worker-1..3).
#
# The kubelets share the Docker daemon but never touch each other's
# containers: every container carries its node's label (minik8s.node=...).
#
# Usage:
#   scripts/local-cluster.sh up               build, then start everything (fresh database)
#   scripts/local-cluster.sh status           what is running + `mkctl get nodes` / `get pods`
#   scripts/local-cluster.sh stop-node NAME   stop one kubelet (e.g. worker-2): failure demo
#   scripts/local-cluster.sh start-node NAME  start it again
#   scripts/local-cluster.sh restart-apiserver [SECONDS]
#                                             stop the API server, wait (default 5 s), start it
#                                             again with the SAME database: state survives
#   scripts/local-cluster.sh logs NAME        follow a log: apiserver, controlplane or worker-N
#   scripts/local-cluster.sh down [--clean]   stop everything; --clean also removes all
#                                             minik8s containers
#
# Environment (optional):
#   MINIK8S_NODES        number of workers            (default 3)
#   MINIK8S_NODE_CPU     CPU per worker, millicores   (default 2000)
#   MINIK8S_NODE_MEM     memory per worker, MB        (default 2048)
#   MINIK8S_CLUSTER_DIR  logs, pids and database      (default $TMPDIR/minik8s-cluster)
#
# Ports: API server 6443, kubelets 10251, 10252, ... (one per worker).
# Needs bash, curl and Docker (macOS or Linux; on Windows use WSL or Git Bash).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$REPO_ROOT/target/debug"
NODES="${MINIK8S_NODES:-3}"
NODE_CPU="${MINIK8S_NODE_CPU:-2000}"
NODE_MEM="${MINIK8S_NODE_MEM:-2048}"
TMP_BASE="${TMPDIR:-/tmp}"
DIR="${MINIK8S_CLUSTER_DIR:-${TMP_BASE%/}/minik8s-cluster}"
DIR="${DIR%/}"
API="http://127.0.0.1:6443"
FIRST_KUBELET_PORT=10251

# Colours for this script's messages: only on a terminal, and not with
# NO_COLOR set (https://no-color.org). Piped output stays plain.
if [ -t 1 ] && [ -z "${NO_COLOR:-}" ]; then
    BOLD=$'\033[1m' GREEN=$'\033[32m' YELLOW=$'\033[33m' RED=$'\033[1;31m' GREY=$'\033[90m' RESET=$'\033[0m'
else
    BOLD='' GREEN='' YELLOW='' RED='' GREY='' RESET=''
fi
if [ -t 2 ] && [ -z "${NO_COLOR:-}" ]; then ERR_RED=$'\033[1;31m' ERR_RESET=$'\033[0m'; else ERR_RED='' ERR_RESET=''; fi

die() {
    echo "${ERR_RED}error:${ERR_RESET} $*" >&2
    exit 1
}

# heading TEXT: a bold "==> TEXT" line.
heading() { echo "${BOLD}==> $*${RESET}"; }

pid_file() { echo "$DIR/pids/$1.pid"; }
log_file() { echo "$DIR/logs/$1.log"; }

# is_running NAME: is the process we started under NAME still alive?
is_running() {
    local file
    file="$(pid_file "$1")"
    [ -f "$file" ] && kill -0 "$(cat "$file")" 2>/dev/null
}

# start NAME COMMAND...: runs COMMAND in the background, output to NAME's log.
start() {
    local name="$1"
    shift
    if is_running "$name"; then
        echo "  ${YELLOW}$name is already running${RESET} (pid $(cat "$(pid_file "$name")"))"
        return
    fi
    mkdir -p "$DIR/pids" "$DIR/logs"
    echo "--- started $(date) ---" >>"$(log_file "$name")"
    # NO_COLOR: plain text in the log files (`logs NAME` adds colour when shown).
    NO_COLOR=1 nohup "$@" >>"$(log_file "$name")" 2>&1 &
    echo $! >"$(pid_file "$name")"
    echo "  ${GREEN}started${RESET} ${BOLD}$name${RESET} ${GREY}(pid $!, log $(log_file "$name"))${RESET}"
}

# stop NAME: SIGTERM (graceful), SIGKILL after 20 s.
stop() {
    local name="$1" pid i
    if ! is_running "$name"; then
        rm -f "$(pid_file "$name")"
        return
    fi
    pid="$(cat "$(pid_file "$name")")"
    kill -TERM "$pid" 2>/dev/null || true
    for i in $(seq 1 40); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.5
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "  ${RED}$name did not stop in 20 s; killing it${RESET}"
        kill -KILL "$pid" 2>/dev/null || true
    fi
    rm -f "$(pid_file "$name")"
    echo "  ${YELLOW}stopped${RESET} ${BOLD}$name${RESET}"
}

worker_names() {
    local i
    for i in $(seq 1 "$NODES"); do echo "worker-$i"; done
}

# worker_port NAME: worker-1 → 10251, worker-2 → 10252, ...
worker_port() {
    local n="${1#worker-}"
    case "$n" in
    '' | *[!0-9]*) die "unknown node '$1' (expected worker-1 .. worker-$NODES)" ;;
    esac
    [ "$n" -ge 1 ] && [ "$n" -le "$NODES" ] || die "unknown node '$1' (expected worker-1 .. worker-$NODES)"
    echo $((FIRST_KUBELET_PORT + n - 1))
}

# Starts the API server on the cluster's database (kept as it is).
start_apiserver() {
    start apiserver env MINIK8S_DB="$DIR/mk.db" "$BIN/apiserver"
    wait_for "the API server" 15 curl -sf "$API/nodes"
}

start_worker() {
    local name="$1" port
    port="$(worker_port "$name")"
    start "$name" "$BIN/kubelet" \
        --node-name "$name" \
        --api-server "$API" \
        --listen-addr "127.0.0.1:$port" \
        --capacity-cpu-millis "$NODE_CPU" \
        --capacity-memory-mb "$NODE_MEM"
}

# wait_for WHAT SECONDS COMMAND...: retries COMMAND until it succeeds.
wait_for() {
    local what="$1" seconds="$2" i
    shift 2
    for i in $(seq 1 $((seconds * 2))); do
        if "$@" >/dev/null 2>&1; then return 0; fi
        sleep 0.5
    done
    die "$what did not come up within ${seconds}s (see the logs in $DIR/logs)"
}

ready_nodes() {
    curl -sf "$API/nodes" | grep -o '"status":"Ready"' | wc -l | tr -d ' '
}

all_nodes_ready() { [ "$(ready_nodes)" -ge "$NODES" ]; }

cmd_up() {
    command -v docker >/dev/null || die "docker not found"
    docker info >/dev/null 2>&1 || die "Docker is not running"
    is_running apiserver && die "the cluster is already running (scripts/local-cluster.sh down first)"
    if curl -s -o /dev/null "$API/nodes"; then
        die "something else is already listening on port 6443 (another apiserver?)"
    fi

    heading "Building"
    (cd "$REPO_ROOT" && cargo build -q -p apiserver -p controlplane -p kubelet -p cli)

    heading "Starting the control plane ${RESET}${GREY}(state in $DIR)"
    mkdir -p "$DIR"
    rm -f "$DIR/mk.db" "$DIR/mk.db-wal" "$DIR/mk.db-shm" "$DIR/mk.db-journal"
    start_apiserver
    start controlplane env MINIK8S_API="$API" "$BIN/controlplane"

    heading "Starting $NODES workers (${NODE_CPU}m CPU / ${NODE_MEM} MB each)"
    local name
    for name in $(worker_names); do start_worker "$name"; done
    wait_for "$NODES Ready nodes" 30 all_nodes_ready

    echo
    "$BIN/mkctl" --server "$API" get nodes
    echo
    echo "${GREEN}${BOLD}Cluster is up.${RESET} Try:"
    echo "  target/debug/mkctl apply -f examples/hello.yaml"
    echo "  target/debug/mkctl get pods --watch"
    echo "  scripts/local-cluster.sh stop-node worker-2"
    echo "  scripts/local-cluster.sh down --clean"
}

cmd_status() {
    local name
    echo "${BOLD}Components${RESET} ${GREY}(logs in $DIR/logs)${RESET}"
    for name in apiserver controlplane $(worker_names); do
        if is_running "$name"; then
            printf '  %-13s %srunning%s (pid %s)\n' "$name" "$GREEN" "$RESET" "$(cat "$(pid_file "$name")")"
        else
            printf '  %-13s %sstopped%s\n' "$name" "$RED" "$RESET"
        fi
    done
    if is_running apiserver; then
        echo
        "$BIN/mkctl" --server "$API" get nodes || true
        echo
        "$BIN/mkctl" --server "$API" get pods || true
    fi
}

cmd_down() {
    local clean="${1:-}" name
    [ -z "$clean" ] || [ "$clean" = "--clean" ] || die "unknown option '$clean' (only --clean)"
    heading "Stopping ${RESET}${GREY}(containers are left running unless --clean)"
    for name in $(worker_names); do stop "$name"; done
    stop controlplane
    stop apiserver
    if [ "$clean" = "--clean" ]; then
        local ids
        ids="$(docker ps -aq --filter label=minik8s.managed=true)"
        if [ -n "$ids" ]; then
            # shellcheck disable=SC2086 # one id per word
            docker rm -f $ids >/dev/null
            echo "  ${YELLOW}removed${RESET} $(echo "$ids" | wc -l | tr -d ' ') minik8s container(s)"
        fi
    fi
}

# colorize_log: colours log lines as they are shown (the files stay plain):
# timestamp grey, INFO green, WARN yellow, ERROR red, pod=/node= values bold.
colorize_log() {
    sed -E \
        -e "s/^([0-9]{4}-[0-9-]+T[0-9:.]+Z)/${GREY}\\1${RESET}/" \
        -e "s/ INFO / ${GREEN}INFO${RESET} /" \
        -e "s/ WARN / ${YELLOW}WARN${RESET} /" \
        -e "s/ ERROR / ${RED}ERROR${RESET} /" \
        -e "s/ (pod|node)=([^ ]+)/ \\1=${BOLD}\\2${RESET}/g"
}

cmd_logs() {
    local name="${1:-}"
    [ -n "$name" ] || die "usage: $0 logs apiserver|controlplane|worker-N"
    [ -f "$(log_file "$name")" ] || die "no log for '$name' in $DIR/logs"
    if [ -n "$RESET" ]; then
        tail -n 50 -f "$(log_file "$name")" | colorize_log
    else
        tail -n 50 -f "$(log_file "$name")"
    fi
}

case "${1:-}" in
up) cmd_up ;;
status) cmd_status ;;
down) cmd_down "${2:-}" ;;
stop-node)
    [ -n "${2:-}" ] || die "usage: $0 stop-node worker-N"
    worker_port "$2" >/dev/null
    stop "$2"
    ;;
restart-apiserver)
    is_running apiserver || die "the API server is not running (scripts/local-cluster.sh up)"
    pause="${2:-5}"
    case "$pause" in '' | *[!0-9]*) die "usage: $0 restart-apiserver [SECONDS]" ;; esac
    stop apiserver
    echo "  ${YELLOW}API server down for ${pause}s${RESET} (containers keep running; kubelets keep retrying)"
    sleep "$pause"
    start_apiserver
    echo "  ${GREEN}API server back${RESET} on the same database ${GREY}($DIR/mk.db)${RESET}"
    ;;
start-node)
    [ -n "${2:-}" ] || die "usage: $0 start-node worker-N"
    is_running apiserver || die "the cluster is not running (scripts/local-cluster.sh up)"
    start_worker "$2"
    ;;
logs) cmd_logs "${2:-}" ;;
*)
    sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
