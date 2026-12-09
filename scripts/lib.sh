#!/usr/bin/env bash
# Shared helpers for the test scripts in scripts/. Source it, don't run it:
#
#   source "$(dirname "$0")/lib.sh"
#
# Expects MKCTL_SERVER to be set (the API server URL) before `api` is used.
#
# Cleanup: this file installs ONE exit trap (`cleanup`). Scripts don't set
# their own trap; they register what must be cleaned up instead:
#   start_bg <log file> <command...>   background process, stopped on exit
#   track_file <path>                  file or directory, deleted on exit
#   on_failure <function>              called first if the script fails
#                                      (e.g. to print logs)
#   on_exit <function>                 called on every exit, before the
#                                      background processes are stopped
#                                      (e.g. to stop a cluster)

# ---------------------------------------------------------------------------
# Output and checks (same as in smoke-test.sh)
# ---------------------------------------------------------------------------

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

step() {
    echo
    echo "==> $*"
}

# expect_eq ACTUAL EXPECTED MESSAGE
expect_eq() {
    if [ "$1" != "$2" ]; then
        fail "$3: expected '$2', got '$1'"
    fi
}

# ---------------------------------------------------------------------------
# Cleanup on exit
# ---------------------------------------------------------------------------

CLEANUP_PIDS=()
CLEANUP_PATHS=()
FAILURE_HOOK=""
EXIT_HOOKS=()

# track_file PATH: delete PATH (file or directory) when the script exits.
track_file() {
    CLEANUP_PATHS+=("$1")
}

# on_failure FUNCTION: call FUNCTION before cleaning up if the script fails.
on_failure() {
    FAILURE_HOOK="$1"
}

# on_exit FUNCTION: call FUNCTION when the script exits (success or failure).
on_exit() {
    EXIT_HOOKS+=("$1")
}

# start_bg LOG_FILE COMMAND...: run COMMAND in the background with its output
# in LOG_FILE, and stop it when the script exits. Sets LAST_PID.
start_bg() {
    local log="$1"
    shift
    "$@" >"$log" 2>&1 &
    LAST_PID=$!
    CLEANUP_PIDS+=("$LAST_PID")
}

# The one exit trap: print logs on failure, run the exit hooks, stop
# background processes, then delete temp files.
cleanup() {
    local status=$?
    trap - EXIT
    if [ "$status" -ne 0 ] && [ -n "$FAILURE_HOOK" ]; then
        "$FAILURE_HOOK" || true
    fi
    # `${a[@]+"${a[@]}"}` instead of `"${a[@]}"`: macOS's bash 3.2 treats an
    # empty array as unbound under `set -u`, which would abort the cleanup
    # and leave background processes running.
    local hook
    for hook in ${EXIT_HOOKS[@]+"${EXIT_HOOKS[@]}"}; do
        "$hook" || true
    done
    local pid
    for pid in ${CLEANUP_PIDS[@]+"${CLEANUP_PIDS[@]}"}; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in ${CLEANUP_PIDS[@]+"${CLEANUP_PIDS[@]}"}; do
        wait "$pid" 2>/dev/null || true
    done
    if [ "${#CLEANUP_PATHS[@]}" -gt 0 ]; then
        rm -rf "${CLEANUP_PATHS[@]}"
    fi
    exit "$status"
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# Calling the API server
# ---------------------------------------------------------------------------
#
# Store results of `api` in a variable before use (x="$(api ...)"). With
# `set -e` that stops the script when a call fails; inside
# `for x in $(api ...)` a failure would be silently ignored.

BODY_FILE="$(mktemp)"
track_file "$BODY_FILE"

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

# ---------------------------------------------------------------------------
# Waiting and environment checks
# ---------------------------------------------------------------------------

# wait_for SECONDS DESCRIPTION COMMAND...
# Runs COMMAND every second until it succeeds; fails the script if it still
# hasn't after SECONDS. Use this instead of a fixed `sleep`: it is as fast as
# the cluster allows, and a timeout says exactly what didn't happen.
wait_for() {
    local timeout="$1" description="$2"
    shift 2
    local start=$SECONDS
    until "$@"; do
        if [ $((SECONDS - start)) -ge "$timeout" ]; then
            fail "timed out after ${timeout}s waiting for: $description"
        fi
        sleep 1
    done
    echo "ok: $description (after $((SECONDS - start))s)"
}

# need_tools TOOL...: fail unless every TOOL is installed.
need_tools() {
    local tool
    for tool in "$@"; do
        command -v "$tool" >/dev/null || fail "$tool is not installed"
    done
}

# port_in_use PORT: succeeds if something on this machine accepts
# connections on PORT (uses bash's /dev/tcp, no extra tools).
port_in_use() {
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}
