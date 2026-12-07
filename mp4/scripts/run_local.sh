#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CONFIG_FILE="${CONFIG_FILE:-local_config.yaml}"
export CONFIG_FILE

LOG_DIR="${LOG_DIR:-$ROOT_DIR/logs}"
mkdir -p "$LOG_DIR"

if [ "$#" -eq 0 ]; then
  ARGS=(2 2 ./bin/grep hello ./bin/replace "hello,hi" input.txt output.txt)
else
  ARGS=("$@")
fi

OUTPUT_FILE="${ARGS[${#ARGS[@]}-1]}"
PIDS=()

kill_tree() {
  local pid="$1"
  local children
  children=$(pgrep -P "$pid" 2>/dev/null || true)
  for child in $children; do
    kill_tree "$child"
  done
  kill "$pid" 2>/dev/null || true
}

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if [ -n "$pid" ]; then
      kill_tree "$pid"
    fi
  done
  for pid in "${PIDS[@]:-}"; do
    if [ -n "$pid" ]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
}
trap cleanup EXIT INT TERM

check_port_free() {
  local port="$1"
  local name="$2"
  if nc -z localhost "$port" >/dev/null 2>&1; then
    echo "Error: port $port ($name) is already in use." >&2
    exit 1
  fi
}

wait_for_port() {
  local port="$1"
  local name="$2"
  local retries=50
  for _ in $(seq 1 "$retries"); do
    if nc -z localhost "$port" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Error: timed out waiting for $name on port $port. See $LOG_DIR." >&2
  exit 1
}

if [ "${SKIP_BUILD:-0}" != "1" ]; then
  echo "Building binaries..."
  mkdir -p bin
  go build -o bin/leader ./cmd/leader
  go build -o bin/source ./cmd/source
  go build -o bin/worker ./cmd/worker
  go build -o bin/rainstorm ./cmd/client
  go build -o bin/grep ./ops/grep
  go build -o bin/replace ./ops/replace
fi

check_port_free 9002 "worker"
check_port_free 9001 "source"
check_port_free 9000 "leader"

rm -f "$OUTPUT_FILE"

./bin/worker >"$LOG_DIR/worker.log" 2>&1 &
PIDS+=($!)
./bin/source >"$LOG_DIR/source.log" 2>&1 &
PIDS+=($!)
./bin/leader >"$LOG_DIR/leader.log" 2>&1 &
PIDS+=($!)

wait_for_port 9002 "worker"
wait_for_port 9001 "source"
wait_for_port 9000 "leader"

echo "Running client: ./bin/rainstorm ${ARGS[*]}"
./bin/rainstorm "${ARGS[@]}"

# Wait briefly for downstream stage output to flush to OUTPUT_FILE.
prev_size=-1
for _ in $(seq 1 50); do
  if [ -f "$OUTPUT_FILE" ]; then
    cur_size=$(wc -c < "$OUTPUT_FILE" | tr -d ' ')
    if [ "$cur_size" -gt 0 ] && [ "$cur_size" -eq "$prev_size" ]; then
      break
    fi
    prev_size="$cur_size"
  fi
  sleep 0.1
done

echo "--- Output ($OUTPUT_FILE) ---"
if [ -f "$OUTPUT_FILE" ]; then
  cat "$OUTPUT_FILE"
else
  echo "(no output file produced; check logs in $LOG_DIR)"
fi
