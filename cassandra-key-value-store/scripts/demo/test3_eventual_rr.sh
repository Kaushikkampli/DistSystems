#!/usr/bin/env bash
set -euo pipefail

# Edit these values before the demo.
SESSION="mp3-cluster"
SSH_USER="kkampli2"
INTRODUCER="fa26-cs425-8801.cs.illinois.edu"
KEY="key1"
INITIAL_FILE="data/business_8.txt"
GET_FILE="data/test3_fetched"
FAILED_HOST="fa26-cs425-8805.cs.illinois.edu"
FAILED_PANE="4"
READER_PANE="1"

HOSTS=(
    "fa26-cs425-8801.cs.illinois.edu"
    "fa26-cs425-8802.cs.illinois.edu"
    "fa26-cs425-8803.cs.illinois.edu"
    "fa26-cs425-8804.cs.illinois.edu"
    "fa26-cs425-8805.cs.illinois.edu"
    "fa26-cs425-8806.cs.illinois.edu"
    "fa26-cs425-8807.cs.illinois.edu"
    "fa26-cs425-8808.cs.illinois.edu"
    "fa26-cs425-8809.cs.illinois.edu"
    "fa26-cs425-8810.cs.illinois.edu"
)

if ! command -v tmux >/dev/null 2>&1; then
    echo "Error: tmux is not installed." >&2
    exit 1
fi
if ! tmux has-session -t "$SESSION" 2>/dev/null; then
    echo "Error: tmux session '$SESSION' is not running." >&2
    exit 1
fi

send_cli() {
    tmux send-keys -t "$SESSION:mp3.$1" "$2" C-m
}

kill_mp3() {
    ssh "${SSH_USER}@$1" \
        'pid=$(lsof -t -iUDP:5000 | head -n 1); test -n "$pid" || exit 1; kill -9 "$pid"'
}

echo "Switching all nodes to eventual-RR..."
send_cli 0 "consistency_mode eventual-RR"
sleep 5

echo "Failure-free put and get..."
send_cli 0 "put $KEY $INITIAL_FILE"
sleep 4
send_cli "$READER_PANE" "get $KEY $GET_FILE"
sleep 4
ssh "${SSH_USER}@${HOSTS[$READER_PANE]}" \
    "cd ~/DistSystems/cassandra-key-value-store && diff -u '$INITIAL_FILE' '$GET_FILE'"

echo "Failing $FAILED_HOST..."
kill_mp3 "$FAILED_HOST"
sleep 5

CLIENTS=()
for host in "${HOSTS[@]}"; do
    [[ "$host" == "$FAILED_HOST" ]] && continue
    CLIENTS+=("$host:8080")
    ((${#CLIENTS[@]} == 7)) && break
done
MULTIPUT="$KEY"
for client in "${CLIENTS[@]}"; do
    MULTIPUT+=", $client"
done
send_cli 0 "multiput ($MULTIPUT)"
sleep 10

echo "Restarting $FAILED_HOST..."
tmux send-keys -t "$SESSION:mp3.$FAILED_PANE" C-c
sleep 1
tmux send-keys -t "$SESSION:mp3.$FAILED_PANE" \
    "cd ~/DistSystems/cassandra-key-value-store && ./mp3 -introducer-ip $INTRODUCER" C-m
sleep 3
send_cli "$FAILED_PANE" "join"
echo "Waiting for $FAILED_HOST to rejoin and initialize..."
while true; do
    send_cli 0 "list_mem"
    sleep 2
    membership="$(tmux capture-pane -p -S -200 -t "$SESSION:mp3.0")"
    if grep -Fq "$FAILED_HOST" <<<"$membership"; then
        break
    fi
done
sleep 3
send_cli "$FAILED_PANE" \
    "getfromreplica ${FAILED_HOST}:8080 $KEY data/recovered_${FAILED_HOST##*-}"
sleep 3

echo "Running GET to trigger read repair..."
send_cli "$READER_PANE" "get $KEY data/test3_repaired"
sleep 12

echo "Inspect read-repair logs on all VMs:"
for host in "${HOSTS[@]}"; do
    echo "=== $host ==="
    ssh "${SSH_USER}@${host}" \
        "grep -n '\\[READ_REPAIR\\]' ~/DistSystems/cassandra-key-value-store/mp1-ref/machine.*.log || true"
done

echo "Test 3 commands completed. Use getfromreplica on all five key replicas and diff them."
