#!/usr/bin/env bash
set -euo pipefail

# Edit these values to match the key's current five replicas.
SESSION="mp3-cluster"
SSH_USER="kkampli2"
INTRODUCER="fa26-cs425-8801.cs.illinois.edu"
KEY="demo_key_1"
UPDATED_FILE="data/business_6.txt"
GET_FILE="data/test2_fetched"

FIRST_FAILED_HOSTS=(
    "fa26-cs425-8808.cs.illinois.edu"
    "fa26-cs425-8810.cs.illinois.edu"
)
FIRST_FAILED_PANES=(7 9)

SECOND_FAILED_HOSTS=(
    "fa26-cs425-8805.cs.illinois.edu"
    "fa26-cs425-8806.cs.illinois.edu"
)
SECOND_FAILED_PANES=(4 5)

ALIVE_HOSTS=(
    "fa26-cs425-8801.cs.illinois.edu"
    "fa26-cs425-8808.cs.illinois.edu"
    "fa26-cs425-8810.cs.illinois.edu"
)
ALIVE_PANES=(0 7 9)

if ! command -v tmux >/dev/null 2>&1; then
    echo "Error: tmux is not installed." >&2
    exit 1
fi

if ! tmux has-session -t "$SESSION" 2>/dev/null; then
    echo "Error: tmux session '$SESSION' is not running." >&2
    exit 1
fi

send_cli() {
    local pane="$1"
    local command="$2"
    tmux send-keys -t "$SESSION:mp3.$pane" "$command" C-m
}

kill_mp3() {
    local host="$1"
    echo "Force-killing MP3 on $host..."
    ssh "${SSH_USER}@${host}" \
        'pid=$(lsof -t -iUDP:5000 | head -n 1); test -n "$pid" || { echo "MP3 process not found" >&2; exit 1; }; kill -9 "$pid"'
}

restart_mp3() {
    local host="$1"
    local pane="$2"
    echo "Restarting $host..."
    send_cli "$pane" "cd ~/DistSystems/mp3 && ./mp3 -introducer-ip $INTRODUCER"
}

echo "Test 2 assumes Test 1 completed and the cluster is already in strong mode."
echo "Do not run consistency_mode strong here; switching modes clears data."

for index in "${!FIRST_FAILED_HOSTS[@]}"; do
    kill_mp3 "${FIRST_FAILED_HOSTS[$index]}"
done
sleep 5

echo "Verify the two failures with list_mem_debug in a live pane."
send_cli 0 "list_mem_debug"
sleep 2

echo "Writing '$KEY' while two replicas are down..."
send_cli 0 "put $KEY $UPDATED_FILE"
sleep 5

for index in "${!FIRST_FAILED_HOSTS[@]}"; do
    restart_mp3 "${FIRST_FAILED_HOSTS[$index]}" "${FIRST_FAILED_PANES[$index]}"
done
sleep 10

echo "Inspecting the two restarted replicas before the second failure..."
for index in "${!FIRST_FAILED_HOSTS[@]}"; do
    host="${FIRST_FAILED_HOSTS[$index]}"
    pane="${FIRST_FAILED_PANES[$index]}"
    output="data/restarted_${host##*-}"
    send_cli "$pane" "getfromreplica ${host}:8080 $KEY $output"
done
sleep 3

for index in "${!SECOND_FAILED_HOSTS[@]}"; do
    kill_mp3 "${SECOND_FAILED_HOSTS[$index]}"
done
sleep 5

echo "Getting the newest value with three replicas alive..."
send_cli 0 "get $KEY $GET_FILE"
sleep 5

echo "Comparing the quorum GET with the expected value..."
ssh "${SSH_USER}@${ALIVE_HOSTS[0]}" \
    "cd ~/DistSystems/mp3 && diff -u -- '$UPDATED_FILE' '$GET_FILE'"

echo "Reading each of the three alive replicas directly..."
for index in "${!ALIVE_HOSTS[@]}"; do
    host="${ALIVE_HOSTS[$index]}"
    pane="${ALIVE_PANES[$index]}"
    output="data/test2_replica_${host##*-}"
    send_cli "$pane" "getfromreplica ${host}:8080 $KEY $output"
done
sleep 5

for host in "${ALIVE_HOSTS[@]}"; do
    output="data/test2_replica_${host##*-}"
    echo "Comparing $host..."
    ssh "${SSH_USER}@${host}" \
        "cd ~/DistSystems/mp3 && diff -u -- '$UPDATED_FILE' '$output'"
done

echo "Test 2 completed: strong read and all three alive replicas match."
