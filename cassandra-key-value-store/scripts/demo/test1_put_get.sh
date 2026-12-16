#!/usr/bin/env bash
set -euo pipefail

# Edit these values before the demo.
SESSION="mp3-cluster"
SSH_USER="kkampli2"
WRITER_PANE="0"
READER_PANE="1"
WRITER_VM="fa26-cs425-8801.cs.illinois.edu"
READER_VM="fa26-cs425-8802.cs.illinois.edu"
KEY="demo_key_1"
KEYS=("key1" "key2" "key3" "key4" "key5")
INPUT_FILES=(
    "data/business_1.txt"
    "data/business_2.txt"
    "data/business_3.txt"
    "data/business_4.txt"
    "data/business_5.txt"
)
CHECK_KEY="${KEYS[0]}"
CHECK_INPUT_FILE="${INPUT_FILES[0]}"
OUTPUT_FILE="data/key1-fetched"
REMOTE_DIR="\$HOME/DistSystems/cassandra-key-value-store"
EXPECTED_HOSTS=(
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
    echo "Start it with: ./start_mp3_tmux.sh kkampli2" >&2
    exit 1
fi

send_cli_command() {
    local pane="$1"
    local command="$2"
    tmux send-keys -t "$SESSION:mp3.$pane" "$command" C-m
}

echo "Waiting for all ${#EXPECTED_HOSTS[@]} nodes to join..."
send_cli_command "$WRITER_PANE" "list_mem"
for attempt in {1..15}; do
    membership="$(tmux capture-pane -p -t "$SESSION:mp3.$WRITER_PANE" -S -200)"
    all_present=true
    for host in "${EXPECTED_HOSTS[@]}"; do
        if ! grep -Fq "$host" <<<"$membership"; then
            all_present=false
            break
        fi
    done
    if [[ "$all_present" == true ]]; then
        echo "All nodes are members."
        break
    fi
    if (( attempt == 15 )); then
        echo "Error: not all expected nodes are present in membership." >&2
        printf '%s\n' "$membership" >&2
        exit 1
    fi
    sleep 2
done

echo "Setting all nodes to strong mode from $WRITER_VM..."
send_cli_command "$WRITER_PANE" "consistency_mode strong"
sleep 2

for index in "${!KEYS[@]}"; do
    echo "Putting '${KEYS[$index]}' from $WRITER_VM using '${INPUT_FILES[$index]}'..."
    send_cli_command "$WRITER_PANE" "put ${KEYS[$index]} ${INPUT_FILES[$index]}"
    sleep 3
done

echo "Inspecting key placement and membership..."
send_cli_command "$WRITER_PANE" "ls $CHECK_KEY"
send_cli_command "$WRITER_PANE" "list_mem_ids"
send_cli_command "$WRITER_PANE" "liststore"
sleep 2

echo "Getting '$CHECK_KEY' on different reader VM $READER_VM..."
send_cli_command "$READER_PANE" "get $CHECK_KEY $OUTPUT_FILE"
sleep 3

echo "Comparing fetched file with the original on $READER_VM..."
ssh "${SSH_USER}@${READER_VM}" "cd $REMOTE_DIR && diff -u -- '$CHECK_INPUT_FILE' '$OUTPUT_FILE'"

echo "Test 1 completed: fetched file matches the input file."
