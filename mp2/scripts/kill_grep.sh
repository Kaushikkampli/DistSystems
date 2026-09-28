#!/bin/bash

# Usage: ./kill_grep.sh [number-of-vms] (default: 10)
NUM_VMS="${1:-10}"

for i in $(seq 1 "$NUM_VMS"); do
    HOST="fa26-cs425-88$(printf '%02d' "$i").cs.illinois.edu"

    echo "Stopping grep server on $HOST..."
    ssh "kkampli2@$HOST" "tmux kill-session -t grep_server 2>/dev/null || true"
done

echo "✓ Grep servers stopped."
