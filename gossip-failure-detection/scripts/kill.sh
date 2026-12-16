#!/bin/bash

if [ -z "$1" ] || [ "$1" -lt 1 ] || [ "$1" -gt 10 ]; then
    echo "Usage: ./kill-run.sh <number-of-vms>"
    echo "Example: ./kill-run.sh 5"
    exit 1
fi

MAX_VM="$1"

for i in $(seq 1 "$MAX_VM"); do
    HOST="fa26-cs425-88$(printf '%02d' "$i").cs.illinois.edu"

    echo "===== Stopping MP2 on $HOST ====="

    ssh "kkampli2@$HOST" \
        "tmux kill-session -t mp2 2>/dev/null || true"
done