#!/bin/bash

if [ -z "$1" ] || [ "$1" -lt 1 ] || [ "$1" -gt 10 ]; then
    echo "Usage: ./build-run.sh <number-of-vms>"
    echo "Example: ./build-run.sh 5"
    exit 1
fi

MAX_VM="$1"
DEST="/home/kkampli2/DistSystems/gossip-failure-detection"

for i in $(seq 1 "$MAX_VM"); do
    HOST="fa26-cs425-88$(printf '%02d' "$i").cs.illinois.edu"

    echo "===== Building and starting on $HOST ====="

    ssh "kkampli2@$HOST" \
        "cd '$DEST' && go build -o mp2 . && tmux kill-session -t mp2 2>/dev/null || true && tmux new-session -d -s mp2 './mp2 --introducer-ip fa26-cs425-8801.cs.illinois.edu'"
done