#!/bin/bash

if [ -z "$1" ] || [ "$1" -lt 1 ] || [ "$1" -gt 10 ]; then
    echo "Usage: ./deploy.sh <number-of-vms>"
    echo "Example: ./deploy.sh 5   # deploys to 8801-8805"
    exit 1
fi

MAX_VM="$1"
DEST="/home/kkampli2/DistSystems/gossip-failure-detection"

for i in $(seq 1 "$MAX_VM"); do
    HOST="fa26-cs425-88$(printf '%02d' "$i").cs.illinois.edu"

    echo "===== Deploying to $HOST ====="

    ssh "kkampli2@$HOST" "
        rm -f /home/kkampli2/DistSystems/gossip-failure-detection &&
        mkdir -p '$DEST'
    "

    rsync -az --delete \
        --exclude='.git/' \
        "$PWD/" "kkampli2@$HOST:$DEST/"

    if [ $? -eq 0 ]; then
        echo "✓ $HOST updated"
    else
        echo "✗ $HOST failed"
    fi
done