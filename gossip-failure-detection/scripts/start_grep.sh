#!/bin/bash

# Usage: ./start_grep.sh [number-of-vms] (default: 10)
NUM_VMS="${1:-10}"
DEST="/home/kkampli2/DistSystems/gossip-failure-detection/mp1-ref"

if [ "$NUM_VMS" -lt 1 ] || [ "$NUM_VMS" -gt 10 ]; then
    echo "Usage: ./start_grep.sh [number-of-vms]"
    echo "Example: ./start_grep.sh 5"
    exit 1
fi

for i in $(seq 1 "$NUM_VMS"); do
    HOST="fa26-cs425-88$(printf '%02d' "$i").cs.illinois.edu"
    LOGFILE="machine.$i.log"

    echo "===== Starting grep server on $HOST (logfile: $LOGFILE) ====="

    ssh "kkampli2@$HOST" \
        "cd '$DEST' && tmux kill-session -t grep_server 2>/dev/null || true ; tmux new-session -d -s grep_server './dist_grep_server -logfile=$LOGFILE -port=:9000'"
done

echo "✓ Grep servers started on $NUM_VMS VMs in background tmux sessions (grep_server)."
