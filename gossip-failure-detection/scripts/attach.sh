#!/bin/bash

# Usage: ./attach.sh [number-of-vms] (default: 10)
NUM_VMS="${1:-10}"

if [ "$NUM_VMS" -lt 1 ] || [ "$NUM_VMS" -gt 10 ]; then
    echo "Usage: ./attach.sh [number-of-vms]"
    echo "Example: ./attach.sh 5   # attaches to 8801-8805"
    exit 1
fi

SESSION="cluster"

# Kill previous local cluster session if it exists
tmux kill-session -t "$SESSION" 2>/dev/null || true

# Start with VM 1
FIRST_HOST="fa26-cs425-8801.cs.illinois.edu"
REMOTE_CMD="tmux attach -t mp2 2>/dev/null || (cd /home/kkampli2/DistSystems/gossip-failure-detection && tmux new-session -s mp2 './mp2 --introducer-ip fa26-cs425-8801.cs.illinois.edu')"
tmux new-session -d -s "$SESSION" "ssh -t kkampli2@$FIRST_HOST \"$REMOTE_CMD\""

# Split and attach for remaining VMs
for i in $(seq 2 "$NUM_VMS"); do
    HOST="fa26-cs425-88$(printf '%02d' "$i").cs.illinois.edu"
    tmux split-window -t "$SESSION" "ssh -t kkampli2@$HOST \"$REMOTE_CMD\""
    tmux select-layout -t "$SESSION" tiled
done

# Synchronize typing across all panes
tmux set-window-option -t "$SESSION" synchronize-panes on

echo "Attaching to cluster tmux session ($NUM_VMS VMs)..."
echo "Tip: Typing in any pane will send input to all VMs at the same time."
echo "Tip: Toggle sync on/off by pressing: Ctrl+b, then ':setw synchronize-panes'"
tmux attach -t "$SESSION"
