#!/usr/bin/env bash
set -euo pipefail

SSH_USER="${SSH_USER:-kkampli2}"
REMOTE_DIR="${REMOTE_DIR:-\$HOME/DistSystems/cassandra-key-value-store}"
SESSION="mp1-grep"
PORT="${PORT:-9000}"

hosts=(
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
    echo "Error: tmux is not installed locally." >&2
    exit 1
fi

if tmux has-session -t "$SESSION" 2>/dev/null; then
    echo "Error: tmux session '$SESSION' already exists." >&2
    echo "Stop it with: tmux kill-session -t $SESSION" >&2
    exit 1
fi

tmux new-session -d -s "$SESSION" -n servers

for index in "${!hosts[@]}"; do
    host="${hosts[$index]}"
    machine_number=$((index + 1))
    if (( index > 0 )); then
        tmux split-window -t "$SESSION:servers" -v >/dev/null
        tmux select-layout -t "$SESSION:servers" tiled
    fi

    pane="$(tmux list-panes -t "$SESSION:servers" -F '#{pane_id}' | tail -n 1)"
    tmux select-pane -t "$pane" -T "$host"
    remote_command="cd $REMOTE_DIR && mkdir -p mp1-ref && exec ./mp1-ref/dist_grep_server -logfile=mp1-ref/machine.${machine_number}.log -port=:${PORT}"
    tmux send-keys -t "$pane" "ssh -tt ${SSH_USER}@${host} '$remote_command'" C-m
    echo "Started grep server on $host"
done

echo
echo "All grep servers launched in tmux session '$SESSION'."
echo "Attach with: tmux attach -t $SESSION"
echo "Stop the launcher session with: tmux kill-session -t $SESSION"
