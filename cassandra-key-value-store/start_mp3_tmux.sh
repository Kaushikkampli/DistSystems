#!/usr/bin/env bash
set -euo pipefail

USERNAME="${1:-}"
START_MP3=false
SESSION="mp3-cluster-2"
INTRODUCER="fa26-cs425-8801.cs.illinois.edu"

if [[ -z "$USERNAME" ]]; then
    echo "Usage: $0 USERNAME [--start]"
    echo "  --start  Start ./mp3 on each node after connecting"
    exit 1
fi

if [[ "${2:-}" == "--start" ]]; then
    START_MP3=true
elif [[ -n "${2:-}" ]]; then
    echo "Unknown option: $2"
    exit 1
fi

if ! command -v tmux >/dev/null 2>&1; then
    echo "Error: tmux is not installed."
    exit 1
fi

if tmux has-session -t "$SESSION" 2>/dev/null; then
    echo "Error: tmux session '$SESSION' already exists."
    echo "Attach with: tmux attach -t $SESSION"
    exit 1
fi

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

tmux new-session -d -s "$SESSION" -n mp3

pane_ids=()
for index in "${!hosts[@]}"; do
    host="${hosts[$index]}"
    if (( index > 0 )); then
        pane_id="$(tmux split-window -t "$SESSION:mp3" -v -P -F '#{pane_id}')"
        tmux select-layout -t "$SESSION:mp3" tiled
    else
        pane_id="$(tmux list-panes -t "$SESSION:mp3" -F '#{pane_id}' | head -n 1)"
    fi
    pane_ids+=("$pane_id")

    if [[ "$START_MP3" == true ]]; then
        if (( index == 0 )); then
            remote_command="cd ~/DistSystems/cassandra-key-value-store && ./mp3; exec bash -l"
        else
            remote_command="cd ~/DistSystems/cassandra-key-value-store && ./mp3 -introducer-ip $INTRODUCER; exec bash -l"
        fi
        command="ssh -tt ${USERNAME}@${host} '$remote_command'"
    else
        command="ssh -tt ${USERNAME}@${host} 'cd ~/DistSystems/cassandra-key-value-store && exec bash -l'"
    fi
    tmux select-pane -t "$pane_id" -T "$host"
    tmux send-keys -t "$pane_id" "$command" C-m
done

if [[ "$START_MP3" == true ]]; then
    sleep 3
    for index in "${!hosts[@]}"; do
        if (( index > 0 )); then
            tmux send-keys -t "${pane_ids[$index]}" "join" C-m
        fi
    done
fi

tmux select-pane -t "${pane_ids[0]}"
tmux attach-session -t "$SESSION"
