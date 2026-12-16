#!/usr/bin/env bash
set -euo pipefail

USERNAME="${1:-}"
if [[ -z "$USERNAME" ]]; then
    echo "Usage: $0 USERNAME"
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

for host in "${hosts[@]}"; do
    echo "Clearing MP3 DKVS state on $host..."
    ssh -o ConnectTimeout=10 "${USERNAME}@${host}" \
        "pkill -x mp3 || true; rm -f ~/DistSystems/cassandra-key-value-store/data/store.log ~/DistSystems/cassandra-key-value-store/mp1-ref/machine.*.log"
done

echo "Cleared MP3 DKVS state across all 10 VMs."
