#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CONFIG_FILE="${CONFIG_FILE:-base_config.yaml}"

DATASET="${DATASET:-MP4-data/dataset1.csv}"
DEST="${DEST:-test0_out}"
RATE="${RATE:-200}"

./bin/rainstorm 1 3 ./bin/identity "" "$DATASET" "$DEST" true false "$RATE"
