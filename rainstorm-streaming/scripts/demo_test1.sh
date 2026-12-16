#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CONFIG_FILE="${CONFIG_FILE:-base_config.yaml}"

PATTERN="${PATTERN:-Bicycle}"
COL="${COL:-2}"
DATASET="${DATASET:-MP4-data/dataset1.csv}"
DEST="${DEST:-test1_out}"
RATE="${RATE:-100}"

./bin/rainstorm 2 3 ./bin/filter "$PATTERN" ./bin/aggregate "$COL" "$DATASET" "$DEST" true false "$RATE"
