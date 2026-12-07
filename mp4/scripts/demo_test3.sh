#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export CONFIG_FILE="${CONFIG_FILE:-base_config.yaml}"

PATTERN="${PATTERN:-SIGN_REGULATORY}"
FIELDS="${FIELDS:-0-2}"
DATASET="${DATASET:-MP4-data/dataset2.csv}"
DEST="${DEST:-test3_out}"
RATE="${RATE:-150}"
LW="${LW:-20}"
HW="${HW:-50}"

./bin/rainstorm 2 3 ./bin/filter "$PATTERN" ./bin/fields "$FIELDS" "$DATASET" "$DEST" false true "$RATE" "$LW" "$HW"
