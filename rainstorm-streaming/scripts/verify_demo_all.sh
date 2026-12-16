#!/usr/bin/env bash
set -euo pipefail

USERNAME="${1:-}"
if [[ -z "$USERNAME" ]]; then
    echo "Usage: $0 USERNAME"
    exit 1
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

LEADER_HOST="fa26-cs425-8801.cs.illinois.edu"
SOURCE_HOST="fa26-cs425-8802.cs.illinois.edu"
HOSTS=(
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
RUN_TAG="$(date +%s)"

ssh_run() {
    local host="$1"
    shift
    ssh -o ConnectTimeout=10 "${USERNAME}@${host}" "$@"
}

cleanup() {
    echo "Cleaning up remote MP4 & MP3 processes..."
    for h in "${HOSTS[@]}"; do
        ssh_run "$h" "pkill -f './bin/(leader|source|worker)' || true; pkill -x mp3 || true" >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT

wait_for_source_done() {
    local run_id="$1"
    local timeout_sec="${2:-180}"
    local elapsed=0
    while (( elapsed < timeout_sec )); do
        if ssh_run "$SOURCE_HOST" "grep -q 'Finished producing and acking.*${run_id}' ~/DistSystems/rainstorm-streaming/logs/source.log 2>/dev/null"; then
            return 0
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    echo "ERROR: timed out waiting for Source to finish run $run_id" >&2
    return 1
}

echo "=== 1. Deploying MP4 to all 10 VMs ==="
python3 scripts/deploy_mp4.py "$USERNAME"

echo "=== 2. Building MP4 and clearing old MP3/MP4 state ==="
./scripts/clear_mp3_runs.sh "$USERNAME"
for h in "${HOSTS[@]}"; do
    ssh_run "$h" "pkill -f './bin/(leader|source|worker)' || true; cd ~/DistSystems/rainstorm-streaming && mkdir -p logs && rm -f logs/*.log && make build" &
done
wait

echo "=== 3. Starting MP3 DKVS cluster ==="
ssh_run "$LEADER_HOST" "cd ~/DistSystems/cassandra-key-value-store && (while true; do sleep 3600; done) | nohup ./mp3 >/tmp/mp3_verify.log 2>&1 &"
sleep 2
for i in "${!HOSTS[@]}"; do
    if (( i == 0 )); then continue; fi
    ssh_run "${HOSTS[$i]}" "cd ~/DistSystems/cassandra-key-value-store && (sleep 3; echo join; while true; do sleep 3600; done) | nohup ./mp3 -introducer-ip $LEADER_HOST >/tmp/mp3_verify.log 2>&1 &"
done
sleep 5

echo "=== 4. Starting MP4 leader (8801), source (8802), workers (8803-8810) ==="
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml nohup ./bin/leader >logs/leader.log 2>&1 </dev/null &"
ssh_run "$SOURCE_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml nohup ./bin/source >logs/source.log 2>&1 </dev/null &"
for i in "${!HOSTS[@]}"; do
    if (( i < 2 )); then continue; fi
    ssh_run "${HOSTS[$i]}" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml nohup ./bin/worker >logs/worker.log 2>&1 </dev/null &"
done
sleep 3

echo "=== TEST 0: Identity @ 200 tuples/sec ==="
OUT0="test0_out_${RUN_TAG}"
T0_OUT="$(ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && DEST=$OUT0 ./scripts/demo_test0.sh" 2>&1)"
echo "$T0_OUT"
RUN0="$(echo "$T0_OUT" | grep -oE 'run_id:"[^"]+"' | cut -d'"' -f2)"
wait_for_source_done "$RUN0" 120
sleep 2
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/terminate_run $RUN0"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/final_stage_output $OUT0 /tmp/${OUT0}.csv"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && diff <(sort MP4-data/dataset1.csv) <(sort /tmp/${OUT0}.csv)"
echo "PASS: Test 0"

echo "=== TEST 1: Filter + AggregateByKey (no failures) @ 100 tuples/sec ==="
OUT1="test1_out_${RUN_TAG}"
T1_START=$(date +%s)
T1_OUT="$(ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && DEST=$OUT1 ./scripts/demo_test1.sh" 2>&1)"
echo "$T1_OUT"
RUN1="$(echo "$T1_OUT" | grep -oE 'run_id:"[^"]+"' | cut -d'"' -f2)"
wait_for_source_done "$RUN1" 120
T1_DUR=$(( $(date +%s) - T1_START ))
sleep 2
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/terminate_run $RUN1"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/final_stage_output $OUT1 /tmp/${OUT1}.csv"
ssh_run "$LEADER_HOST" "python3 -c '
expected = {\"R7-9A\": 25, \"D11-1\": 9, \"R3-17\": 8, \"R4-4\": 2, \"R7-9\": 2, \"R7-201P\": 1, \"R9-5\": 1}
final_counts = {}
with open(\"/tmp/${OUT1}.csv\") as f:
    for line in f:
        line = line.rstrip(\"\n\")
        if not line: continue
        k, v = line.rsplit(\" \", 1)
        final_counts[k] = int(v)
for k, want in expected.items():
    got = final_counts.get(k)
    assert got == want, f\"{k}: got {got}, want {want}\"
print(\"Verified all expected counts:\", expected)
'"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && grep -q 'TASK_RATE' audit_logs/leader_${RUN1}_*.log"
echo "PASS: Test 1 (source duration=${T1_DUR}s)"

echo "=== TEST 2: Filter + AggregateByKey (kill_task failure recovery) @ 100 tuples/sec ==="
OUT2="test2_out_${RUN_TAG}"
T2_OUT="$(ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && DEST=$OUT2 ./scripts/demo_test2.sh" 2>&1)"
echo "$T2_OUT"
RUN2="$(echo "$T2_OUT" | grep -oE 'run_id:"[^"]+"' | cut -d'"' -f2)"
sleep 10
TASKS_OUT="$(ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/list_tasks")"
echo "$TASKS_OUT"
VICTIM_LINE="$(echo "$TASKS_OUT" | grep 'op_exe=./bin/filter' | head -n 1)"
VICTIM_VM="$(echo "$VICTIM_LINE" | sed -n 's/.*VM=\([^ ]*\).*/\1/p')"
VICTIM_PID="$(echo "$VICTIM_LINE" | sed -n 's/.*PID=\([0-9]*\).*/\1/p')"
VICTIM_TASK="$(echo "$VICTIM_LINE" | sed -n 's/.*task=\([^)]*\)).*/\1/p')"
echo "Killing Stage 1 task=$VICTIM_TASK vm=$VICTIM_VM pid=$VICTIM_PID"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/kill_task $VICTIM_VM $VICTIM_PID"
sleep 3
TASKS_AFTER="$(ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/list_tasks")"
echo "$TASKS_AFTER"
echo "$TASKS_AFTER" | grep -q "task=$VICTIM_TASK"
NEW_PID="$(echo "$TASKS_AFTER" | grep "task=$VICTIM_TASK" | sed -n 's/.*PID=\([0-9]*\).*/\1/p')"
[[ -n "$NEW_PID" && "$NEW_PID" != "$VICTIM_PID" ]]
wait_for_source_done "$RUN2" 120
sleep 2
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/terminate_run $RUN2"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/final_stage_output $OUT2 /tmp/${OUT2}.csv"
ssh_run "$LEADER_HOST" "diff <(sort /tmp/${OUT1}.csv) <(sort /tmp/${OUT2}.csv)"
DUP_COUNT="$(ssh_run "$LEADER_HOST" "sort /tmp/${OUT2}.csv | uniq -c | awk '\$1 > 1' | wc -l")"
[[ "$DUP_COUNT" -eq 0 ]]
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && grep -q 'TASK_FAILED' audit_logs/leader_${RUN2}_*.log && grep -q 'TASK_RESTART' audit_logs/leader_${RUN2}_*.log"
echo "PASS: Test 2 (restarted $VICTIM_TASK pid $VICTIM_PID -> $NEW_PID, identical & zero duplicates)"

echo "=== TEST 3: Filter + Fields 0-2 + Autoscaling ==="
OUT3="test3_out_${RUN_TAG}"
T3_OUT="$(ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && DEST=$OUT3 ./scripts/demo_test3.sh" 2>&1)"
echo "$T3_OUT"
RUN3="$(echo "$T3_OUT" | grep -oE 'run_id:"[^"]+"' | cut -d'"' -f2)"
wait_for_source_done "$RUN3" 180
sleep 2
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/terminate_run $RUN3"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && CONFIG_FILE=base_config.yaml ./bin/final_stage_output $OUT3 /tmp/${OUT3}.csv"
ssh_run "$LEADER_HOST" "cd ~/DistSystems/rainstorm-streaming && grep -q 'AUTOSCALE_UP' audit_logs/leader_${RUN3}_*.log && grep -q 'AUTOSCALE_DOWN' audit_logs/leader_${RUN3}_*.log"
EXPECTED_T3="$(grep -c 'SIGN_REGULATORY' MP4-data/dataset2.csv)"
GOT_T3="$(ssh_run "$LEADER_HOST" "wc -l < /tmp/${OUT3}.csv" | tr -d ' ')"
echo "Test 3 output lines=$GOT_T3 (expected >= $EXPECTED_T3)"
[[ "$GOT_T3" -ge "$EXPECTED_T3" ]]
echo "PASS: Test 3"

echo ""
echo "========================================="
echo "ALL DEMO TESTS (0, 1, 2, 3) PASSED!"
echo "========================================="
