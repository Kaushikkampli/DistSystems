# Demo Test 2 Verification

## Result

**Procedure recorded; actual kill/restart run evidence should be filled in
after the test is executed.**

Test 2 runs the same Filter + AggregateByKey pipeline as Test 1, but kills one
Stage 1 task during execution to verify automatic restart and exactly-once
delivery.

## Run the Test

Run this on `8801`:

```bash
./scripts/demo_test2.sh
sleep 8
CONFIG_FILE=base_config.yaml ./bin/list_tasks
```

From `list_tasks`, save:

- `<RUN_ID>`
- one Stage 1 task's `<VM>`
- its original `<PID>`
- its `task=<TASK_ID>`

## Kill and Verify Restart

```bash
CONFIG_FILE=base_config.yaml ./bin/kill_task <VM> <PID>
sleep 3
CONFIG_FILE=base_config.yaml ./bin/list_tasks
```

Verify that the restarted task has:

- the same `task=<TASK_ID>`;
- a new `<PID>`; and
- no duplicate output entries.

## Terminate and Compare

Wait approximately 25 seconds more for the Source to finish, then run:

```bash
CONFIG_FILE=base_config.yaml ./bin/terminate_run <RUN_ID>

CONFIG_FILE=base_config.yaml ./bin/final_stage_output \
  test2_out /tmp/test2_out.csv

diff <(sort /tmp/test1_out.csv) <(sort /tmp/test2_out.csv)
sort /tmp/test2_out.csv | uniq -c | awk '$1 > 1'

grep -E 'TASK_FAILED|TASK_RESTART' \
  audit_logs/leader_<RUN_ID>_*.log
```

Test 2 passes when:

- `diff` has no output;
- the duplicate check has no output;
- the audit log shows both `TASK_FAILED` and `TASK_RESTART`;
- the restarted task retains the original task ID.
