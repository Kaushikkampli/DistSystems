# Demo Test 3 Verification

## Result

**Dynamic autoscaling observed via `list_tasks` for run `a01528a7-0805-47fd-b8d5-9d73a8ccb2b2`; `final_stage_output`, line count, and Leader `AUTOSCALE_*` log output pending.**

Test 3 runs the Filter + Fields (`0-2`) pipeline from `./scripts/demo_test3.sh` on `MP4-data/dataset2.csv` (`9,000` rows, `3,473` matching `SIGN_REGULATORY`) with `exactly_once=false` and `autoscale_enabled=true` (starting at `3` tasks per stage).

## Observed Run Evidence (`2026-12-07`)

- Run ID: `a01528a7-0805-47fd-b8d5-9d73a8ccb2b2`
- `CONFIG_FILE=base_config.yaml ./bin/list_tasks` observed `7` active task(s) (Stage 1 scaled up from `3` to `4` tasks; Stage 2 at `3` tasks):
  - Stage 1 (`./bin/filter`):
    - `fa26-cs425-8806.cs.illinois.edu` PID `159139` `task=e9d0623f-b3dc-49bb-8a53-85d81eec6875`
    - `fa26-cs425-8807.cs.illinois.edu` PID `190808` `task=413e7603-8adf-4e5b-957f-8f3adc4f94ce`
    - `fa26-cs425-8808.cs.illinois.edu` PID `213208` `task=eb150572-271a-4991-ae1e-91611844bfbe`
    - `fa26-cs425-8809.cs.illinois.edu` PID `173031` `task=f757d5b4-d86a-462e-8559-821d0f9429ae`
  - Stage 2 (`./bin/fields`):
    - `fa26-cs425-8803.cs.illinois.edu` PID `226603` `task=728a8ecc-43ea-4bd1-874a-9418609eeba0`
    - `fa26-cs425-8810.cs.illinois.edu` PID `188985` `task=ea2d6922-95a7-4eef-8769-7d3357badce0`
    - `fa26-cs425-8803.cs.illinois.edu` PID `226621` `task=0fd8a486-2821-4e58-b9f5-97fc5712d2f7`

## Run the Test

Run on `8801`:

```bash
./scripts/demo_test3.sh
# or with TA-provided parameters:
# RATE=<INPUT_RATE> LW=<LW> HW=<HW> ./scripts/demo_test3.sh

CONFIG_FILE=base_config.yaml ./bin/list_tasks
```

## Terminate and Verify

Once Source finishes all `9,000` tuples, run on `8801`:

```bash
CONFIG_FILE=base_config.yaml ./bin/terminate_run <RUN_ID>
CONFIG_FILE=base_config.yaml ./bin/final_stage_output test3_out /tmp/test3_out.csv

wc -l /tmp/test3_out.csv
grep -c 'SIGN_REGULATORY' /tmp/test3_out.csv
grep -E 'AUTOSCALE_UP|AUTOSCALE_DOWN|TASK_START|TASK_END' audit_logs/leader_<RUN_ID>_*.log
```

Test 3 passes when:
- `wc -l /tmp/test3_out.csv` is at least `3473` (at-least-once delivery for all `SIGN_REGULATORY` matches in `MP4-data/dataset2.csv`);
- the Leader audit log shows `AUTOSCALE_UP` / `AUTOSCALE_DOWN` with `TASK_START` / `TASK_END` events; and
- `list_tasks` reflects the adjusted task counts during execution.
