# Demo Test 1 Verification

## Result

**PASS**

Test 1 used the Filter + AggregateByKey pipeline from
`./scripts/demo_test1.sh`.

- Run ID: `a5cd1ed6-87a8-4e63-8fe4-6636d3720a03`
- Source: `MP4-data/dataset1.csv`
- Output: `test1_out`
- Reconstituted file: `/tmp/test1_out.csv`
- Output lines: `48`
- Duplicate check: no duplicate lines
- Task-rate logs used ISO-8601 timestamps

## Final Per-Key Counts

| Key | Count |
|---|---:|
| `D11-1` | 9 |
| `R3-17` | 8 |
| `R7-9` | 2 |
| `R4-4` | 2 |
| `R7-201P` | 1 |
| `R9-5` | 1 |
| `R7-9A` | 25 |

## Run the Test

Run this on `8801`:

```bash
./scripts/demo_test1.sh
sleep 8
CONFIG_FILE=base_config.yaml ./bin/list_tasks
```

Save the returned `run_id`, then wait approximately 25 seconds for the Source
to finish.

## Terminate and Verify

Run these commands on `8801`:

```bash
CONFIG_FILE=base_config.yaml ./bin/terminate_run \
  a5cd1ed6-87a8-4e63-8fe4-6636d3720a03

CONFIG_FILE=base_config.yaml ./bin/final_stage_output \
  test1_out /tmp/test1_out.csv

wc -l /tmp/test1_out.csv
sort /tmp/test1_out.csv | uniq -c | awk '$1 > 1'
cat /tmp/test1_out.csv

grep 'TASK_RATE' \
  audit_logs/leader_a5cd1ed6-87a8-4e63-8fe4-6636d3720a03_*.log
```

An empty duplicate check confirms that no duplicate output lines were emitted.
The expected per-key counts are listed above.
