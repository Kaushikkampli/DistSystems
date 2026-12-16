# RainStorm Streaming

A distributed, multi-stage stream processing engine written in Go and gRPC, modeled after Apache Storm / Heron. It runs streaming jobs across worker VMs, isolates operators in separate OS processes, recovers from task crashes with exactly-once processing, autoscales stateless stages based on throughput watermarks, and persists task logs and final outputs to [`cassandra-key-value-store`](../cassandra-key-value-store) (DKVS).

## How it works

### Cluster components (`proto/`)
- **Leader (`cmd/leader`, `:9000`)**: Handles job submissions (`SubmitRun`), assigns tasks round-robin across worker VMs, tracks live tasks (`ListTasks`), handles clean shutdown (`TerminateRun`), checks worker health, restarts failed tasks, and triggers autoscaling.
- **Source (`cmd/source`, `:9001`)**: Reads lines from the input file at `INPUT_RATE` tuples/sec, attaches a `MsgID` (`<runID>-src-<lineNum>`), forwards tuples to Stage 1 with retries/acks, and updates routing when Stage 1 scales.
- **Worker (`cmd/worker`, `:9002`)**: Launches each streaming task as its own OS subprocess (`TaskService` on an ephemeral port `:0`), so killing an individual task (`kill -9`) doesn't bring down the worker daemon or the local DKVS node.

### Operators (`ops/`)
Each task spawns an operator binary and talks to it over stdin/stdout using newline-delimited JSON (`OperatorTuple` / `OperatorResult`). Built-in operators:
- `bin/identity` — Passes tuples through unchanged
- `bin/filter <pattern>` — Keeps tuples containing `<pattern>`
- `bin/grep <regex>` — Keeps tuples matching a Go regex
- `bin/replace <old,new>` — Replaces `<old>` with `<new>`
- `bin/fields <start>-<end>` — Projects an inclusive range of CSV columns
- `bin/aggregate <col_index>` — Stateful word/key count grouped by CSV column (upstream tasks hash-partition by that column so all tuples for a key land on the same task)

### Fault tolerance, DKVS logging, and autoscaling
- **Failure recovery**: The leader polls every worker's `GetTasks` RPC every `1s` (`800ms` timeout). If a task disappears or a worker misses 3 consecutive polls, the leader restarts the task (`TASK_RESTART`) with its original `TaskID` and pushes the new address to upstream tasks.
- **Task logs & exactly-once (`internal/store/`)**: Tasks write local logs under `task_logs/` and batch entries (`<= 1 MiB` per chunk, flushed every `1s`) to DKVS on `:8080` (`DKVSLogSyncer`). When `exactly_once` is enabled, a restarted task reads its prior chunks (`PROCESSED`, `SENT`, `ACKED`) back from DKVS so it can drop duplicate `MsgID`s and resend unacked tuples.
- **Final output**: Final-stage tasks write output chunks to DKVS, and the leader stores a `<output_file>_tasks` manifest so `final_stage_output` can reassemble the full output.
- **Autoscaling**: When enabled, the leader averages per-task input rates per stage every second and scales non-aggregate stages up (`AUTOSCALE_UP`) above `HW` or down (`AUTOSCALE_DOWN`) below `LW`.

## Files

- [`cmd/leader/`](./cmd/leader) — Scheduler, health monitor, task restarter, autoscaler, and audit logs (`audit_logs/`)
- [`cmd/source/`](./cmd/source) — Rate-limited file reader and Stage 1 sender
- [`cmd/worker/`](./cmd/worker) — Worker daemon and task process runner
- [`cmd/client/`](./cmd/client) — `rainstorm` CLI for submitting jobs
- [`cmd/list_tasks/`](./cmd/list_tasks), [`cmd/kill_task/`](./cmd/kill_task), [`cmd/dump_log/`](./cmd/dump_log), [`cmd/final_stage_output/`](./cmd/final_stage_output), [`cmd/terminate_run/`](./cmd/terminate_run) — Cluster inspection and control tools
- [`ops/`](./ops) — Operator binaries (`identity`, `filter`, `grep`, `replace`, `fields`, `aggregate`)
- [`internal/store/`](./internal/store) — DKVS RPC client (`dkvs.go`), chunked log syncer (`dkvs_logger.go`), and local loggers
- [`proto/`](./proto) — Protobuf definitions and generated gRPC code
- [`scripts/`](./scripts) — Local smoke test (`run_local.sh`), deploy/tmux helpers, demo tests (`demo_test0.sh`–`demo_test3.sh`), and end-to-end verification (`verify_demo_all.sh`)
- [`RUNBOOK.md`](./RUNBOOK.md) — Step-by-step instructions for running on a 10-VM cluster with DKVS
- [`ANALYSIS.md`](./ANALYSIS.md) — Notes comparing RainStorm's per-tuple model to Spark Streaming

## Build and run

Requires Go 1.25+ (`protoc` is only needed if you modify `.proto` files and run `make generate`).

```bash
cd rainstorm-streaming
make build
```
All binaries are built into `bin/`.

### Local test
Spins up a local `worker`, `source`, and `leader` using `local_config.yaml` and runs a 2-stage `grep` -> `replace` job on `input.txt`:
```bash
make run-local
```
Or pass custom arguments:
```bash
./scripts/run_local.sh 2 2 ./bin/grep hello ./bin/replace "hello,hi" input.txt output.txt
```

### Cluster job submission
```bash
CONFIG_FILE=base_config.yaml ./bin/rainstorm \
  <Nstages> <Mtasks_per_stage> \
  <op1_exe> <op1_args> ... <opN_exe> <opN_args> \
  <input_src_file> <DKVS_dest_file> \
  [<exactly_once> <autoscale_enabled> [<INPUT_RATE> [<LW> <HW>]]]
```

Example (2 stages, 3 tasks/stage, filter + aggregate at 100 tuples/sec, exactly-once on, autoscaling off):
```bash
CONFIG_FILE=base_config.yaml ./bin/rainstorm \
  2 3 ./bin/filter SIGN_REGULATORY ./bin/aggregate 8 \
  MP4-data/dataset1.csv out.csv 1 0 100
```

### Operational commands
```bash
CONFIG_FILE=base_config.yaml ./bin/list_tasks
CONFIG_FILE=base_config.yaml ./bin/kill_task <VM-host> <PID>
CONFIG_FILE=base_config.yaml ./bin/dump_log <VM-host> <PID> /tmp/dumped.log
CONFIG_FILE=base_config.yaml ./bin/terminate_run <run_id>
CONFIG_FILE=base_config.yaml ./bin/final_stage_output <DKVS_dest_file> /tmp/final.csv
```

For full 10-VM cluster setup alongside [`cassandra-key-value-store`](../cassandra-key-value-store), see [`RUNBOOK.md`](./RUNBOOK.md).
