# MP4: RainStorm Stream Processing — Requirements & Gap Checklist

Source specification: `MP4.CS425.FA26.pdf`

## 1. Deadlines, Submission & Grading

- **Due Date (Hard Deadline)**: Sunday, Dec 6, 2026 at 11:59 PM (Code + Report on Gradescope + Code submission Google form)
- **Demo Signup**: Friday before submission Sunday
- **Demos**: Monday, Dec 7, 2026 (on CS VM Cluster using all allocated VMs)
- **Evaluation Breakdown**:
  - Demo: **60%**
  - Report (including design and plots): **30%**
  - Code readability and comments: **10%**
- **Submission Checklist**:
  - Working code in `mp4` subfolder of course GitHub repo
  - `README` explaining how to compile, run unit/demo tests, and run MP4 code
  - Full LLM prompt/response transcripts in `llm_use/`
  - Gradescope report (<= 3 pages, 12 pt font, tag pages, tag partner)
  - MP4 code submission Google form

---

## 2. Core System Requirements

### Reuse of Earlier MPs
- **MP1**: Distributed debug logging and log querying (`grep` / querier).
- **MP2**: Failure detector — RainStorm task failures must be detected within **3–4 seconds**.
- **MP3**: DKVS for storing final output stream and per-task logs:
  - Replication factor **N = 3**
  - Maximum value size **<= 1 MiB** (modify MP3 DKVS if higher)
  - Any consistency mode allowed (DKVS tasks never fail); if Eventual consistency, set **R = 2, W = 2**

### Topology & Execution Model
- Supports up to **3 processing stages**.
- Continuous streaming across stages (no MapReduce barriers; tasks forward processed tuples immediately).
- Each RainStorm task runs as a **separate OS process** so it can be killed (`kill -9`) without impacting the VM or DKVS tasks.
- **Leader** coordinates all scheduling, partitioning, failure recovery, and autoscaling; distributes worker tasks approximately evenly across VMs (total tasks not limited by number of VMs).
- **Failure model**:
  - Leader, Source, and DKVS tasks are assumed never to fail.
  - Must tolerate up to **2 concurrent worker task failures**.
  - On task failure (detected within 3–4s), Leader restarts the task and adds it back to the appropriate stage.

### Streams, Partitioning & Operators
- **Source task**: Reads a local input file on the Source VM and emits `<linenumber, line>` tuples to Stage 1 at `INPUT_RATE` tuples/sec (must verify sustaining up to **250 tuples/sec**).
- **Partitioning**: Streams between stages are partitioned by key (e.g., hash partitioning on `key` modulo `#tasks` in the next stage). Every key must map to exactly one task in the next stage, with approximately uniform distribution.
- **Operator types**:
  1. **Transform**: Apply a user-defined function per tuple and forward (e.g., `replace`).
  2. **Filter**: Drop tuples not matching a condition and forward remaining tuples (e.g., `grep`).
  3. **AggregateByKey**: Maintain a running aggregate state across invocations grouped by key (e.g., count by key) and emit updated aggregates downstream.
- **Final stage output**:
  - Continuously printed to console.
  - Continuously stored in DKVS using `DKVS_dest_file` as key prefix, chunked to **<= 1 MiB** per entry.
  - Reconstituted into a single output file via `final_stage_output <DKVS_dest_file>`.

---

## 3. CLI Invocation

```text
RainStorm <Nstages> <Mtasks_per_stage> \
  <op1_exe> <op1_args> ... <opNstages_exe> <opNstages_args> \
  <input_src_file> <DKVS_dest_file> \
  <exactly_once:true|false> <autoscale_enabled:true|false> \
  [<INPUT_RATE> <LW> <HW>]
```

- `<INPUT_RATE>`, `<LW>`, and `<HW>` are specified when `autoscale_enabled` is `true`.
- `op_exe` programs can take `<key, value>` tuples on `stdin` and emit zero or more `<key, value>` tuples on `stdout` (a boolean flag in `op_args` may indicate whether an operator is stateful).

---

## 4. Mandatory Feature #1: Exactly-Once Semantics (`exactly_once=true`)

- Each input tuple must be processed **exactly once** by each stage, even across worker task failures (up to 2 concurrent failures).
- **Mechanism**:
  - Sender attaches a unique ID to each outgoing tuple, tracks tuples awaiting acknowledgment, and resends on timeout until acked. (Source tracks downstream acks.)
  - Receiver tracks processed tuple IDs; discards duplicate tuples while still sending an ack.
  - Each task persists processed/acked and sent/acked tracking as log entries in **DKVS** (batching with a configurable batch size + flush timeout to sustain >= 250 tuples/sec while keeping each DKVS entry <= 1 MiB).
  - Leader assigns each task a persistent identity and ensures a restarted task inherits the failed task's identity (even on a different VM) so it can read/replay its DKVS log.
- *Assumptions*: Only Filter/Transform tasks will be killed in tests (not stateful AggregateByKey tasks).

---

## 5. Mandatory Feature #2: Autoscaling (`autoscale_enabled=true`)

- `exactly_once` is disabled when `autoscale_enabled=true`, and no task/VM failures will be triggered during autoscaling runs.
- **At-least-once delivery** is still required during scaling (no tuples dropped).
- Stateful (`AggregateByKey`) stages do not need to be monitored or autoscaled.
- **Rate control & scaling rules**:
  - Source must sustain `INPUT_RATE` tuples/sec into Stage 1.
  - A central **ResourceManager (RM)** (e.g., on the Leader VM) monitors actual per-task input rates at each stage.
  - If average input rate per task in a stage drops below `LW` tuples/sec, decrease `#tasks` in that stage by **1**.
  - If average input rate per task in a stage exceeds `HW` tuples/sec, increase `#tasks` in that stage by **1**.
  - Scaling reaction must occur within **3 seconds** of crossing `LW` or `HW`.

---

## 6. Audit Trails & Required Demo Commands

### Audit Trails
- One local audit trail file per worker task and one for Leader (+ RM), created fresh per run/task (never overwritten or discarded between tests), queryable via MP1 or `grep`, with **ISO timestamps** (VM local clock) on every entry.
- **Worker task audit trail minimum events**:
  1. Task starts/restarts
  2. Tuples output by the task
  3. Rejected duplicate tuples (when `exactly_once=true`)
- **Leader/RM audit trail minimum events**:
  1. Start and end of each RainStorm run (including exact invocation parameters)
  2. Start and end of each task
  3. Detection of a failed task
  4. Restart of a failed task
  5. For every task start/restart: VM, PID, `op_exe`, and local audit trail filename
  6. Autoscale events: upscale/downscale, stage, measured tuples/sec, breached watermark, and resulting task start/stop
  7. Every second: tuples/sec processing rate of each task
  8. Rejected duplicate tuples (with VM-id + task-id)

### Required Demo Commands & Setup
All commands must print a confirmation message on console when completed:
1. All MP3 commands must work.
2. Passwordless SSH access across all VMs.
3. `list_tasks`: Query leader and print each streaming task's VM, PID, `op_exe`, and local audit trail filename.
4. `kill_task <VM-id> <PID>`: Abruptly kill the task process (`kill -9`).
5. `dump_log <VM-id> <PID> <filename>`: Reconstruct the task's log from DKVS entries and write to `<filename>`.
6. `final_stage_output <DKVS_dest_file>`: Concatenate final-stage DKVS entries into the output file.
7. `terminate_run`: Stop/shut down MP4 streaming processes across all VMs after a run completes.

---

## 7. Spark Streaming Comparison & Report

- Deploy **Spark Streaming** (with shared storage, e.g., HDFS) on all VMs.
- Compare throughput (**output tuples/sec**) fairly against RainStorm (same cluster, dataset, topology).
- **4 Experiments**: **2 datasets** (long enough for tens of seconds runtime, e.g., 100s of MBs) x **2 multi-stage streaming applications** each (>= 2 stages).
- Take **>= 3 measurements** per data point; plot average/median and standard deviation.
- **Report (<= 3 pages, 12 pt)**:
  1. **Design**: Architecture and framework of RainStorm.
  2. **MP3/DKVS Use**: 5–6 sentences on storing and replaying task logs via DKVS.
  3. **LLM Use**: <300 words on usage/experience (+ transcripts in `llm_use/`).
  4. **Measurements**: Dataset descriptions (and generator scripts in git if synthetic, or source links), descriptions of all 4 applications, and labeled plots + trend analysis.

---

## 8. Current Implementation Status vs. Requirements

### Already Implemented in Repo
- gRPC services for Leader (`cmd/leader`), Worker (`cmd/worker`), Source (`cmd/source`), Client (`cmd/client`), and Task (`cmd/worker/task.go`).
- Each task runs as a separate OS process (`worker task ...`) spawning the operator executable (`cmd/grep`, `cmd/replace`) over stdin/stdout JSON tuples.
- SHA-256 key-based hash partitioning (`internal/helper/id.go`, `cmd/source/reader.go`, `cmd/worker/task.go`).
- Local build and single-command test runner (`Makefile`, `scripts/run_local.sh`).

### Still Needed
1. **MP1, MP2, MP3 integration**:
   - MP1 logging/querier integration.
   - MP2 failure detector integration (3–4s detection) + Leader task restart preserving task identity.
   - MP3 DKVS integration (N=3, <= 1 MiB chunks) for per-task logs and final-stage output.
2. **CLI & Proto updates**:
   - Parse `<exactly_once> <autoscale_enabled> [<INPUT_RATE> <LW> <HW>]` in `cmd/client` and pass via `proto/leader.proto` / `proto/source.proto` / `proto/worker.proto`.
3. **Exactly-Once pipeline**:
   - Tuple acks, resend on timeout, duplicate filtering by tuple ID, configurable DKVS batch logging + timeout, and log replay on restart.
4. **Autoscaling**:
   - Rate pacing (`INPUT_RATE`) in Source, per-second rate reporting to Leader/RM, dynamic add/remove of stage tasks within 3s of crossing `LW`/`HW`, and dynamic routing updates with at-least-once delivery.
5. **Stateful Operator**:
   - Implement `AggregateByKey` operator (e.g., count by key).
6. **Audit Trails & Demo Commands**:
   - Structured ISO-timestamped audit trail files for tasks and leader/RM.
   - Console output of final-stage tuples + `list_tasks`, `kill_task`, `dump_log`, `final_stage_output`, `terminate_run`.
7. **Experiments, Report & Submission**:
   - Identity throughput test at 250 tuples/sec, Spark Streaming + HDFS deployment, 4 experiments (>= 3 runs each), 3-page report, `README`, and `llm_use/` transcripts.
