# MP4 + MP3 DKVS Remote Cluster Runbook

## Ports Used (No Conflicts)
- **MP3 DKVS**: `5000` (UDP gossip), `8080` (`StorageRPC` TCP), `8081` (TCP introducer)
- **MP4 RainStorm**: `9000` (`leader`), `9001` (`source`), `9002` (`worker`), `:0` (ephemeral per task)

---

## 0. One-Time Check on MP3 Config
In `../cassandra-key-value-store/base_config.yaml`, confirm MP4's required replication settings (`N = 3`, `R = 2`, `W = 2`):
```yaml
replicas: 3
read_quorum: 2
write_quorum: 2
```

---

## 1. Deploy, Build, and Start MP3 DKVS (All 10 VMs)

From your local machine (`rainstorm-streaming/` or `cassandra-key-value-store/`):

1. **Sync MP3 source (includes `dkvs_rpc.go`) to all VMs:**
   ```bash
   python3 ../cassandra-key-value-store/deploy_mp3.py <username>
   ```

2. **Open tmux across all 10 VMs (without `--start`) and build Linux `./mp3`:**
   ```bash
   ../cassandra-key-value-store/start_mp3_tmux.sh <username>
   ```
   Inside tmux:
   - Press `Ctrl-b`, then type `:setw synchronize-panes on` + `Enter`
   - Run:
     ```bash
     go build -o mp3 .
     ```
   - Wait for all 10 panes to finish building, then press `Ctrl-b`, `:setw synchronize-panes off` + `Enter`
   - Close the session (`Ctrl-b`, `:kill-session` + `Enter`) so `--start` can launch cleanly.

3. **Start the MP3 DKVS cluster:**
   ```bash
   ../cassandra-key-value-store/start_mp3_tmux.sh <username> --start
   ```
   - `8801` starts as introducer; `8802`–`8810` automatically send `join` after 3 seconds.
   - In pane 0 (`8801`), verify all 10 nodes joined:
     ```text
     list_mem
     list_mem_dht
     ```
   - Detach from tmux without stopping MP3: press `Ctrl-b` then `d`.

---

## 2. Deploy, Build, and Start MP4 RainStorm (All 10 VMs)

From your local `rainstorm-streaming/` directory:

1. **Sync MP4 source to all VMs:**
   ```bash
   python3 scripts/deploy_mp4.py <username>
   ```

2. **Open tmux across all 10 VMs (without `--start`) and build Linux binaries:**
   ```bash
   ./scripts/start_mp4_tmux.sh <username>
   ```
   Inside tmux:
   - Press `Ctrl-b`, then `:setw synchronize-panes on` + `Enter` (or build on `8801` if `~` is shared NFS)
   - Run:
     ```bash
     make build
     ```
   - Turn off sync (`Ctrl-b`, `:setw synchronize-panes off` + `Enter`) and close the session (`Ctrl-b`, `:kill-session` + `Enter`).

3. **Start the MP4 cluster:**
   ```bash
   ./scripts/start_mp4_tmux.sh <username> --start
   ```
   - `8801` runs `./bin/leader` (`:9000`)
   - `8802` runs `./bin/source` (`:9001`)
   - `8803`–`8810` run `./bin/worker` (`:9002`)
   - Detach from tmux without stopping MP4: press `Ctrl-b` then `d`.

---

## 3. Run a RainStorm Job

From a separate SSH shell on `8801` (or any VM):
```bash
cd ~/DistSystems/rainstorm-streaming
# CLI syntax:
# CONFIG_FILE=base_config.yaml ./bin/rainstorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <opN_exe> <opN_args> <hydfs_src_file> <hydfs_dest_filename> <exactly_once> <autoscale_enabled> [<INPUT_RATE> [<LW> <HW>]]

# Longer 100k-line test (gives time to run list_tasks / kill_task / dump_log mid-run):
CONFIG_FILE=base_config.yaml ./bin/rainstorm 2 4 ./bin/grep the ./bin/replace "the,THE" wiki_100k.txt wiki_out.txt 1 0

# Demo Test 0-3 wrapper scripts (run on 8801 against MP4-data/):
./scripts/demo_test0.sh   # Identity @ 200 tuples/sec (dataset1.csv)
./scripts/demo_test3.sh   # Filter + Fields (cols 0-2) with autoscale enabled (dataset2.csv)
```

Test 1 and Test 2 have separate verification logs:

- [Demo Test 1 Verification](DEMO_TEST1_VERIFICATION.md)
- [Demo Test 2 Verification](DEMO_TEST2_VERIFICATION.md)

---

## 4. Verify Execution, Failure Recovery & Demo Commands

1. **List active streaming tasks (from `8801` SSH shell):**
   ```bash
   CONFIG_FILE=base_config.yaml ./bin/list_tasks
   ```
   Note a worker task's `VM` (e.g. `fa26-cs425-8803.cs.illinois.edu`), `PID`, and `task=` ID.

2. **Test `kill_task` + automatic failure recovery & `TaskID` retention:**
   ```bash
   CONFIG_FILE=base_config.yaml ./bin/kill_task <VM-id> <PID>
   sleep 2
   CONFIG_FILE=base_config.yaml ./bin/list_tasks
   ```
   Verify the killed task was restarted with the **same `task=` ID** and a **new `PID`** (and check Leader pane `0` for `Detected failed task ...` / `Restarted task ...`).

3. **Test `dump_log` (reconstruct task log from DKVS):**
   Works for either the old killed PID or the new PID:
   ```bash
   CONFIG_FILE=base_config.yaml ./bin/dump_log <VM-id> <PID> /tmp/dumped.log
   cat /tmp/dumped.log
   ```

4. **Test `final_stage_output` (reconstitute final output from DKVS):**
   ```bash
   CONFIG_FILE=base_config.yaml ./bin/final_stage_output output.txt /tmp/final_from_dkvs.txt
   cat /tmp/final_from_dkvs.txt
   ```

5. **Test `terminate_run` (clean shutdown + final DKVS flush):**
   ```bash
   CONFIG_FILE=base_config.yaml ./bin/terminate_run
   CONFIG_FILE=base_config.yaml ./bin/list_tasks
   ```
   Verify `terminate_run` prints the stopped task count and `list_tasks` reports `No active streaming tasks.`.

6. **Check local logs & MP3 DKVS store directly:**
   - Local task logs on worker VMs (`task_logs/`):
     ```bash
     ls -la task_logs/
     cat task_logs/task_*.log
     ```
   - MP3 DKVS keys (`tmux attach -t mp3-cluster-2`):
     ```bash
     tmux attach -t mp3-cluster-2
     ```
     At the `>` prompt on any node:
     ```text
     liststore
     get task_log_<taskID>_<stageID>_chunk_0 /tmp/check_log.jsonl
     ```
     Then verify `/tmp/check_log.jsonl` on that VM (`cat /tmp/check_log.jsonl`) contains `RECEIVED`, `PROCESSED`, `SENT`, and `ACKED` entries.

---

## 5. Cleanup / Restart

- Detach from a session: `Ctrl-b` `d`
- Stop RainStorm cluster session: `tmux kill-session -t mp4-cluster` (if stray processes remain on VMs, run `pkill -f './bin/(worker|source|leader)'`)
- Stop MP3 cluster session: `tmux kill-session -t mp3-cluster-2`
- Clear persisted MP3 DKVS logs/state across all 10 VMs:
  ```bash
  ./scripts/clear_mp3_runs.sh <username>
  ```

---

## 6. Automated End-to-End Demo Verification (Tests 0–3)

From your local `rainstorm-streaming/` directory (runs deploy, state cleanup, remote `make build`, MP3 + MP4 startup, Demo Tests 0–3 including `kill_task` recovery in Test 2, output/count/audit assertions, and cleanup):
```bash
./scripts/verify_demo_all.sh <username>
```
