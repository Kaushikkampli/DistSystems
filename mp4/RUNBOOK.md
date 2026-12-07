# MP4 + MP3 DKVS Remote Cluster Runbook

## Ports Used (No Conflicts)
- **MP3 DKVS**: `5000` (UDP gossip), `8080` (`StorageRPC` TCP), `8081` (TCP introducer)
- **MP4 RainStorm**: `9000` (`leader`), `9001` (`source`), `9002` (`worker`), `:0` (ephemeral per task)

---

## 0. One-Time Check on MP3 Config
In `../mp3/base_config.yaml`, confirm MP4's required replication settings (`N = 3`, `R = 2`, `W = 2`):
```yaml
replicas: 3
read_quorum: 2
write_quorum: 2
```

---

## 1. Deploy, Build, and Start MP3 DKVS (All 10 VMs)

From your local machine (`mp4/` or `mp3/`):

1. **Sync MP3 source (includes `dkvs_rpc.go`) to all VMs:**
   ```bash
   python3 ../mp3/deploy_mp3.py <username>
   ```

2. **Open tmux across all 10 VMs (without `--start`) and build Linux `./mp3`:**
   ```bash
   ../mp3/start_mp3_tmux.sh <username>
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
   ../mp3/start_mp3_tmux.sh <username> --start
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

From your local `mp4/` directory:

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
cd ~/DistSystems/mp4
CONFIG_FILE=base_config.yaml ./bin/rainstorm 2 2 ./bin/grep hello ./bin/replace "hello,hi" input.txt output.txt
```

---

## 4. Verify Execution & DKVS Task Logs

1. **Check task logs locally on the worker VMs** (switch to `workers` window with `Ctrl-b` then `0`, or inspect `task_logs/`):
   ```bash
   ls -la task_logs/
   cat task_logs/task_*.log
   ```

2. **Check replicated logs in MP3 DKVS:**
   Detach (`Ctrl-b` `d`) and attach to MP3:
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
