# Changes

## November 9, 2026

### `2fe8f46` — `fix`

Runtime and demo preparation changes:

- Updated [`base_config.yaml`](./base_config.yaml) for the demo service ports,
  replication factor, and quorum defaults.
- Added startup storage initialization in [`main.go`](./main.go).
- Added durable store initialization and write logging in
  [`keystore_helper.go`](./keystore_helper.go).
- Improved the Test 1 demo script.
- Updated [`start_mp3_tmux.sh`](./start_mp3_tmux.sh) for demo startup.

### `8b00fc7` — `scripts`

Demo automation and configuration changes:

- Updated [`base_config.yaml`](./base_config.yaml) with the final demo
  replication and quorum settings.
- Updated [`rpcserver.go`](./rpcserver.go) for `MultiPut` behavior.
- Added and expanded:
  - [`test1_put_get.sh`](./scripts/demo/test1_put_get.sh)
  - [`test2_strong_failures.sh`](./scripts/demo/test2_strong_failures.sh)
  - [`test3_eventual_rr.sh`](./scripts/demo/test3_eventual_rr.sh)
- Updated [`start_mp3_tmux.sh`](./start_mp3_tmux.sh) for ten-node startup.

### `c64977e` — Agent host session turn 124

- Added an empty-DHT guard in [`keystore.go`](./keystore.go).
- The read path now returns an explicit error when membership has not yet
  initialized instead of risking a divide-by-zero panic.
- Adjusted Test 2 restart handling.

### `04808b5` — `runbook`

Demo reliability and documentation changes:

- Added [`DEMO_RUNBOOK.md`](./DEMO_RUNBOOK.md), documenting the manual Test 1,
  Test 2, and Test 3 procedures.
- Made Test 2 discover the five replicas dynamically from `ls <key>` instead
  of relying on fixed replica hostnames.
- Added dynamic tmux-pane mapping for discovered hosts.
- Improved Test 2 restart handling and replica/file verification.
- Updated Test 3 to restart the failed node from the correct pane, send
  `join`, and wait for membership before continuing.
- Added another explicit empty-DHT error guard in [`keystore.go`](./keystore.go).

## Functional summary

### Runtime code

- Storage is initialized when a node starts.
- Store writes are logged after durable persistence.
- Restarted nodes can recover local data from disk.
- `MultiPut` sends concurrent requests using distinct dataset indexes.
- Empty membership state returns an explicit error instead of panicking.

### Configuration

- Gossip port: `5000`
- Introducer port: `8000`
- Storage RPC port: `8080`
- Replication factor: `5`
- Eventual consistency defaults: `R=2`, `W=2`

### Demo scripts

- Test 1 automates strong-mode puts, a cross-VM get, a diff, and ring
  inspection commands.
- Test 2 dynamically discovers replicas, exercises two rounds of failures,
  restarts nodes, and verifies strong reads.
- Test 3 exercises eventual-RR, a failed replica, concurrent puts, restart,
  read repair, and repair-log inspection.

### Documentation

- Added the manual demo runbook with CLI-versus-shell command guidance,
  failure/restart procedures, replica verification, and winning-value checks.
