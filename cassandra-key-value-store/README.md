# Cassandra Key-Value Store (DKVS)

A distributed key-value store in Go modeled after Apache Cassandra. It uses [`gossip-failure-detection`](../gossip-failure-detection) for cluster membership and failure detection, hashes nodes and keys onto a SHA-256 ring, and supports both quorum-based strong consistency and eventual consistency with optional read repair.

## How it works

- **Membership & ring**: Uses the same UDP gossip (`:5000`) and TCP introducer (`:8081` in `base_config.yaml`, default `:8000`) layer to track live nodes. Whenever membership changes, `rebuildDHTRing()` hashes each member's `IP:Port` with SHA-256 to build a sorted consistent-hash ring.
- **Replication**: Keys are hashed with SHA-256 and placed on the first `N` clockwise nodes on the ring (`replicas: 5` by default in `base_config.yaml`, or `3` when used with RainStorm). Every node computes replica placement locally in $O(1)$ without a central metadata server.
- **Storage & persistence**: Nodes run a TCP `net/rpc` `Storage` server (`:8080`) with `Put`, `Get`, and `MultiPut`. Entries are versioned by `(Timestamp, ProcessId)` so concurrent writes resolve deterministically, and writes are appended to `data/store.log` so a restarted node reloads its keys.
- **Consistency modes**:
  - `strong` — Writes read the latest version from a majority quorum ($N/2 + 1$), bump the version, and wait for a majority of replicas to ack. Reads query a majority and return the newest version.
  - `eventual-noRR` — Writes wait for `write_quorum` (`W`) acks and reads wait for `read_quorum` (`R`) responses, returning the newest version seen.
  - `eventual-RR` — Same as `eventual-noRR`, plus background read repair (`[READ_REPAIR]`) to update any stale replicas that responded.

## Files

- [`main.go`](./main.go) — Loads `base_config.yaml`, replays `data/store.log`, and starts the gossip, introducer, RPC, and CLI servers
- [`base_config.yaml`](./base_config.yaml) — Ports, `replicas`, `read_quorum`, `write_quorum`, and cluster hostnames
- [`hash.go`](./hash.go) & [`dht_helper.go`](./dht_helper.go) — SHA-256 hashing, ring building, and replica lookup
- [`rpcserver.go`](./rpcserver.go) — TCP `Storage` RPC server and client helpers
- [`keystore.go`](./keystore.go) & [`keystore_helper.go`](./keystore_helper.go) — Strong/eventual `put` and `get`, read repair, `multiput`, and `data/store.log` persistence
- [`cliserver.go`](./cliserver.go) — Interactive CLI
- [`deploy_mp3.py`](./deploy_mp3.py) & [`start_mp3_tmux.sh`](./start_mp3_tmux.sh) — Scripts for syncing code and starting a 10-VM tmux cluster
- [`scripts/demo/`](./scripts/demo) — Demo automation scripts (`test1_put_get.sh`, `test2_strong_failures.sh`, `test3_eventual_rr.sh`)
- [`DEMO_RUNBOOK.md`](./DEMO_RUNBOOK.md) & [`CODE_FLOW.md`](./CODE_FLOW.md) — Demo walkthrough and code flow notes

## Build and run

Requires Go 1.25+.

```bash
cd cassandra-key-value-store
go build -o mp3 .
```

Default settings in [`base_config.yaml`](./base_config.yaml):
```yaml
introducer: fa26-cs425-8801.cs.illinois.edu
port: "5000"
introducer_port: "8081"
rpc_port: "8080"
replicas: 5
read_quorum: 2
write_quorum: 2
```
If you're running this as the backing store for [`rainstorm-streaming`](../rainstorm-streaming), set `replicas: 3`, `read_quorum: 2`, `write_quorum: 2`.

Start the introducer:
```bash
./mp3
```

Start other nodes and type `join` in their CLI:
```bash
./mp3 -introducer-ip <introducer-host>
```

Flags: `-introducer-ip`, `-gossip-udp-port`, `-cli-tcp-port`, `-rpc-store-port`.

For 10-VM cluster runs:
```bash
python3 deploy_mp3.py <username>
./start_mp3_tmux.sh <username> --start
```

## CLI commands

- `consistency_mode <strong | eventual-noRR | eventual-RR>` — Switch consistency mode cluster-wide (clears stored keys when switching between strong and eventual families)
- `put <key> <localfilename>` — Store the contents of `<localfilename>` under `<key>`
- `get <key> <localfilename>` — Fetch `<key>` under the current consistency mode and save it to `<localfilename>`
- `getfromreplica <VMaddress> <key> <localfilename>` — Read `<key>` directly from one replica (e.g. `host:8080`)
- `multiput (key, VM1, ..., VMk)` — Fire concurrent `Storage.MultiPut` requests across multiple nodes
- `ls <key>` — Print `<key>`'s SHA-256 hash and the replicas storing it
- `liststore` — Show this node's ring ID and local keys
- `list_mem_dht` / `list_mem_ids` — Print ring nodes and their SHA-256 IDs
- `join`, `leave`, `list_mem`, `list_mem_debug`, `switch`, `set_drop_rate` — Same membership commands as `gossip-failure-detection`
