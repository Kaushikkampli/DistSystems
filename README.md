# Distributed Systems

Three distributed systems projects written in Go. Each one builds on top of the previous layer—starting with gossip-based membership, then adding a replicated key-value store on top of that ring, and finally running a streaming engine that uses the key-value store for logs and output.

## What's in this repo

- [`gossip-failure-detection/`](./gossip-failure-detection) — Peer-to-peer group membership and failure detection over UDP gossip (with optional SWIM-style suspicion).
- [`cassandra-key-value-store/`](./cassandra-key-value-store) — A Cassandra-style distributed key-value store built on top of the gossip membership list using consistent hashing and tunable consistency.
- [`rainstorm-streaming/`](./rainstorm-streaming) — A multi-stage distributed stream processing engine (similar to Storm/Heron) that streams tuples over gRPC, restarts failed tasks, autoscales workers, and stores task logs and output in the key-value store.

## How they build on each other

### 1. Local logging & membership (`gossip-failure-detection`)
Every node in these projects writes local machine logs into `mp1-ref/` (alongside a small distributed grep server/client for querying logs across VMs).

[`gossip-failure-detection`](./gossip-failure-detection) handles keeping track of which machines are alive in the cluster:
- New nodes contact a TCP introducer to get the initial membership table and join.
- Nodes increment a local heartbeat and gossip their membership list over UDP (`:5000`) to 2 random peers every 500ms.
- If a node stops heartbeating, peers mark it suspected/failed and eventually clean it up. You can switch between plain `Gossip` and `Gossip+S` (suspicion with incarnation numbers so live nodes can refute false positives).

### 2. Adding storage on top of membership (`cassandra-key-value-store`)
[`cassandra-key-value-store`](./cassandra-key-value-store) takes the exact same gossip membership and failure detection code and turns each node into a storage server:
- Whenever membership changes, every node hashes all live members' `IP:Port` with SHA-256 to build the same sorted consistent-hash ring (`rebuildDHTRing()`).
- Keys are also hashed with SHA-256 and replicated onto the first `N` clockwise nodes on the ring (`5` by default, or `3` when running with RainStorm).
- Any node can act as a coordinator for `put` and `get` over TCP `net/rpc` (`:8080`), supporting `strong` (majority quorum), `eventual-noRR`, and `eventual-RR` (background read repair). Local writes are appended to `data/store.log` so nodes can reload state after a restart.

### 3. Running streaming jobs on top of DKVS (`rainstorm-streaming`)
[`rainstorm-streaming`](./rainstorm-streaming) puts a distributed streaming pipeline on top of the cluster:
- A `leader` (`:9000`) coordinates a `source` (`:9001`) and `worker` processes (`:9002`) using gRPC. Each streaming task runs as its own OS process piping JSON tuples into operator binaries (`identity`, `filter`, `grep`, `replace`, `fields`, `aggregate`).
- **Failure detection & recovery**: The leader polls workers every second (`GetTasks`). If a task crashes or a worker stops responding for 3 checks, the leader restarts that task with the same `TaskID` and updates upstream routing.
- **Storing logs & output in DKVS**: While tasks run, they batch their event logs (`RECEIVED`, `PROCESSED`, `SENT`, `ACKED`) into `<= 1 MiB` chunks and flush them to the key-value store on `:8080`. Final-stage outputs are written to DKVS the same way. If a task crashes and restarts with `exactly_once` enabled, it replays its log from DKVS to skip duplicates and resend anything that wasn't acked.

## Getting started

Each folder is its own Go module. Check the individual READMEs for build instructions, flags, and commands:

- [gossip-failure-detection](./gossip-failure-detection/README.md)
- [cassandra-key-value-store](./cassandra-key-value-store/README.md)
- [rainstorm-streaming](./rainstorm-streaming/README.md)
