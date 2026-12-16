# Gossip Failure Detection

A decentralized group membership and failure detection service in Go. Nodes join via a TCP introducer, exchange membership tables over UDP gossip, and detect crashed nodes using either direct timeouts (`Gossip`) or SWIM-style suspicion with incarnation refutation (`Gossip+S`).

## How it works

- Each node is identified by `<IP, Port, Version>`, where `Version` is its join timestamp.
- **Joining**: A new node sends a `JOIN` request over TCP (`:8000` by default) to the introducer, which merges it into the table and sends back the current membership list.
- **Gossiping**: Every `500ms`, each joined node picks 2 random peers (`GossipFanout = 2`) and sends its membership list over UDP (`:5000` by default). Heartbeats tick every `400ms`.
- **Failure detection**: A background loop checks every `500ms`. If a member's heartbeat hasn't progressed for `T_suspect` (`4s`):
  - In **Gossip** mode, it is immediately marked `failed` and removed after `T_cleanup` (`6s`).
  - In **Gossip+S** mode, it is marked `suspect` first. If the node is actually still alive and receives gossip saying it's suspected, it bumps its `Incarnation` number (`[REFUTATION]`) to clear the suspicion. If it stays silent past `T_fail` (`4s`), it transitions to `failed` and gets cleaned up.
- **Packet loss testing**: You can inject artificial receiver-side UDP packet drops (`set_drop_rate`) to test how the protocol behaves on a lossy network.

## Files

- [`main.go`](./main.go) — Flag parsing, logging setup (writes to `mp1-ref/`), and startup
- [`types.go`](./types.go) — `Node`, `Member`, status constants, and message types
- [`state.go`](./state.go) — Local node state, suspicion toggle, drop rate, and suspect history
- [`map_helper.go`](./map_helper.go) — Thread-safe membership map updates (incarnation > heartbeat > status precedence)
- [`tcpserver.go`](./tcpserver.go) — TCP introducer server
- [`udpserver.go`](./udpserver.go) — UDP gossip server/sender and protocol/drop-rate broadcasts
- [`ticker.go`](./ticker.go) — Heartbeat, gossip, failure-detection, and cleanup loops
- [`cliserver.go`](./cliserver.go) — Interactive stdin CLI
- [`config.yaml`](./config.yaml) — Cluster host list and log file mapping
- [`scripts/`](./scripts) — Helper scripts to deploy (`cprepo.sh`), build/run (`run.sh`), attach in tmux (`attach.sh`), and stop (`kill.sh`) nodes
- [`mp1-ref/`](./mp1-ref) — Reference distributed grep server/client and local log directory

## Build and run

Requires Go 1.25+.

```bash
cd gossip-failure-detection
go build -o mp2 .
```

Start the introducer (defaults `--introducer-ip` to the current host):
```bash
./mp2
```

Start another node pointing at the introducer, then type `join` in its CLI:
```bash
./mp2 --introducer-ip <introducer-host>
```

Flags:
- `--introducer-ip` (default: local hostname)
- `--gossip-udp-port` (default: `5000`)
- `--cli-tcp-port` (default: `8000`)

## CLI commands

- `join` — Join the cluster through the introducer
- `leave` — Mark self as `left` and gossip the leave state before resetting
- `list_mem` — Show all `alive` members
- `list_mem_debug` — Show all members with heartbeats, status, and incarnation numbers
- `list_self` — Print this node's `<IP, Port, Version>`
- `display_suspects` — Print nodes that have been suspected since startup
- `display_protocol` — Show whether `Gossip` or `Gossip+S` is active
- `switch <suspect | nosuspect>` — Switch between `Gossip+S` and `Gossip` cluster-wide
- `set_drop_rate <0.0-1.0> [all]` — Drop a fraction of incoming UDP packets locally (or across all nodes with `all`)
- `gossip` — Manually trigger a gossip round to all peers
- `exit` — Quit the CLI
