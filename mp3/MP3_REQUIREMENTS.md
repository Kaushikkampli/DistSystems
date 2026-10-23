# MP3 Requirements Summary

This document is a comprehensive working summary of `MP3.CS425.FA26.pdf`. The PDF remains the authoritative source if any wording here differs from it.

---

## 1. Assignment Metadata & Deadlines

- **Course**: CS425 Distributed Systems (Fall 2026), Machine Programming 3
- **Project Title**: Distributed Key-Value Store (DKVS) for ExSpace Inc.
- **Cluster Environment**: 10 virtual machines (`fa26-cs425-8801.cs.illinois.edu` through `fa26-cs425-8810.cs.illinois.edu`).
- **Release Date**: October 13, 2026
- **Due Date (Hard Deadline)**: Sunday, November 8, 2026 at 11:59 PM (Code + Report)
- **Demo Sign-up**: Friday before the deadline
- **Demos**: Monday, November 9, 2026
- **Evaluation Breakdown**:
  - **Demo**: 60%
  - **Report** (design and plots): 30%
  - **Code readability and comments**: 10%
- **Team Policy**: Groups of two (continue with MP2 partners).

---

## 2. System Overview & Architecture

DKVS is a distributed key-value store modeled after Apache Cassandra, designed to run across 10 machines. It integrates components from both MP1 (distributed grep/query mechanism for logs) and MP2 (distributed group membership and failure detection).

Key architectural principles:
- **Consistent Hashing**: Machines (nodes) and keys are hashed onto a continuous ring using a consistent, pre-determined hashing function (e.g., SHA-256).
- **Replication Factor ($N = 5$)**: Every key is replicated across the first $N$ successor nodes in the clockwise direction along the ring.
- **$O(1)$ Request Routing**: Any node can compute the primary replica and replica set for any key in $O(1)$ time using its local membership list and ring IDs.
- **No Global Key-to-Node Directory**: Replicas are derived deterministically from the membership list and ring IDs; nodes must **not** store a global key-to-node index.
- **Dual Client/Server Role**: All commands can be initiated at any of the 10 VMs; any VM acts as both a client/coordinator and a storage server.
- **High Concurrency & No Global Locks**: Maximum concurrency for reads and writes must be supported. Global locks are strictly prohibited. Concurrent operations on the same key from multiple clients must be handled safely.
- **Value Semantics**: Values are opaque byte arrays up to **1 MiB** in size. Empty byte arrays (`[]byte{}`) are valid values and must be clearly distinguishable from `NOT_FOUND`.

---

## 3. Ring Topology, Membership, and Failure Model

### Ring Mapping
1. A pre-determined hashing function maps each node (using its hostname/identifier) to a position on the ring.
2. A key's ring ID is determined by hashing the key with the same hash function.
3. The **primary replica** for a key is the first node whose ring ID is greater than or equal to the key's ring ID (wrapping around to the first node if the key's hash exceeds all node hashes).
4. The remaining 4 replicas are the immediate clockwise successors of the primary replica, yielding $N = 5$ replicas.
5. The system must maintain mappings between ring IDs and node metadata (hostname, IP, ports, log file) to properly route requests.

### Static Topology During Run (No Dynamic Joins/Leaves)
- After the initial cluster setup, the ring and replica assignments remain **fixed throughout the run**.
- The implementation does **not** need to handle nodes dynamically joining or permanently leaving the membership during execution.
- Failed/crashed nodes retain their positions and IDs on the ring and are **never** replaced by other nodes. Restarted nodes retain their original ring IDs.

### Fail-Recover Model
- **Durable Disk Storage**: All data, version numbers, and timestamp metadata must be durably flushed to disk before acknowledging writes so that data survives process crashes. Local disk data must be recovered upon restart before serving requests.
- **Crash/Failure Handling**:
  - Process crashes are simulated using force-kill (`kill -9`).
  - Crashed nodes must **not** be deleted from the membership list; they are marked `down` (or suspected) upon failure detection.
  - When a process restarts on the same VM, its local disk data is preserved.
  - Upon restart, once the node is observed alive (via gossip/heartbeats), it is marked `up`.
  - *Recommended MP2 integration*: Keep the MP2 suspicion timeout infinite so that a crashed node stays marked suspected after $t_{\text{fail}}$, and have the restarted node broadcast refute messages to return to `alive`.
- **Timeouts & Hanging**: The system must never hang on node failures or network delays. If an operation cannot collect its required responses within a chosen timeout, return an explicit timeout/error status (never report `NOT_FOUND` for timeout/quorum failures).

---

## 4. Basic Operations

### `PUT(key, value)`
- If the key exists, update/replace its value; otherwise, insert the new key-value pair.
- Value is treated as opaque bytes (up to 1 MiB).
- Write data and version metadata durably to disk before sending an acknowledgment.

### `GET(key)`
- If the key exists, return its value and version metadata.
- If the key does not exist in DKVS, return `NOT_FOUND`.
- Empty byte values must return success with 0 bytes, not `NOT_FOUND`.
- Communication or quorum timeouts must return an error/timeout status, not `NOT_FOUND`.

---

## 5. Consistency Configurations

The system must support three distinct consistency modes:

```text
1. strong
2. eventual-noRR
3. eventual-RR
```

### 5.1 Strong Consistency (`strong`)
Provides **linearizability** for each key, even under concurrent clients, message delays, network partitions, and node crashes/restarts:
- Operations appear to take effect at an instantaneous point in time between invocation and response.
- Operations on a key follow a total real-time order: if operation $A$ completes before operation $B$ begins in real time, $A$ must precede $B$.
- A `GET` must return the value written by the latest `PUT` preceding it in that total order, or `NOT_FOUND` if none exists.
- **Algorithm**: Standard Cassandra-style quorum intersection ($R + W > N$) is **not** sufficient for linearizability under concurrent writers. A multi-writer atomic-register protocol must be implemented, such as the two-phase **Attiya-Bar-Noy-Dolev (ABD)** algorithm:
  - **Write Phase**: Coordinator reads current tag/version from a majority quorum ($Q > N/2$, i.e., at least 3 of 5 replicas), generates a higher tag, and writes the new (tag, value) pair to a majority quorum before acknowledging the client.
  - **Read Phase**: Coordinator reads from a majority quorum, selects the value with the highest tag, writes that highest (tag, value) back to a majority quorum (write-back phase), and then returns the value to the client.
- **Verification Tools**: Recommended open-source linearizability checkers: [Porcupine](https://github.com/anishathalye/porcupine) or [Jepsen](https://github.com/jepsen-io/jepsen). LLMs may be used to assist in testing linearizability.

### 5.2 Eventual Consistency without Read Repair (`eventual-noRR`)
- **Quorum Parameters**: $R$ and $W$ must be **configurable** (default: $N = 5$, $R = 2$, $W = 2$; experiments require running with $R = 1, W = 1$ and $R = 2, W = 2$).
- **`PUT` Execution**:
  1. Coordinator sends the write to all reachable replicas in the key's replica set.
  2. Waits for $W$ distinct qualifying durable acknowledgments.
  3. Acknowledges success to the client.
  4. Continues asynchronous propagation to the remaining reachable replicas in the background.
- **`GET` Execution**:
  1. Coordinator queries replicas.
  2. Waits for $R$ distinct qualifying responses.
  3. Returns the value associated with the newest timestamp among the $R$ responses.
  4. If $R$ responses cannot be obtained within the timeout, reports failure/timeout.
- **Conflict Resolution**: Last-Write-Wins (LWW) using timestamps. Timestamps must be guaranteed globally unique by using `(timestamp, processID)` pairs.
- **Relaxed Convergence**: Background synchronization (anti-entropy trees) and hinted handoff are explicitly outside the scope of this MP. Replicas that miss writes while down may remain stale after restarting.

### 5.3 Eventual Consistency with Read Repair (`eventual-RR`)
- **Initial Response**: Same as `eventual-noRR`—the client receives a response as soon as $R$ qualifying responses are obtained. The client response must **not** be delayed by read repair.
- **Background Read Repair**:
  1. After replying to the client, the coordinator compares versions across **all reachable replicas** for that key.
  2. Identifies the maximum version among the reachable replicas.
  3. Asynchronously sends repair writes containing the maximum version to any replicas that are stale or missing the key.
- **Mandatory Read Repair Logging**:
  In `eventual-RR` mode, the coordinator must log:
  - The returned version sent to the client.
  - All reachable replicas queried.
  - All responses received from reachable replicas.
  - Any subsequent repair actions dispatched.

---

## 6. Consistency Mode Switching

Switching between modes is triggered cluster-wide using the `consistency_mode` command:

- **State Retention**: Ring topology, node IDs, and MP2 membership lists must **always be retained** when switching modes.
- **Data Clearance Rules**:
  - Switching between **Strong** and either **Eventual** mode (`strong` $\leftrightarrow$ `eventual-noRR` / `eventual-RR`) **must clear all key-value data and version metadata** on every node.
  - Switching between the two Eventual modes (`eventual-noRR` $\leftrightarrow$ `eventual-RR`) **may retain or clear** data.
- **Crashes vs Mode Switches**: Ordinary node crashes and restarts must **always preserve** local data and version metadata on disk; only cross-paradigm mode switches clear data.

---

## 7. Required Demonstration Commands

All commands must be executable from the CLI on any VM.

```text
put key localfilename
get key localfilename
ls key
liststore
getfromreplica VMaddress key localfilename
list_mem_ids
multiput(key, VMi, ..., VMj)
consistency_mode {strong, eventual-noRR, eventual-RR}
```

### `put key localfilename`
- Reads all bytes from `localfilename` on the client VM's local filesystem.
- Inserts or updates the key in DKVS.
- Prints to terminal:
  - Operation status (success/failure/timeout).
  - Key's ring ID.
  - The acknowledging nodes (replicas that responded to satisfy $W$ or quorum).
  - All replica VMs to which the key was replicated.

### `get key localfilename`
- Fetches the value for `key` from DKVS and writes it to `localfilename` on the client's local filesystem.
- Prints to terminal:
  - Operation status.
  - Returned version/timestamp metadata.
  - If the key is not in DKVS, prints explicit `NOT_FOUND` status.

### `ls key`
- Lists all VM machine addresses where this key is currently replicated/stored, along with each VM's ring ID.
- Prints the key's ring ID.

### `liststore` (executed at any VM)
- Lists all key names and their corresponding key ring IDs that are locally stored/replicated on this specific VM.
- Prints this VM's own ring ID.

### `getfromreplica VMaddress key localfilename`
- Bypasses quorum and queries **only** the specified replica (`VMaddress`) for its local copy of `key`.
- Writes the retrieved bytes to `localfilename` on the local client.
- Prints operation status and returned version. Returns `NOT_FOUND` if the replica does not locally store the key.
- Does **not** perform read repair or any coordinator follow-up.
- *Demo Purpose*: Used to inspect replica divergence and verify read repair convergence across individual nodes.

### `list_mem_ids`
- Augments MP2's `list_mem` command to print every node currently in the membership list along with the ring ID that the node maps to.
- Output must be **sorted by nodeID**.

### `multiput(key, VMi, ..., VMj)`
- Concurrently triggers `PUT` operations for the same `key` from the specified VMs (`VMi` through `VMj`).
- Each participating VM selects an arbitrary local file with random bytes to write.
- Used to verify conflict resolution and linearizability under concurrent writes.

### `consistency_mode {strong, eventual-noRR, eventual-RR}`
- Switches the consistency mode across all nodes in the cluster.
- Enforces data clearing rules when switching between Strong and Eventual modes.

### MP2 Commands
- Standard MP2 commands (such as `list_mem`) must remain invokable during the demo to inspect membership and failure states.

---

## 8. Logging and Terminal Output Specifications

### 8.1 Client Terminal Output
For every command executed, the initiating client must print a terminal-level completion message when the operation finishes in DKVS. For `put`, this message must list the VMs to which the key was replicated.

### 8.2 Replica Terminal Output
Every replica that receives a `GET` or `PUT` request must print a message to stdout upon receiving and upon responding to the request:

```text
<local timestamp>: <received|responded><get|put> <key>
```

*Note*: As formatted in the PDF specification, the pattern is `<local timestamp>: <received|responded><get|put> <key>`. Examples in practice:
- `<local timestamp>: received get <key>` (or `receivedget`)
- `<local timestamp>: responded get <key>` (or `respondedget`)
- `<local timestamp>: received put <key>` (or `receivedput`)
- `<local timestamp>: responded put <key>` (or `respondedput`)

### 8.3 Machine Logs & MP1 Query Mechanism
- Every machine must maintain local log files recording key operations.
- At minimum, log each key operation twice: once when received and once when completed.
- In `eventual-RR`, log returned version, reachable replicas, received responses, and repairs.
- **Log Verification via MP1**: During the demo, TAs will query these log files using the **MP1 distributed grep mechanism**. Ensure log file paths and naming conventions match your MP1 configuration.

---

## 9. Performance Evaluation & Experiments (Report Requirements)

The report must be **typed**, at most **3 pages** long (12 pt font), and include the following two major measurement experiments. All data points must be measured from real cluster runs (no hand calculation).

### Experiment (i) — Performance: Strong vs. Eventual-noRR
- **Goal**: Compare Strong consistency against Eventual consistency without read repair under varying load.
- **Configurations**:
  1. `Strong`
  2. `Eventual-noRR` with $R = 1, W = 1$
  3. `Eventual-noRR` with $R = 2, W = 2$
- **Parameters**:
  - Cluster: All 10 VMs, replication factor $N = 5$, healthy cluster (no failures).
  - Value size: 1 KiB.
  - Concurrency: 1, 2, 4, 8, and 10 concurrent clients (each client issues 1 request at a time).
  - Preload: 100,000 keys preloaded across all replicas before timing starts.
  - Workload: 50% `GET` / 50% `PUT` randomly chosen from the key range with uniform probability, with unique values.
  - Duration: Each client runs for at least **3 minutes**.
- **Plot**:
  - X-axis: Mean end-to-end latency.
  - Y-axis: Aggregate throughput (successful operations per second across all clients).
  - One curve per configuration, with labeled points for each client count (1, 2, 4, 8, 10).

### Experiment (ii) — Performance with Read Repair: Skewed Workload
- **Goal**: Compare the overhead of read repair under high key popularity.
- **Configurations**:
  1. `Eventual-noRR` with $R = 1, W = 1$
  2. `Eventual-RR` with $R = 1, W = 1$
- **Parameters**:
  - Cluster: All 10 VMs, $N = 5$, healthy cluster.
  - Value size: 1 KiB.
  - Concurrency: 10 concurrent clients, running for at least **3 minutes**.
  - Preload: 100,000 keys preloaded before measurement.
  - Skewed Workload: 50% `GET` / 50% `PUT`, with **10 hot keys**:
    - **99%** of all operations randomly target one of the 10 popular keys.
    - **1%** of operations target the remaining 99,990 keys.
- **Plots**:
  - Two separate **bar plots**: one comparing aggregate throughput, and one comparing mean latency between the two configurations.

### Experimental Methodology
- Take at least **3 independent runs** for each data point.
- Plot means, standard deviations, and (if possible) confidence intervals.
- Reuse identical pseudo-random seeds across compared variants.
- Discuss trends, trade-offs, and unexpected anomalies in the report text.

---

## 10. LLM Usage Guidelines

- **Permitted Uses**: System architecture and modular design, generating unit/integration test cases, automated test execution, debugging support, and running experiments / plotting data.
- **Strictly Prohibited**: **Actual implementation coding**. All submitted production code must be authored by group members.
- **Accountability**: You must be able to thoroughly explain all submitted code during the demo Q&A. Inability to explain code will result in grade penalties.
- **Transcripts**: Prompts and raw LLM responses must be archived in a folder named `llm_use/` in your repository.
- **Report Section**: Include a dedicated `< 300 words` section in the report summarizing your LLM experience and impact.

---

## 11. Submission Checklist

1. **Gradescope Report**:
   - Typed PDF, maximum 3 pages, 12 pt font.
   - Sections: **Design** ($\le 1$ page), **LLM Use** ($< 300$ words), **Measurements & Discussion**.
   - Tag Gradescope pages correctly; tag partner on submission.
2. **Git Repository**:
   - Code committed inside `mp3/` directory of course repo.
   - Root `README` describing compilation, running unit/demo tests, and running the DKVS system.
   - `llm_use/` folder containing full LLM transcripts.
3. **Google Form**: Fill out the official MP3 submission form before the hard deadline.

---

## 12. Suggested Implementation Plan

1. **Ring & Topology**: Compute node hashes from config/membership, construct sorted ring, and implement replica set lookup ($N = 5$).
2. **Durable Local Storage**: Implement local disk engine for byte values and metadata with crash recovery.
3. **RPC & Messaging**: Implement inter-node communication for client-coordinator and coordinator-replica messages.
4. **Failure Handling**: Hook into MP2 membership failure detection; handle node down/up transitions without ring restructuring; implement request timeouts.
5. **Eventual Consistency (`eventual-noRR`)**: Implement configurable $R$ and $W$, LWW conflict resolution with `(timestamp, processID)`, and async replica propagation.
6. **Read Repair (`eventual-RR`)**: Add post-response background version discovery across reachable replicas, dispatch repairs, and log all required fields.
7. **Strong Consistency (`strong`)**: Implement ABD two-phase register protocol with majority quorums ($Q = 3$). Verify with Porcupine/Jepsen.
8. **Commands & CLI**: Wire up all 8 CLI operations and required MP2/MP1 hooks.
9. **Benchmarking Suite**: Build workload generators for uniform and 99/1 skewed key distributions to run Experiments (i) and (ii).

---

## 13. Current POC Status in Repo

The existing `main.go` POC demonstrates basic ring hashing:
- Reads `base_config.yaml`.
- Hashes hostnames using SHA-256.
- Sorts hashes on the ring.
- Hashes a key and performs binary search (`searchInsertPosition`) to find the primary replica.

Next steps for development:
- Associate complete node metadata (hostname, port, logfile) with ring hashes.
- Return all 5 successor replicas with wrap-around, handling edge cases.
- Add network transport, durable storage, consistency coordinators, CLI commands, and experiment workloads.
