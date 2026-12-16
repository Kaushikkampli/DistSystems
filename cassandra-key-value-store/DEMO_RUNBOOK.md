# MP3 Demo Runbook

This runbook records the manual demo flow for Tests 1–3. Run commands entered
at a VM's `>` prompt in the MP3 CLI. Run shell commands after leaving the CLI
or from a separate shell.

## Preparation

1. Start all ten VMs and MP3 processes.
2. Ensure every node uses the current project and binary:

   ```bash
   cd ~/DistSystems/cassandra-key-value-store
   ./mp3 -introducer-ip fa26-cs425-8801.cs.illinois.edu
   ```

   Start `8801` without `-introducer-ip`.
3. Enter `join` on every non-introducer node.
4. From a live CLI, verify all ten members:

   ```text
   list_mem
   ```

5. Keep the tmux session name in the demo scripts consistent with the session
   used by `start_mp3_tmux.sh`.

Do not run processes from an old coursework directory. All nodes must use the
same current binary, configuration, and ports (`5000`, `8000`, and `8080`).

## Test 1: Put, get, and replica placement

Start in strong mode. From one writer VM:

```text
consistency_mode strong
put key1 data/business_1.txt
put key2 data/business_2.txt
put key3 data/business_3.txt
put key4 data/business_4.txt
put key5 data/business_5.txt
```

For the key selected by the TA, inspect placement:

```text
ls key1
list_mem_ids
liststore
```

The `ls` output should show five replicas. They should be the first five
successors of the key hash in the sorted membership ring.

From a different VM, fetch the key:

```text
get key1 data/key1-fetched
```

In that VM's shell:

```bash
cd ~/DistSystems/cassandra-key-value-store
diff -u data/business_1.txt data/key1-fetched
```

No output from `diff` means the fetched value is identical.

## Test 2: Strong consistency with failures

Test 2 assumes Test 1 has completed and the cluster is still in strong mode.
Do not run `consistency_mode strong` again because changing between consistency
families clears data.

1. Discover the five replicas:

   ```text
   ls key1
   ```

2. Force-kill two of those five replica processes from a shell:

   ```bash
   ssh kkampli2@HOST \
     'pid=$(lsof -t -iUDP:5000 | head -n 1); kill -9 "$pid"'
   ```

   Use `list_mem_debug` to show the failures, without removing the nodes from
   the membership list.

3. From a live coordinator, put a new value:

   ```text
   put key1 data/business_6.txt
   ```

   The put must succeed with two replicas down.

4. Restart the two failed nodes from their shell/tmux panes:

   ```bash
   cd ~/DistSystems/cassandra-key-value-store
   ./mp3 -introducer-ip fa26-cs425-8801.cs.illinois.edu
   ```

   Enter `join` in each restarted CLI and wait for them to rejoin.

5. Before the second failure, inspect both restarted replicas:

   ```text
   getfromreplica HOST:8080 key1 data/restarted_HOST
   ```

   Record their returned versions and show that their original ring identities
   are unchanged.

6. Kill two of the other three replicas. The coordinator must be able to
   continue with the remaining three.

7. Fetch the newest value:

   ```text
   get key1 data/test2_fetched
   ```

   In the coordinator's shell:

   ```bash
   diff -u data/business_6.txt data/test2_fetched
   ```

8. Use `getfromreplica` on all three alive replicas. Confirm that all three
   return the newest version and that their files match with `diff`.

9. Show the relevant request and storage logs to the TA.

After Test 2, restart any two nodes left down and wait until all ten nodes are
members before starting Test 3.

## Test 3: Eventual-RR and concurrent puts

Start with all ten nodes alive and joined.

1. Switch modes:

   ```text
   consistency_mode eventual-RR
   ```

   This starts a fresh eventual-consistency test. The configured defaults are
   `R=2` and `W=2`.

2. Perform a failure-free put and get:

   ```text
   put key1 data/business_8.txt
   get key1 data/test3_fetched
   ```

   Verify:

   ```bash
   diff -u data/business_8.txt data/test3_fetched
   ```

3. Run `ls key1` and select one of the five listed replicas. Force-kill that
   replica with `kill -9`. Do not kill an arbitrary non-replica.

4. From any live CLI, run `multiput` with seven distinct live VM clients:

   ```text
   multiput (key1, HOST1:8080, HOST2:8080, HOST3:8080, HOST4:8080, HOST5:8080, HOST6:8080, HOST7:8080)
   ```

   The implementation maps the concurrent requests to distinct business
   input files. Wait for the concurrent writes to complete.

5. Restart the failed replica using the current binary, enter `join`, and wait
   for it to rejoin:

   ```text
   getfromreplica FAILED_HOST:8080 key1 data/recovered_FAILED_HOST
   ```

   Record its local version before read repair.

6. From a different live reader, trigger read repair:

   ```text
   get key1 data/test3_repaired
   ```

   Confirm logs contain:

   ```text
   [READ_REPAIR]
   ```

7. After waiting for repair, run `getfromreplica` on all five key replicas:

   ```text
   getfromreplica HOST1:8080 key1 data/replica_1
   ```

   Use a separate output file for each replica. Confirm all five returned the
   same version.

8. In the shell, compare all five files:

   ```bash
   diff -u data/replica_1 data/replica_2
   diff -u data/replica_1 data/replica_3
   diff -u data/replica_1 data/replica_4
   diff -u data/replica_1 data/replica_5
   ```

   No output means the replicas contain identical values. Identify the winning
   concurrent input:

   ```bash
   for i in {1..7}; do
     if diff -q data/replica_1 "data/business_${i}.txt" >/dev/null; then
       echo "Winning file: data/business_${i}.txt"
     fi
   done
   ```

## CLI versus shell reminder

These are MP3 CLI commands:

```text
put ...
get ...
getfromreplica ...
ls ...
list_mem
list_mem_ids
liststore
consistency_mode ...
join
```

These are shell commands and must not be typed at the MP3 `>` prompt:

```bash
cd
diff
more
less
lsof
kill
grep
```
