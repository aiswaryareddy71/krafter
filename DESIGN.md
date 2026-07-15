# Technical Design Document
## Distributed Key-Value Store with Raft Consensus

## 1. Overview

This project implements a simplified but functionally complete version of
the Raft consensus algorithm to build a fault-tolerant, distributed
key-value store. A cluster of server nodes communicates over real TCP
sockets using non-blocking (`asyncio`) I/O. One node is elected leader;
all client writes go through the leader, get replicated to a majority of
nodes before being acknowledged, and are applied in the same order on
every node's local key-value store.

Source layout:

```
raft/
  messages.py     - RPC/message dataclasses (wire format)
  log.py           - RaftLog: append-only log with snapshot-aware indexing
  state_machine.py - KVStateMachine: the replicated key-value store
  transport.py      - AsyncTCPTransport (non-blocking RPC layer) + PartitionController
  node.py            - RaftNode: the core consensus state machine
  server.py           - RaftServer: wires a node + transport together
  client.py            - RaftClient: cluster client with leader-redirect handling
run_cluster.py  - CLI to run a single node as its own OS process
demo.py         - self-contained 5-node demo (election, writes, partition, failure)
tests/          - pytest suite (see TEST_RESULTS.md)
```

## 2. Communication layer (RPC over non-blocking sockets)

`raft/transport.py` implements `AsyncTCPTransport`. Every node runs an
`asyncio.start_server()` listener. Outbound RPCs open a short-lived
`asyncio` connection, write a single newline-delimited JSON frame, await
the response frame, and close the socket. Every operation (`accept`,
`connect`, `read`, `write`) is `await`-ed, so the event loop is never
blocked — many concurrent RPCs (e.g. a leader fanning out `AppendEntries`
to every follower at once) are issued with `asyncio.gather` and execute
concurrently on a single thread.

RPC types multiplexed over the same listener: `RequestVote`,
`AppendEntries`, `InstallSnapshot`, and `ClientCommand`. `RaftNode._dispatch`
routes each inbound frame to the matching handler.

A `PartitionController` sits between nodes and lets tests (and the demo)
simulate a network partition by "cutting" the link between two node IDs —
sends between cut peers are dropped and inbound connections from a cut
peer are refused, mirroring what a real severed link looks like, without
killing any process.

## 3. Raft state machine (`raft/node.py`)

### 3.1 Roles and terms
Each node is a `Follower`, `Candidate`, or `Leader`. Time is divided into
terms, each with at most one leader. Every RPC carries a term number;
whenever a node sees a term higher than its own, it immediately reverts
to `Follower` and adopts that term — this is the mechanism that prevents
two leaders from ever coexisting within the same term.

### 3.2 Leader election
- Followers reset a randomized election timeout (450–900 ms in this
  implementation) whenever they receive a valid heartbeat/`AppendEntries`
  or grant a vote. If the timeout fires, they become a `Candidate`,
  increment their term, vote for themselves, and issue `RequestVote` RPCs
  to all peers in parallel.
- **Election restriction (safety):** a peer only grants its vote if the
  candidate's log is *at least as up to date* as its own (compares last
  log term, then last log index). This guarantees a candidate can only
  win if it holds every entry any majority has already committed —
  Raft's "Leader Completeness" property.
- Randomized timeouts make split votes rare and self-resolving: if no
  candidate reaches a majority, each candidate's timer eventually
  re-fires at a new, independently randomized value.

### 3.3 Log replication
- The leader appends each client command to its own log immediately, then
  replicates it to followers via `AppendEntries`, which includes the
  index/term of the entry immediately preceding the new ones (`prev_log_index/term`).
- A follower rejects the RPC unless its log already matches at
  `prev_log_index` — this is the **log matching property** check. On
  rejection, the follower returns a *conflict hint* (the first index of
  the conflicting term) so the leader can jump `next_index` back by a
  whole term in one round trip instead of decrementing one index at a
  time (`node.py::handle_append_entries`, fast-backtracking).
- The leader advances its `commit_index` once an entry is stored on a
  majority of nodes (itself included) — but **only entries from the
  leader's own current term** are used to advance `commit_index` directly
  (see §5.1 below for why this matters).
- Every node applies entries up to its local `commit_index`, in order, to
  its `KVStateMachine`. Because every node applies the *same* entries in
  the *same* order, all state machines converge to the same key-value
  contents.
- `GET`, `SET`, and `DELETE` are all routed through the log the same way,
  so a client can never read stale data from a former leader that has
  lost quorum — it simply cannot commit, and the client's request times
  out and is retried elsewhere.

## 4. Safety guarantees and how split-brain is prevented

Raft's safety comes from the interaction of a few simple rules, all
implemented here:

1. **At most one leader per term.** A node only votes once per term
   (`voted_for`), and wins an election only with votes from a strict
   majority of the cluster. Two disjoint majorities cannot both exist for
   the same term in a cluster of `N` nodes, so at most one candidate can
   win any given term.
2. **Higher term always wins.** Any RPC or response carrying a term
   greater than a node's current term causes that node to step down to
   `Follower` immediately (`_become_follower`). A stale leader isolated by
   a partition, once reconnected, learns of the newer term the next time
   it talks to anyone and steps down — it can never overwrite entries a
   newer leader has committed.
3. **Commit requires a majority of the *whole* cluster**, not just of
   reachable nodes. A leader isolated in a minority partition can still
   *believe* it is the leader locally (Raft gives it no way to detect
   isolation on its own), but every write it accepts will time out
   waiting for majority acknowledgment and is reported to the client as
   failed (see `tests/test_fault_tolerance.py::test_majority_partition_makes_progress_minority_does_not`,
   which asserts exactly this property rather than the naive — and
   incorrect — assumption that an isolated node stops calling itself
   leader).
4. **Log Matching + Leader Completeness** (§3.2, §3.3) together guarantee
   that a newly elected leader's log is a superset of everything any
   previous leader could have committed, so committed data is never lost
   or silently overwritten across leader changes.

## 5. Edge cases specifically addressed

### 5.1 The "Figure 8" old-term-commit hazard
A subtle Raft correctness pitfall (documented as Figure 8 in the original
Raft paper): a new leader must **not** advance its commit index just
because a majority of nodes already physically store an entry from an
*older* term — doing so can be unsafe if that leader is later deposed
before the entry is durably committed under the new term.

**Fix implemented:** immediately upon winning an election, a leader
appends a no-op entry stamped with its own new term
(`RaftNode._become_leader`). Once that no-op replicates to a majority, the
commit-advancement rule (`_advance_commit_index`) allows the leader to
"jump" its commit index forward past all the older-term entries that are
already replicated, as a safe side effect. This was found and fixed via
an intermittent test failure during development — see `TEST_RESULTS.md`
for the debugging narrative.

### 5.2 Split-brain / network partitions
Covered in detail in §4. Verified by:
- `test_majority_partition_makes_progress_minority_does_not`
- `test_repeated_random_partitions_never_produce_dual_leaders` (randomized
  fuzz test that cuts/heals random links while writes are in flight and
  continuously asserts no two nodes ever report being leader for the same
  term)
- `test_stale_leader_steps_down_after_partition_heals`

### 5.3 Log inconsistency after a partition heals
When an isolated follower's log has diverged (or simply fallen behind)
from the current leader's log, `AppendEntries`'s consistency check plus
conflict-index backtracking forces the follower to truncate any
conflicting suffix and re-adopt the leader's entries, restoring the log
matching property. Verified in
`test_follower_with_conflicting_entries_converges`.

### 5.4 Log compaction (snapshotting)
Logs are compacted once a node's applied-but-unsnapshotted entry count
crosses `SNAPSHOT_THRESHOLD` (50 entries by default): the state machine's
current contents are captured as a snapshot, and log entries covered by
it are discarded (`RaftLog.discard_through`). If a leader needs to bring
a follower up to date but the required entries have already been
compacted away, it sends an `InstallSnapshot` RPC instead of replaying
the full log — the follower installs the snapshot as its state machine
and fast-forwards past the discarded log range. Verified in
`test_log_compaction_and_snapshot_catchup`, which isolates a follower,
pushes it more than `SNAPSHOT_THRESHOLD` entries behind, and confirms it
catches up via `InstallSnapshot` rather than a full log replay.

**Known simplification:** snapshots here hold the entire key-value map in
memory and are sent whole in a single RPC frame. A production system would
chunk large snapshots across multiple RPCs and persist them to disk; this
was left as a documented simplification given the scope of the
assignment.

## 6. Known limitations / what a production system would add

- **Persistence:** `current_term`, `voted_for`, and the log are kept in
  memory only. A real deployment must fsync these to stable storage
  before responding to RPCs, so a crashed-and-restarted node doesn't
  "forget" a vote it already cast or entries it already accepted.
- **Cluster membership changes** (adding/removing nodes safely) are not
  implemented; the peer set is static for the lifetime of a cluster.
- **PreVote** phase: this implementation is vulnerable to a lone,
  network-partitioned node running its election timer indefinitely and
  ratcheting its term far ahead of the rest of the cluster; when it
  reconnects, its `RequestVote` RPCs (even though they won't win, per the
  up-to-date-log check) still force the current leader to step down,
  causing one extra, unnecessary election. The real Raft extension for
  this is a non-disruptive "PreVote" round before actually incrementing
  the term. Not implemented here, but the cluster still converges
  correctly afterward — it's a liveness/efficiency issue, not a
  correctness one, and is visible (and handled) in the test suite.
- **Snapshot chunking / streaming** — see §5.4.
- **Linearizable reads without going through the log** (e.g. leader
  leases or read-index) are not implemented; all reads are appended to
  the log for simplicity, which is correct but has higher read latency
  than necessary.
