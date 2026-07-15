# Test Results: Fault Tolerance & Correctness Summary

All results below are from actually running the test suite in this
project (`pytest tests/ -v`), not hand-written/expected output. Raw
output is in `test_run_output.txt` alongside this file.

## Summary

```
13 passed in 30.93s
```

| Test file | Tests | Status |
|---|---|---|
| `test_leader_election.py` | 3 | All passed |
| `test_log_replication.py` | 4 | All passed |
| `test_fault_tolerance.py` | 4 | All passed |
| `test_log_consistency.py` | 2 | All passed |

The full suite was additionally re-run 6 consecutive times end-to-end
(≈3.5 minutes total) with **zero failures**, after the fix described in
§3 below.

## 1. Leader election (`test_leader_election.py`)

- **`test_single_leader_elected`** — starts a healthy 5-node cluster and
  confirms exactly one leader is elected, and every other node agrees on
  that leader's term. Passed.
- **`test_reelection_after_leader_failure`** — stops the current leader's
  process and confirms the remaining 4 nodes elect a new leader in a
  strictly higher term. Passed.
- **`test_only_one_leader_per_term_even_under_churn`** — kills the leader
  twice in a row and checks, after each failure, that at most one node
  among the survivors reports being leader for any given term. Passed.

## 2. Log replication (`test_log_replication.py`)

- **`test_committed_writes_replicate_to_all_nodes`** — writes two keys
  and polls until every node's local key-value store has both. Passed.
- **`test_reads_reflect_prior_committed_writes`** — writes the same key
  twice and confirms a subsequent read returns the latest value (not a
  stale one). Passed.
- **`test_delete_removes_key_everywhere`** — writes then deletes a key
  and confirms it disappears from every node's store. Passed.
- **`test_writes_survive_leader_crash_mid_stream`** — writes 5 keys,
  crashes the leader, confirms a new leader takes over and a further
  write still succeeds via client leader-hint redirection, and confirms
  all 5 original keys plus the new one are present on every surviving
  node. Passed.

## 3. Fault tolerance & network partitions (`test_fault_tolerance.py`)

- **`test_majority_partition_makes_progress_minority_does_not`** — splits
  a healthy 5-node cluster into a 3-node majority and a 2-node minority.
  Confirms the majority side elects a leader and commits a write, and
  that the minority side can **never** get a write committed (it retries
  and exhausts its attempts). Also asserts no two nodes anywhere ever
  report being leader for the *same term* — the actual dual-leadership
  safety property. Passed.

  *Debugging note:* the first version of this test incorrectly asserted
  that the minority side would have **no node in the "leader" role at
  all**. That assumption is wrong: Raft gives an isolated leader no way
  to detect that it lost quorum, so it can keep believing locally that
  it's still leader — it just can never get anything committed without
  contact with a majority. The test was corrected to check the property
  that Raft actually guarantees (see `DESIGN.md` §4).

- **`test_minority_catches_up_after_heal`** — commits 3 writes on the
  majority side while a 2-node minority is cut off, heals the partition,
  and confirms the isolated nodes catch up to the full state within 5s.
  Passed.

- **`test_stale_leader_steps_down_after_partition_heals`** — isolates the
  current leader, confirms the remaining 4 nodes elect a new leader in a
  higher term, heals the partition, and confirms the stale leader steps
  down out of the `leader` role once it reconnects. Passed.

- **`test_repeated_random_partitions_never_produce_dual_leaders`** —
  fuzz-style test: while a stream of client writes is running, repeatedly
  cuts and heals random pairs of node links, and continuously polls (40
  samples over ~4s) to check that no two nodes are ever leader for the
  same term simultaneously. Passed.

## 4. Log consistency and compaction (`test_log_consistency.py`)

- **`test_follower_with_conflicting_entries_converges`** — isolates one
  follower, lets the remaining 4-node majority commit 5 new entries the
  isolated node never sees, heals the partition, and confirms the
  formerly-isolated node's log converges (via `AppendEntries` conflict
  backtracking) to match the leader's log at every committed index.
  Passed.

- **`test_log_compaction_and_snapshot_catchup`** — isolates a follower on
  a 4-node cluster, pushes 120 commands through the leader (well past the
  50-entry `SNAPSHOT_THRESHOLD`, confirming the leader actually compacts
  its log), heals the partition, and confirms the lagging follower
  catches up to all 120 keys via `InstallSnapshot` (not a full log
  replay — the follower's own `last_included_index` is checked to
  confirm a snapshot was actually installed). Passed.

## 5. A real bug found and fixed during testing

Early runs of `test_follower_with_conflicting_entries_converges` (and
occasionally other partition tests) were **intermittently** failing —
roughly 1 in 4-5 runs — with a formerly-isolated node's `kv` store
missing the last write, even though its physical log already contained
the entry.

Root cause (confirmed via an ad hoc debug harness that logged every
node's role/term/commit_index/log length every 250ms through the
partition-heal sequence): an isolated single node's election timer kept
firing while cut off, ratcheting its own term far ahead of the rest of
the cluster (e.g. from 1 up to 4-6). Once reconnected, its `RequestVote`
RPCs — even though it couldn't win, since its log was behind — still
forced the *actual* leader to step down (any higher term forces a
step-down), triggering a disruptive re-election. The newly elected leader
inherited a `commit_index` that was correct, but per Raft's own safety
rule, **a leader can never advance `commit_index` by counting replicas of
an entry from an older term alone** (the Raft paper's "Figure 8"
scenario) — and since no new command had been written in the new
leader's term, its `commit_index` could get stuck below the true
already-replicated value, and that stale (too-low) value is what it was
handing followers via `leader_commit`.

**Fix:** a newly elected leader now immediately appends a no-op log
entry stamped with its own current term
(`RaftNode._become_leader`, see `raft/node.py`). Once that no-op entry
replicates to a majority, the leader's commit-advancement rule can safely
"pull forward" past the older-term entries as a side effect, unblocking
`commit_index` for everyone. After this fix, 15/15 targeted repro runs
and 6/6 full-suite runs passed with no recurrence.

## How to reproduce

```bash
python3 -m venv venv && source venv/bin/activate
pip install pytest pytest-asyncio
pytest tests/ -v
python demo.py   # interactive end-to-end walkthrough
```
