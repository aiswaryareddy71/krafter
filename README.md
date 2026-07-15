# Distributed Key-Value Store with Raft Consensus

A simplified but functionally complete implementation of the Raft
consensus algorithm, backing a fault-tolerant, distributed key-value
store. Server nodes communicate over real TCP sockets using non-blocking
(`asyncio`) I/O; the cluster tolerates node failures and network
partitions without losing committed data or allowing a split-brain.

See **`DESIGN.md`** for the full technical design (state machine
transitions, edge-case handling) and **`TEST_RESULTS.md`** for the test
report (including a real bug found and fixed while testing).

## Quick start

```bash
python3 -m venv venv
source venv/bin/activate
pip install pytest pytest-asyncio

# Run the automated test suite (leader election, replication, partitions,
# log compaction, etc.)
pytest tests/ -v

# Run a self-contained 5-node demo in one process: election, writes,
# a simulated network partition, leader failure, and re-convergence.
python demo.py
```

## Running a real multi-process cluster

Open 5 terminals and run one of these in each (adjust `--id`/`--port`):

```bash
python run_cluster.py --id node1 --port 9001 \
  --cluster node1:9001,node2:9002,node3:9003,node4:9004,node5:9005

python run_cluster.py --id node2 --port 9002 \
  --cluster node1:9001,node2:9002,node3:9003,node4:9004,node5:9005
# ...and so on for node3, node4, node5
```

Then talk to the cluster from Python:

```python
import asyncio
from raft.client import RaftClient

async def main():
    peers = {
        "node1": ("127.0.0.1", 9001), "node2": ("127.0.0.1", 9002),
        "node3": ("127.0.0.1", 9003), "node4": ("127.0.0.1", 9004),
        "node5": ("127.0.0.1", 9005),
    }
    client = RaftClient(peers)
    print(await client.set("foo", "bar"))
    print(await client.get("foo"))

asyncio.run(main())
```

## What's implemented

- **RPC layer** — non-blocking `asyncio` TCP transport, JSON framing
  (`raft/transport.py`).
- **Leader election** — randomized timeouts, `RequestVote`, up-to-date-log
  voting restriction (`raft/node.py`).
- **Log replication** — `AppendEntries`, consistency checking, fast
  conflict backtracking, majority-based commit advancement.
- **Key-value state machine** — `GET`/`SET`/`DELETE`, applied in log order
  on every node (`raft/state_machine.py`).
- **Log compaction / snapshotting** — periodic snapshot + log truncation,
  `InstallSnapshot` RPC for far-behind followers (`raft/log.py`,
  `raft/node.py`).
- **Split-brain prevention** — term-based leader uniqueness, majority
  quorum requirement for every commit; see `DESIGN.md` §4.
- **Test suite** — 13 tests covering election, replication, partitions,
  log conflict resolution, and snapshot catch-up (`tests/`).

## Project layout

```
raft/
  messages.py       RPC/message dataclasses
  log.py            RaftLog: snapshot-aware append-only log
  state_machine.py  KVStateMachine
  transport.py       AsyncTCPTransport + PartitionController (for tests)
  node.py             RaftNode: the core consensus logic
  server.py            RaftServer: wires node + transport together
  client.py             RaftClient: cluster client w/ leader redirection
run_cluster.py    CLI: run one node as a standalone process
demo.py           Self-contained 5-node demo
tests/            pytest suite
DESIGN.md         Technical design document
TEST_RESULTS.md   Test report
```
