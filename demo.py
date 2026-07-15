#!/usr/bin/env python3
"""
Self-contained demo: spins up a 5-node cluster in a single process (all on
localhost, communicating over real TCP sockets), issues client commands,
kills the leader to show re-election, then simulates a network partition
to show that the minority side cannot make progress (no split-brain).

Run with:  python demo.py
"""
import asyncio
import logging

from raft.server import RaftServer
from raft.client import RaftClient
from raft.transport import PartitionController

logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")

NODE_IDS = ["node1", "node2", "node3", "node4", "node5"]
BASE_PORT = 9101


async def wait_for_leader(servers, timeout=5.0):
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        for s in servers.values():
            if s.node.role.value == "leader":
                return s
        await asyncio.sleep(0.05)
    return None


async def main():
    partitions = PartitionController()
    peers = {nid: ("127.0.0.1", BASE_PORT + i) for i, nid in enumerate(NODE_IDS)}

    servers = {}
    for nid in NODE_IDS:
        host, port = peers[nid]
        servers[nid] = RaftServer(nid, host, port, peers, partition_controller=partitions)

    print("Starting 5-node cluster...")
    await asyncio.gather(*(s.start() for s in servers.values()))

    leader = await wait_for_leader(servers)
    print(f"Elected leader: {leader.node_id} (term {leader.node.current_term})")

    client = RaftClient(peers)
    print("\nWriting keys via client...")
    for k, v in [("foo", "bar"), ("count", 1), ("user:1", {"name": "Ada"})]:
        resp = await client.set(k, v)
        print(f"  SET {k}={v!r} -> {resp}")

    resp = await client.get("foo")
    print(f"  GET foo -> {resp}")

    # --- Network partition test (all 5 nodes still alive) -----------------
    # Split into a 3-node majority and a 2-node minority so the quorum math
    # (majority of the ORIGINAL 5 members) stays meaningful.
    print("\nSimulating a network partition: 3-node majority vs 2-node minority...")
    all_ids = list(NODE_IDS)
    minority = all_ids[:2]
    majority = all_ids[2:]
    for m in minority:
        for other in all_ids:
            if other != m:
                partitions.cut(m, other)
    print(f"  minority partition: {minority}  |  majority partition: {majority}")
    await asyncio.sleep(1.2)

    majority_leader = next((nid for nid in majority if servers[nid].node.role.value == "leader"), None)
    minority_leader = next((nid for nid in minority if servers[nid].node.role.value == "leader"), None)
    print(f"  leader in majority side: {majority_leader}")
    print(f"  leader in minority side (local belief): {minority_leader}")
    print("    note: an isolated leader has no way to know it lost quorum, so it may")
    print("    still *believe* it's leader locally -- Raft's real safety guarantee is")
    print("    that it can never get anything committed without majority acks, not")
    print("    that it magically detects isolation.")

    client_majority = RaftClient({nid: peers[nid] for nid in majority})
    resp = await client_majority.set("partition_test", "committed by majority")
    print(f"  SET partition_test via majority side -> {resp}")

    client_minority = RaftClient({nid: peers[nid] for nid in minority})
    resp = await client_minority.set("should_fail", "no quorum")
    resp["_note"] = "expected to fail: minority side cannot reach a majority to commit"
    print(f"  SET should_fail via minority side -> {resp}")

    print("\nHealing the partition...")
    partitions.heal_all()
    await asyncio.sleep(1.2)
    leader_final = await wait_for_leader(servers)
    print(f"  cluster leader after heal: {leader_final.node_id} (term {leader_final.node.current_term})")
    await asyncio.sleep(0.5)  # let the formerly-isolated minority nodes catch up via replication

    # --- Leader failure / re-election test --------------------------------
    print(f"\nKilling current leader ({leader_final.node_id}) to force re-election...")
    dead_leader_id = leader_final.node_id
    await servers[dead_leader_id].stop()

    new_leader = None
    for _ in range(100):
        for nid, s in servers.items():
            if nid != dead_leader_id and s.node.role.value == "leader":
                new_leader = s
                break
        if new_leader:
            break
        await asyncio.sleep(0.05)
    print(f"New leader elected: {new_leader.node_id if new_leader else 'NONE (unexpected)'}")

    resp = await RaftClient({nid: peers[nid] for nid in NODE_IDS if nid != dead_leader_id}).set(
        "after_failure", "still works")
    print(f"  SET after_failure -> {resp}")

    print("\nFinal state on every surviving node's state machine:")
    for nid, s in servers.items():
        if nid == dead_leader_id:
            continue
        print(f"  {nid}: {s.kv}")

    await asyncio.gather(*(s.stop() for nid, s in servers.items() if nid != dead_leader_id))
    print("\nDemo complete.")


if __name__ == "__main__":
    asyncio.run(main())
