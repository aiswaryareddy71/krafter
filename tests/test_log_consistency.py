import asyncio
import pytest
from tests.conftest import Cluster
from raft.client import RaftClient


@pytest.mark.asyncio
async def test_follower_with_conflicting_entries_converges():
    """Isolate a follower, let the rest of the cluster elect a leader in a
    higher term and diverge its log, then heal the partition. The stale
    follower's conflicting entries must be overwritten so all logs converge
    to the leader's log (log matching property)."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        leader1 = await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)
        await client.set("shared", "v1")

        victim = next(nid for nid in cluster.node_ids if nid != leader1.node_id)
        others = [nid for nid in cluster.node_ids if nid != victim]
        for other in others:
            if other != victim:
                cluster.partitions.cut(victim, other)

        # The rest of the cluster (still a 4-node majority) keeps going,
        # committing entries the isolated follower never sees.
        maj_leader = await cluster.wait_for_leader(among=others, timeout=5.0)
        assert maj_leader is not None
        client2 = RaftClient({nid: cluster.peers[nid] for nid in others})
        for i in range(5):
            resp = await client2.set(f"new_{i}", i)
            assert resp["success"]

        cluster.partitions.heal_all()

        ok = await cluster.wait_until(
            lambda: all(cluster.servers[victim].kv.get(f"new_{i}") == i for i in range(5)),
            timeout=10.0,
        )
        assert ok, cluster.servers[victim].kv

        # Every node's log should now agree at every committed index.
        leader_final = await cluster.wait_for_leader(timeout=5.0)
        ref_log = leader_final.node.log
        for nid, s in cluster.servers.items():
            for idx in range(1, s.node.commit_index + 1):
                if s.node.log.has_entry(idx) and ref_log.has_entry(idx):
                    assert s.node.log.term_at(idx) == ref_log.term_at(idx), (
                        f"log mismatch at index {idx} on {nid}"
                    )
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_log_compaction_and_snapshot_catchup():
    """Push enough commands through the cluster to trigger log compaction
    on the leader, then bring up a follower that fell far behind and verify
    it catches up via InstallSnapshot rather than replaying the whole log."""
    cluster = Cluster(4)
    await cluster.start()
    try:
        leader = await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)

        # Isolate one follower before flooding the leader with commands, so
        # its log falls behind by more than SNAPSHOT_THRESHOLD entries.
        lagging = next(nid for nid in cluster.node_ids if nid != leader.node_id)
        for other in cluster.node_ids:
            if other != lagging:
                cluster.partitions.cut(lagging, other)

        for i in range(120):
            resp = await client.set(f"key_{i}", i)
            assert resp["success"], resp

        # Confirm the leader actually compacted its log.
        assert leader.node.log.last_included_index > 0, "leader never snapshotted"

        cluster.partitions.heal_all()

        ok = await cluster.wait_until(
            lambda: all(cluster.servers[lagging].kv.get(f"key_{i}") == i for i in range(120)),
            timeout=8.0,
        )
        assert ok, "lagging follower failed to catch up via snapshot"
        assert cluster.servers[lagging].node.log.last_included_index > 0, (
            "lagging follower should have installed a snapshot, not replayed the full log"
        )
    finally:
        await cluster.stop()
