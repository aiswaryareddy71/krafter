import asyncio
import pytest
from tests.conftest import Cluster
from raft.client import RaftClient


@pytest.mark.asyncio
async def test_majority_partition_makes_progress_minority_does_not():
    """Classic split-brain test: cut a 5-node cluster into a 3-node majority
    and a 2-node minority. The majority must keep electing a leader and
    committing writes.

    Note on what "no split-brain" actually means in Raft: a leader that
    gets isolated has no way of knowing it lost quorum, so it may keep
    believing locally that it is still the leader (Raft does not require
    it to self-demote). The real safety property -- the one that matters
    -- is that an isolated leader/candidate can NEVER get a write
    committed, because commit requires acknowledgment from a majority of
    the *whole* cluster, which the minority side cannot reach. We assert
    that property directly, plus that no two nodes anywhere ever report
    being leader for the *same term* (true dual-leadership)."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        await cluster.wait_for_leader()

        minority = cluster.node_ids[:2]
        majority = cluster.node_ids[2:]
        for m in minority:
            for other in cluster.node_ids:
                if other != m:
                    cluster.partitions.cut(m, other)

        # Give the majority side time to notice and re-elect if needed.
        maj_leader = await cluster.wait_for_leader(among=majority, timeout=5.0)
        assert maj_leader is not None, "majority side failed to elect a leader"

        client = RaftClient({nid: cluster.peers[nid] for nid in majority})
        resp = await client.set("k", "committed-by-majority")
        assert resp["success"], resp

        # The minority side must never succeed in committing a write while
        # cut off, regardless of what role it believes it holds locally.
        minority_client = RaftClient({nid: cluster.peers[nid] for nid in minority})
        resp = await minority_client.command({"op": "SET", "key": "should_never_commit", "value": True},
                                              max_attempts=5)
        assert not resp.get("success"), f"minority side committed a write without quorum: {resp}"

        # No two nodes anywhere may claim leadership for the same term.
        terms_seen = {}
        for s in cluster.servers.values():
            if s.node.role.value == "leader":
                terms_seen.setdefault(s.node.current_term, []).append(s.node_id)
        dual = {t: ids for t, ids in terms_seen.items() if len(ids) > 1}
        assert dual == {}, f"dual leadership within a single term: {dual}"
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_minority_catches_up_after_heal():
    cluster = Cluster(5)
    await cluster.start()
    try:
        await cluster.wait_for_leader()
        minority = cluster.node_ids[:2]
        majority = cluster.node_ids[2:]
        for m in minority:
            for other in cluster.node_ids:
                if other != m:
                    cluster.partitions.cut(m, other)

        await cluster.wait_for_leader(among=majority, timeout=5.0)
        client = RaftClient({nid: cluster.peers[nid] for nid in majority})
        for i in range(3):
            resp = await client.set(f"during_partition_{i}", i)
            assert resp["success"], resp

        cluster.partitions.heal_all()

        ok = await cluster.wait_until(
            lambda: all(
                cluster.servers[m].kv.get(f"during_partition_{i}") == i
                for m in minority for i in range(3)
            ),
            timeout=5.0,
        )
        assert ok, {m: cluster.servers[m].kv for m in minority}
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_stale_leader_steps_down_after_partition_heals():
    """A leader isolated in the minority side must step down (stop acting
    as leader / recognize a higher term) once the partition heals and it
    observes the newer term from the majority's leader."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        original_leader = await cluster.wait_for_leader()
        isolated = original_leader.node_id
        others = [nid for nid in cluster.node_ids if nid != isolated]
        for other in others:
            cluster.partitions.cut(isolated, other)

        # Majority (the 4 remaining nodes) should elect a new leader.
        new_leader = await cluster.wait_for_leader(among=others, timeout=5.0)
        assert new_leader is not None
        assert new_leader.node.current_term > original_leader.node.current_term

        cluster.partitions.heal_all()

        async def isolated_not_leader():
            return cluster.servers[isolated].node.role.value != "leader"

        ok = await cluster.wait_until(lambda: cluster.servers[isolated].node.role.value != "leader", timeout=5.0)
        assert ok, "formerly-isolated leader never stepped down"
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_repeated_random_partitions_never_produce_dual_leaders():
    """Fuzz-ish test: repeatedly cut and heal random links while issuing
    client writes, and continuously assert that at most one leader exists
    per term across the whole cluster."""
    import random
    cluster = Cluster(5)
    await cluster.start()
    try:
        await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)
        violations = []

        async def watcher():
            for _ in range(40):
                terms_seen = {}
                for s in cluster.servers.values():
                    if s.node.role.value == "leader":
                        terms_seen.setdefault(s.node.current_term, []).append(s.node_id)
                for term, ids in terms_seen.items():
                    if len(ids) > 1:
                        violations.append((term, ids))
                await asyncio.sleep(0.05)

        async def chaos():
            for _ in range(6):
                a, b = random.sample(cluster.node_ids, 2)
                cluster.partitions.cut(a, b)
                await asyncio.sleep(0.15)
                cluster.partitions.heal(a, b)
                await asyncio.sleep(0.1)

        async def writer():
            for i in range(10):
                await client.set(f"chaos_{i}", i)
                await asyncio.sleep(0.05)

        await asyncio.gather(watcher(), chaos(), writer())
        assert violations == [], f"dual leadership observed: {violations}"
    finally:
        await cluster.stop()
