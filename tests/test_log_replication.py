import asyncio
import pytest
from tests.conftest import Cluster
from raft.client import RaftClient


@pytest.mark.asyncio
async def test_committed_writes_replicate_to_all_nodes():
    cluster = Cluster(5)
    await cluster.start()
    try:
        await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)

        resp = await client.set("alpha", 1)
        assert resp["success"], resp
        resp = await client.set("beta", 2)
        assert resp["success"], resp

        async def all_converged():
            return all(s.kv.get("alpha") == 1 and s.kv.get("beta") == 2
                       for s in cluster.servers.values())

        ok = await cluster.wait_until(lambda: all(
            s.kv.get("alpha") == 1 and s.kv.get("beta") == 2 for s in cluster.servers.values()
        ))
        assert ok, {nid: s.kv for nid, s in cluster.servers.items()}
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_reads_reflect_prior_committed_writes():
    cluster = Cluster(5)
    await cluster.start()
    try:
        await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)
        await client.set("k", "v1")
        await client.set("k", "v2")
        resp = await client.get("k")
        assert resp["success"]
        assert resp["result"]["value"] == "v2"
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_delete_removes_key_everywhere():
    cluster = Cluster(5)
    await cluster.start()
    try:
        await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)
        await client.set("temp", "x")
        ok = await cluster.wait_until(lambda: all(s.kv.get("temp") == "x" for s in cluster.servers.values()))
        assert ok

        resp = await client.delete("temp")
        assert resp["success"]
        ok = await cluster.wait_until(lambda: all("temp" not in s.kv for s in cluster.servers.values()))
        assert ok
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_writes_survive_leader_crash_mid_stream():
    """Commands committed before a leader crash must still be present after
    a new leader takes over and the client is redirected."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        leader1 = await cluster.wait_for_leader()
        client = RaftClient(cluster.peers)
        for i in range(5):
            resp = await client.set(f"pre{i}", i)
            assert resp["success"]

        await cluster.servers[leader1.node_id].stop()
        remaining = [nid for nid in cluster.node_ids if nid != leader1.node_id]
        leader2 = await cluster.wait_for_leader(among=remaining)
        assert leader2 is not None

        # New writes through the (possibly stale) client should still land,
        # via leader-hint redirection.
        resp = await client.set("post", "ok")
        assert resp["success"], resp

        # "post" committing only guarantees a majority has it; give the
        # remaining slower follower(s) a moment to catch up via heartbeats
        # before asserting full convergence.
        ok = await cluster.wait_until(
            lambda: all(
                all(cluster.servers[nid].kv.get(f"pre{i}") == i for i in range(5))
                and cluster.servers[nid].kv.get("post") == "ok"
                for nid in remaining
            ),
            timeout=3.0,
        )
        assert ok, {nid: cluster.servers[nid].kv for nid in remaining}
    finally:
        await cluster.stop()
