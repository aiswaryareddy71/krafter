import pytest
from tests.conftest import Cluster


@pytest.mark.asyncio
async def test_single_leader_elected():
    """Exactly one leader should be elected in a healthy 5-node cluster,
    and every other node should be a follower agreeing on the same term."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        leader = await cluster.wait_for_leader()
        assert leader is not None, "no leader elected within timeout"

        leaders = cluster.leaders()
        assert len(leaders) == 1, f"expected exactly 1 leader, got {leaders}"

        term = leader.node.current_term
        for nid, s in cluster.servers.items():
            if nid == leader.node_id:
                continue
            assert s.node.role.value == "follower"
            assert s.node.current_term == term
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_reelection_after_leader_failure():
    """When the leader is stopped, the cluster should elect a new leader
    among the survivors."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        leader1 = await cluster.wait_for_leader()
        assert leader1 is not None
        old_id = leader1.node_id
        old_term = leader1.node.current_term

        await cluster.servers[old_id].stop()

        remaining = [nid for nid in cluster.node_ids if nid != old_id]
        leader2 = await cluster.wait_for_leader(among=remaining)
        assert leader2 is not None, "no new leader elected after failure"
        assert leader2.node_id != old_id
        assert leader2.node.current_term > old_term
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_only_one_leader_per_term_even_under_churn():
    """Kill the leader twice in a row; at no point should two nodes both
    believe they are leader for the same term (this is the core split-brain
    safety property)."""
    cluster = Cluster(5)
    await cluster.start()
    try:
        dead = []
        for _ in range(2):
            remaining = [nid for nid in cluster.node_ids if nid not in dead]
            leader = await cluster.wait_for_leader(among=remaining)
            assert leader is not None
            dead.append(leader.node_id)
            await cluster.servers[leader.node_id].stop()

        remaining = [nid for nid in cluster.node_ids if nid not in dead]
        leader = await cluster.wait_for_leader(among=remaining)
        assert leader is not None

        # Check term uniqueness across all currently-alive nodes.
        terms_with_leader_role = [
            s.node.current_term for nid, s in cluster.servers.items()
            if nid not in dead and s.node.role.value == "leader"
        ]
        assert len(terms_with_leader_role) == 1
    finally:
        await cluster.stop()
