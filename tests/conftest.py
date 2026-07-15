import asyncio
import itertools
import pytest

from raft.server import RaftServer
from raft.transport import PartitionController

_port_counter = itertools.count(20000)


class Cluster:
    """Test harness: spins up N in-process RaftServer instances talking over
    real localhost TCP sockets, with a private PartitionController so tests
    can simulate network partitions without affecting other tests."""

    def __init__(self, n=5):
        self.n = n
        self.partitions = PartitionController()
        self.node_ids = [f"node{i+1}" for i in range(n)]
        self.peers = {nid: ("127.0.0.1", next(_port_counter)) for nid in self.node_ids}
        self.servers = {
            nid: RaftServer(nid, "127.0.0.1", port, self.peers, partition_controller=self.partitions)
            for nid, (host, port) in self.peers.items()
        }

    async def start(self):
        await asyncio.gather(*(s.start() for s in self.servers.values()))

    async def stop(self):
        await asyncio.gather(*(s.stop() for s in self.servers.values()), return_exceptions=True)

    def alive(self):
        return {nid: s for nid, s in self.servers.items()}

    async def wait_for_leader(self, timeout=5.0, among=None):
        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        pool = among if among is not None else self.servers.keys()
        while loop.time() < deadline:
            for nid in pool:
                s = self.servers[nid]
                if s.node.role.value == "leader":
                    return s
            await asyncio.sleep(0.03)
        return None

    async def wait_until(self, predicate, timeout=5.0, interval=0.03):
        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return True
            await asyncio.sleep(interval)
        return predicate()

    def leaders(self):
        return [nid for nid, s in self.servers.items() if s.node.role.value == "leader"]


@pytest.fixture
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()
