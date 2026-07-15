"""
RaftServer: convenience wrapper that constructs a transport + RaftNode pair
for a given cluster configuration and exposes simple start/stop lifecycle
methods. This is the object tests and the CLI entry point (run_cluster.py)
interact with.
"""
from raft.node import RaftNode
from raft.transport import AsyncTCPTransport, PartitionController


class RaftServer:
    def __init__(self, node_id: str, host: str, port: int, peers: dict,
                 partition_controller: PartitionController = None,
                 apply_hook=None):
        """
        peers: dict of ALL nodes in the cluster, including this one,
               mapping node_id -> (host, port).
        """
        self.node_id = node_id
        self.peers_full = dict(peers)
        peer_ids = [pid for pid in peers if pid != node_id]

        self.transport = AsyncTCPTransport(
            node_id=node_id, host=host, port=port,
            peers={pid: addr for pid, addr in peers.items() if pid != node_id},
            partition_controller=partition_controller,
        )
        self.node = RaftNode(node_id, peer_ids, self.transport, apply_hook=apply_hook)

    async def start(self):
        await self.node.start()

    async def stop(self):
        await self.node.stop()

    @property
    def role(self):
        return self.node.role

    @property
    def kv(self):
        return self.node.state_machine.data
