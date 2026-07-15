"""
Non-blocking RPC transport layer built on asyncio streams.

Design:
  * Each node runs an asyncio.start_server() listener that accepts inbound
    RPC connections and dispatches them to a per-node handler callback.
  * Outbound RPCs open a short-lived asyncio connection, write one
    newline-delimited JSON frame, read one JSON frame back, and close.
    This keeps the protocol simple while remaining fully non-blocking
    (every socket op is awaited, nothing blocks the event loop).
  * PartitionController lets tests simulate network partitions / dropped
    links between specific node pairs without killing any process, by
    vetoing sends between "cut" pairs.
"""
import asyncio
import json
import logging

logger = logging.getLogger("raft.transport")


class PartitionController:
    """
    Global switchboard used by tests to simulate network partitions.

    `cut(a, b)` severs the link between nodes a and b in both directions.
    `heal(a, b)` restores it. `is_connected(a, b)` is consulted before every
    outbound RPC and every inbound accept.
    """

    def __init__(self):
        self._cut_pairs = set()

    def _key(self, a, b):
        return tuple(sorted((a, b)))

    def cut(self, a: str, b: str):
        self._cut_pairs.add(self._key(a, b))

    def heal(self, a: str, b: str):
        self._cut_pairs.discard(self._key(a, b))

    def heal_all(self):
        self._cut_pairs.clear()

    def is_connected(self, a: str, b: str) -> bool:
        return self._key(a, b) not in self._cut_pairs


# A process-wide default controller. Tests may also construct their own and
# inject it into RaftServer for full isolation between test cases.
default_partition_controller = PartitionController()


class AsyncTCPTransport:
    """
    Handles inbound and outbound RPC traffic for one Raft node over real
    TCP sockets, using non-blocking asyncio I/O throughout.
    """

    def __init__(self, node_id: str, host: str, port: int, peers: dict,
                 partition_controller: PartitionController = None,
                 connect_timeout: float = 1.0, rpc_timeout: float = 1.0):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers  # peer_id -> (host, port)
        self.partitions = partition_controller or default_partition_controller
        self.connect_timeout = connect_timeout
        self.rpc_timeout = rpc_timeout
        self._server = None
        self._dispatch = None  # async callback(msg: dict) -> dict

    def set_dispatch_handler(self, handler):
        """handler(message: dict) -> awaitable[dict] -- called for every
        inbound RPC frame received on this node's listener."""
        self._dispatch = handler

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_connection, self.host, self.port
        )

    async def stop(self):
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None

    async def _handle_connection(self, reader: asyncio.StreamReader,
                                  writer: asyncio.StreamWriter):
        try:
            raw = await reader.readline()
            if not raw:
                return
            msg = json.loads(raw.decode("utf-8"))
            sender = msg.get("sender")

            if sender and not self.partitions.is_connected(self.node_id, sender):
                # Simulated network partition: drop the connection silently,
                # as a real severed link would (connection reset / timeout).
                writer.close()
                return

            if self._dispatch is None:
                response = {"error": "no dispatch handler registered"}
            else:
                response = await self._dispatch(msg)

            writer.write((json.dumps(response) + "\n").encode("utf-8"))
            await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, json.JSONDecodeError):
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def send(self, peer_id: str, msg_type: str, payload: dict) -> dict:
        """
        Send a single RPC to `peer_id` and await its response.
        Returns None on timeout / connection failure / simulated partition,
        so callers can treat unreachable peers uniformly.
        """
        if not self.partitions.is_connected(self.node_id, peer_id):
            return None
        if peer_id not in self.peers:
            return None

        host, port = self.peers[peer_id]
        frame = json.dumps({"type": msg_type, "sender": self.node_id, "payload": payload}) + "\n"

        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=self.connect_timeout
            )
        except (asyncio.TimeoutError, ConnectionRefusedError, OSError):
            return None

        try:
            writer.write(frame.encode("utf-8"))
            await writer.drain()
            raw = await asyncio.wait_for(reader.readline(), timeout=self.rpc_timeout)
            if not raw:
                return None
            return json.loads(raw.decode("utf-8"))
        except (asyncio.TimeoutError, ConnectionResetError, json.JSONDecodeError):
            return None
        finally:
            try:
                writer.close()
            except Exception:
                pass
