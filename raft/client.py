"""
RaftClient: a small helper clients use to talk to the cluster without
needing to know which node is currently the leader. It tries a node, and
if that node isn't the leader, follows the `leader_hint` it returns (or
falls back to trying every known node) until a request commits.
"""
import asyncio
import itertools
import json


class RaftClient:
    def __init__(self, peers: dict, client_id: str = "client-1", request_timeout: float = 1.0):
        self.peers = dict(peers)  # node_id -> (host, port)
        self.client_id = client_id
        self._req_counter = itertools.count(1)
        self.request_timeout = request_timeout
        self._last_known_leader = next(iter(self.peers))

    async def _send_to(self, node_id: str, command: dict):
        host, port = self.peers[node_id]
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=self.request_timeout
            )
        except (asyncio.TimeoutError, ConnectionRefusedError, OSError):
            return None
        try:
            frame = json.dumps({
                "type": "ClientCommand",
                "sender": self.client_id,
                "payload": {
                    "command": command,
                    "client_id": self.client_id,
                    "request_id": next(self._req_counter),
                },
            }) + "\n"
            writer.write(frame.encode("utf-8"))
            await writer.drain()
            raw = await asyncio.wait_for(reader.readline(), timeout=self.request_timeout)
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

    async def command(self, command: dict, max_attempts: int = 10):
        """Send a command, following leader redirects until it commits or
        attempts are exhausted."""
        candidate = self._last_known_leader
        tried_all_fallback = list(self.peers.keys())
        for attempt in range(max_attempts):
            if candidate not in self.peers:
                candidate = tried_all_fallback[attempt % len(tried_all_fallback)]
            resp = await self._send_to(candidate, command)
            if resp is not None and resp.get("success"):
                self._last_known_leader = candidate
                return resp
            if resp is not None and resp.get("leader_hint") and resp["leader_hint"] in self.peers:
                candidate = resp["leader_hint"]
                continue
            # Unreachable or unknown leader: cycle through all known nodes.
            candidate = tried_all_fallback[attempt % len(tried_all_fallback)]
            await asyncio.sleep(0.05)
        return {"success": False, "error": "exceeded max attempts contacting cluster"}

    async def set(self, key, value):
        return await self.command({"op": "SET", "key": key, "value": value})

    async def get(self, key):
        return await self.command({"op": "GET", "key": key})

    async def delete(self, key):
        return await self.command({"op": "DELETE", "key": key})
