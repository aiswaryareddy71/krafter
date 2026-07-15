"""
The replicated state machine applied on top of the Raft log: a simple
key-value store. Every node applies the same sequence of committed log
entries in the same order, so every node's `data` dict converges to the
same value (this is the core consistency guarantee Raft provides).
"""
from typing import Any, Dict


class KVStateMachine:
    def __init__(self):
        self.data: Dict[str, Any] = {}

    def apply(self, command: dict) -> dict:
        op = command.get("op")
        if op == "SET":
            self.data[command["key"]] = command["value"]
            return {"ok": True}
        elif op == "DELETE":
            existed = command["key"] in self.data
            self.data.pop(command["key"], None)
            return {"ok": True, "existed": existed}
        elif op == "GET":
            return {"value": self.data.get(command["key"])}
        elif op == "NOOP":
            return {"ok": True}
        else:
            return {"error": f"unknown op {op!r}"}

    def snapshot(self) -> dict:
        return dict(self.data)

    def restore(self, snapshot: dict):
        self.data = dict(snapshot)
