"""
Wire-format message definitions for the Raft RPC layer.

All messages are plain dictionaries so they can be trivially serialized to
JSON and sent as newline-delimited frames over asyncio streams. Dataclasses
are used internally for type-safety and are converted to/from dicts at the
transport boundary.
"""
from dataclasses import dataclass, field, asdict
from typing import Any, List, Optional, Dict


@dataclass
class LogEntry:
    term: int
    index: int
    command: Dict[str, Any]

    def to_dict(self):
        return asdict(self)

    @staticmethod
    def from_dict(d):
        return LogEntry(term=d["term"], index=d["index"], command=d["command"])


# ---------------------------------------------------------------------------
# RequestVote RPC (leader election)
# ---------------------------------------------------------------------------
@dataclass
class RequestVoteArgs:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteResult:
    term: int
    vote_granted: bool


# ---------------------------------------------------------------------------
# AppendEntries RPC (log replication + heartbeat)
# ---------------------------------------------------------------------------
@dataclass
class AppendEntriesArgs:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[dict]
    leader_commit: int


@dataclass
class AppendEntriesResult:
    term: int
    success: bool
    match_index: int = 0
    # Fast log-backtracking hints (see raft/node.py::_handle_append_entries)
    conflict_index: int = -1
    conflict_term: int = -1


# ---------------------------------------------------------------------------
# InstallSnapshot RPC (log compaction for far-behind followers)
# ---------------------------------------------------------------------------
@dataclass
class InstallSnapshotArgs:
    term: int
    leader_id: str
    last_included_index: int
    last_included_term: int
    state: dict


@dataclass
class InstallSnapshotResult:
    term: int
    success: bool


# ---------------------------------------------------------------------------
# Client <-> cluster RPC
# ---------------------------------------------------------------------------
@dataclass
class ClientCommandArgs:
    command: dict  # {"op": "GET"|"SET"|"DELETE", "key": ..., "value": ...}
    client_id: str
    request_id: int


@dataclass
class ClientCommandResult:
    success: bool
    result: Any = None
    leader_hint: Optional[str] = None
    error: Optional[str] = None
