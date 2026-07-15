"""
RaftNode: implementation of the core Raft consensus state machine.

Covers:
  * Leader election (RequestVote RPC, randomized election timeouts,
    per-term single-vote safety, up-to-date-log check).
  * Log replication (AppendEntries RPC, consistency check + fast
    backtracking, commit-index advancement via majority match_index).
  * Safety: leaders never overwrite committed entries; a leader only
    commits entries from its own term (Raft's "Leader Completeness" fix);
    higher terms always win and cause immediate step-down (this is what
    prevents split-brain: two leaders can never coexist in the same term,
    and a stale leader from a healed partition steps down as soon as it
    observes a higher term).
  * Log compaction: periodic snapshotting of the state machine + log
    truncation, with an InstallSnapshot RPC for followers that have
    fallen too far behind to catch up via normal AppendEntries.
"""
import asyncio
import enum
import logging
import random
import time
from typing import Dict, Optional

from raft.log import RaftLog
from raft.messages import LogEntry
from raft.state_machine import KVStateMachine

logger = logging.getLogger("raft.node")


class Role(enum.Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class RaftNode:
    # Election timeouts are randomized within this window on every reset,
    # which is what prevents split votes from recurring indefinitely.
    ELECTION_TIMEOUT_MIN = 0.45
    ELECTION_TIMEOUT_MAX = 0.90
    HEARTBEAT_INTERVAL = 0.10
    SNAPSHOT_THRESHOLD = 50  # compact the log once it grows past this many entries

    def __init__(self, node_id: str, peer_ids, transport, apply_hook=None):
        self.node_id = node_id
        self.peer_ids = list(peer_ids)  # ids of *other* nodes in the cluster
        self.transport = transport
        self.transport.set_dispatch_handler(self._dispatch)

        # --- persistent state (would be fsync'd to disk in production) ---
        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.log = RaftLog()

        # --- volatile state ---
        self.role = Role.FOLLOWER
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id: Optional[str] = None

        # --- leader-only volatile state (reset on election) ---
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}

        self.state_machine = KVStateMachine()
        self.apply_hook = apply_hook  # optional callback(node_id, index, command, result)

        self._election_deadline = 0.0
        self._tasks = []
        self._running = False
        self._lock = asyncio.Lock()
        self._pending_client_futures: Dict[int, asyncio.Future] = {}

        # Simple metrics useful for tests / observability.
        self.election_count = 0
        self.became_leader_count = 0

    # =====================================================================
    # Lifecycle
    # =====================================================================
    async def start(self):
        self._running = True
        await self.transport.start()
        self._reset_election_deadline()
        self._tasks.append(asyncio.create_task(self._election_timer_loop()))

    async def stop(self):
        self._running = False
        for t in self._tasks:
            t.cancel()
        self._tasks = []
        await self.transport.stop()

    def _reset_election_deadline(self):
        timeout = random.uniform(self.ELECTION_TIMEOUT_MIN, self.ELECTION_TIMEOUT_MAX)
        self._election_deadline = time.monotonic() + timeout

    # =====================================================================
    # RPC dispatch (inbound)
    # =====================================================================
    async def _dispatch(self, msg: dict) -> dict:
        msg_type = msg.get("type")
        payload = msg.get("payload", {})
        if msg_type == "RequestVote":
            return await self.handle_request_vote(payload)
        elif msg_type == "AppendEntries":
            return await self.handle_append_entries(payload)
        elif msg_type == "InstallSnapshot":
            return await self.handle_install_snapshot(payload)
        elif msg_type == "ClientCommand":
            return await self.handle_client_command(payload)
        return {"error": f"unknown message type {msg_type!r}"}

    # =====================================================================
    # Term / role transitions
    # =====================================================================
    async def _become_follower(self, term: int, leader_id: Optional[str] = None):
        stepping_down = self.role == Role.LEADER
        self.current_term = term
        self.role = Role.FOLLOWER
        self.voted_for = None
        if leader_id is not None:
            self.leader_id = leader_id
        self._reset_election_deadline()
        if stepping_down:
            logger.info("[%s] stepping down from LEADER (saw term %d)", self.node_id, term)
            self._fail_pending_client_futures("not leader anymore")

    def _fail_pending_client_futures(self, reason: str):
        for fut in self._pending_client_futures.values():
            if not fut.done():
                fut.set_result({"success": False, "error": reason, "leader_hint": self.leader_id})
        self._pending_client_futures.clear()

    # =====================================================================
    # Election timer
    # =====================================================================
    async def _election_timer_loop(self):
        try:
            while self._running:
                await asyncio.sleep(0.02)
                if self.role == Role.LEADER:
                    continue
                if time.monotonic() >= self._election_deadline:
                    await self._start_election()
        except asyncio.CancelledError:
            pass

    async def _start_election(self):
        async with self._lock:
            self.current_term += 1
            self.role = Role.CANDIDATE
            self.voted_for = self.node_id
            self.election_count += 1
            term_started = self.current_term
            self._reset_election_deadline()

        logger.info("[%s] starting election for term %d", self.node_id, term_started)
        votes = {self.node_id}
        last_index = self.log.last_index()
        last_term = self.log.term_at(last_index)

        async def request_vote(peer):
            resp = await self.transport.send(peer, "RequestVote", {
                "term": term_started,
                "candidate_id": self.node_id,
                "last_log_index": last_index,
                "last_log_term": last_term,
            })
            return peer, resp

        results = await asyncio.gather(*(request_vote(p) for p in self.peer_ids))

        async with self._lock:
            if self.role != Role.CANDIDATE or self.current_term != term_started:
                return  # stale results from a superseded election
            for peer, resp in results:
                if resp is None:
                    continue
                if resp.get("term", 0) > self.current_term:
                    await self._become_follower(resp["term"])
                    return
                if resp.get("vote_granted"):
                    votes.add(peer)

            majority = (len(self.peer_ids) + 1) // 2 + 1
            if len(votes) >= majority and self.role == Role.CANDIDATE:
                await self._become_leader()

    async def _become_leader(self):
        self.role = Role.LEADER
        self.leader_id = self.node_id
        self.became_leader_count += 1
        next_idx = self.log.last_index() + 1
        self.next_index = {p: next_idx for p in self.peer_ids}
        self.match_index = {p: 0 for p in self.peer_ids}
        logger.info("[%s] became LEADER for term %d", self.node_id, self.current_term)

        # Raft safety subtlety (the paper's Figure 8 scenario): a leader can
        # never advance commit_index purely by counting replicas of an
        # entry from an *older* term, even with a full majority matching it.
        # Appending a no-op in the leader's own current term, and letting it
        # replicate, is what lets previously-uncommitted-but-replicated
        # entries from earlier terms become safely committed as a side
        # effect once this no-op itself is committed.
        self.log.append_command(self.current_term, {"op": "NOOP"})

        self._tasks.append(asyncio.create_task(self._leader_loop()))

    # =====================================================================
    # Leader duties: heartbeats + log replication
    # =====================================================================
    async def _leader_loop(self):
        try:
            while self._running and self.role == Role.LEADER:
                await self._replicate_to_all()
                await asyncio.sleep(self.HEARTBEAT_INTERVAL)
        except asyncio.CancelledError:
            pass

    async def _replicate_to_all(self):
        term_at_start = self.current_term
        await asyncio.gather(*(self._replicate_to_peer(p, term_at_start) for p in self.peer_ids))
        if self.role == Role.LEADER and self.current_term == term_at_start:
            await self._advance_commit_index()
            await self._apply_committed()

    async def _replicate_to_peer(self, peer: str, term_at_start: int):
        next_idx = self.next_index.get(peer, self.log.last_index() + 1)

        # Follower needs entries older than what our log still retains ->
        # it must first be caught up via a snapshot.
        if next_idx <= self.log.last_included_index:
            await self._send_snapshot(peer, term_at_start)
            return

        prev_index = next_idx - 1
        prev_term = self.log.term_at(prev_index)
        entries = [e.to_dict() for e in self.log.entries_from(next_idx)]

        resp = await self.transport.send(peer, "AppendEntries", {
            "term": term_at_start,
            "leader_id": self.node_id,
            "prev_log_index": prev_index,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
        })
        if resp is None:
            return  # peer unreachable / partitioned this round

        async with self._lock:
            if resp.get("term", 0) > self.current_term:
                await self._become_follower(resp["term"])
                return
            if self.role != Role.LEADER or self.current_term != term_at_start:
                return
            if resp.get("success"):
                self.match_index[peer] = prev_index + len(entries)
                self.next_index[peer] = self.match_index[peer] + 1
            else:
                # Fast backtrack using the follower's conflict hint instead of
                # decrementing by one, so divergent logs converge quickly.
                conflict_index = resp.get("conflict_index", -1)
                if conflict_index >= 0:
                    self.next_index[peer] = max(1, conflict_index)
                else:
                    self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)

    async def _advance_commit_index(self):
        if self.role != Role.LEADER:
            return
        last = self.log.last_index()
        for n in range(last, self.commit_index, -1):
            # Raft safety rule: a leader may only advance commit_index to an
            # entry from its *current* term (older-term entries are committed
            # only as a side effect of this rule, never directly).
            if self.log.term_at(n) != self.current_term:
                continue
            count = 1  # count self
            for p in self.peer_ids:
                if self.match_index.get(p, 0) >= n:
                    count += 1
            majority = (len(self.peer_ids) + 1) // 2 + 1
            if count >= majority:
                self.commit_index = n
                break

    # =====================================================================
    # Applying committed entries to the state machine
    # =====================================================================
    async def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log.entry_at(self.last_applied)
            if entry is None:
                continue
            result = self.state_machine.apply(entry.command)
            if self.apply_hook:
                self.apply_hook(self.node_id, self.last_applied, entry.command, result)
            fut = self._pending_client_futures.pop(entry.index, None)
            if fut and not fut.done():
                fut.set_result({"success": True, "result": result})
        await self._maybe_snapshot()

    async def _maybe_snapshot(self):
        # Compact once the physically stored, already-applied portion of the
        # log exceeds the threshold.
        applied_count = self.last_applied - self.log.last_included_index
        if applied_count >= self.SNAPSHOT_THRESHOLD:
            snap_index = self.last_applied
            snap_term = self.log.term_at(snap_index)
            self.log.discard_through(snap_index, snap_term)
            logger.info("[%s] compacted log through index %d", self.node_id, snap_index)

    # =====================================================================
    # RequestVote RPC handler
    # =====================================================================
    async def handle_request_vote(self, args: dict) -> dict:
        async with self._lock:
            term = args["term"]
            if term > self.current_term:
                await self._become_follower(term)

            grant = False
            if term == self.current_term and self.voted_for in (None, args["candidate_id"]):
                # Up-to-date log check (Raft's election restriction): a
                # candidate can only get votes if its log is at least as
                # up-to-date as the voter's, which guarantees the elected
                # leader holds every previously committed entry.
                candidate_ok = (
                    args["last_log_term"] > self.log.last_term()
                    or (args["last_log_term"] == self.log.last_term()
                        and args["last_log_index"] >= self.log.last_index())
                )
                if candidate_ok:
                    self.voted_for = args["candidate_id"]
                    grant = True
                    self._reset_election_deadline()

            return {"term": self.current_term, "vote_granted": grant}

    # =====================================================================
    # AppendEntries RPC handler
    # =====================================================================
    async def handle_append_entries(self, args: dict) -> dict:
        async with self._lock:
            term = args["term"]
            if term < self.current_term:
                return {"term": self.current_term, "success": False}

            if term >= self.current_term:
                await self._become_follower(term, leader_id=args["leader_id"])
            self._reset_election_deadline()
            self.leader_id = args["leader_id"]

            prev_index = args["prev_log_index"]
            prev_term = args["prev_log_term"]

            if prev_index > 0:
                if not self.log.has_entry(prev_index):
                    # We're missing entries entirely -> ask leader to back up
                    # to the end of what we actually have.
                    return {"term": self.current_term, "success": False,
                            "conflict_index": self.log.last_index() + 1, "conflict_term": -1}
                actual_term = self.log.term_at(prev_index)
                if actual_term != prev_term:
                    # Conflicting entry: report the first index of that
                    # conflicting term so the leader can skip the whole term
                    # in one round trip (fast backtracking).
                    conflict_term = actual_term
                    idx = prev_index
                    while idx > self.log.last_included_index + 1 and self.log.term_at(idx - 1) == conflict_term:
                        idx -= 1
                    return {"term": self.current_term, "success": False,
                            "conflict_index": idx, "conflict_term": conflict_term}

            insert_index = prev_index + 1
            for entry_dict in args["entries"]:
                entry = LogEntry.from_dict(entry_dict)
                existing = self.log.entry_at(insert_index)
                if existing is not None and existing.term != entry.term:
                    self.log.truncate_after(insert_index - 1)
                    existing = None
                if existing is None:
                    self.log.append(entry)
                insert_index += 1

            if args["leader_commit"] > self.commit_index:
                self.commit_index = min(args["leader_commit"], self.log.last_index())
            await self._apply_committed()

            return {"term": self.current_term, "success": True,
                    "match_index": prev_index + len(args["entries"])}

    # =====================================================================
    # InstallSnapshot RPC (leader -> lagging follower)
    # =====================================================================
    async def _send_snapshot(self, peer: str, term_at_start: int):
        resp = await self.transport.send(peer, "InstallSnapshot", {
            "term": term_at_start,
            "leader_id": self.node_id,
            "last_included_index": self.log.last_included_index,
            "last_included_term": self.log.last_included_term,
            "state": self.state_machine.snapshot(),
        })
        if resp is None:
            return
        async with self._lock:
            if resp.get("term", 0) > self.current_term:
                await self._become_follower(resp["term"])
                return
            if resp.get("success") and self.role == Role.LEADER and self.current_term == term_at_start:
                self.match_index[peer] = self.log.last_included_index
                self.next_index[peer] = self.log.last_included_index + 1

    async def handle_install_snapshot(self, args: dict) -> dict:
        async with self._lock:
            term = args["term"]
            if term < self.current_term:
                return {"term": self.current_term, "success": False}
            if term >= self.current_term:
                await self._become_follower(term, leader_id=args["leader_id"])
            self._reset_election_deadline()

            self.state_machine.restore(args["state"])
            self.log.discard_through(args["last_included_index"], args["last_included_term"])
            self.commit_index = max(self.commit_index, args["last_included_index"])
            self.last_applied = max(self.last_applied, args["last_included_index"])
            logger.info("[%s] installed snapshot through index %d", self.node_id, args["last_included_index"])
            return {"term": self.current_term, "success": True}

    # =====================================================================
    # Client command handling (only the leader services these)
    # =====================================================================
    async def handle_client_command(self, args: dict) -> dict:
        async with self._lock:
            if self.role != Role.LEADER:
                return {"success": False, "error": "not leader", "leader_hint": self.leader_id}

            command = args["command"]
            # Reads are routed through the log too (rather than served from
            # local state), so a partitioned-away former leader can never
            # return stale data to a client -- it simply can't commit.
            entry = self.log.append_command(self.current_term, command)
            fut = asyncio.get_event_loop().create_future()
            self._pending_client_futures[entry.index] = fut

        try:
            result = await asyncio.wait_for(fut, timeout=3.0)
            return result
        except asyncio.TimeoutError:
            return {"success": False, "error": "commit timeout", "leader_hint": self.leader_id}
