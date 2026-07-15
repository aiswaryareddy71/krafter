"""
RaftLog: an append-only log with 1-based indices, aware of a possible
snapshot prefix (log compaction). Indices <= last_included_index are not
physically stored; they live only in the snapshot.
"""
from typing import List, Optional
from raft.messages import LogEntry


class RaftLog:
    def __init__(self):
        self._entries: List[LogEntry] = []  # physically stored entries only
        self.last_included_index = 0
        self.last_included_term = 0

    # -- indexing helpers -----------------------------------------------
    def _phys(self, index: int) -> int:
        """Translate a global log index to a position in self._entries."""
        return index - self.last_included_index - 1

    def last_index(self) -> int:
        if self._entries:
            return self._entries[-1].index
        return self.last_included_index

    def last_term(self) -> int:
        if self._entries:
            return self._entries[-1].term
        return self.last_included_term

    def term_at(self, index: int) -> int:
        if index == self.last_included_index:
            return self.last_included_term
        if index < self.last_included_index:
            return -1  # unknown, compacted away
        pos = self._phys(index)
        if 0 <= pos < len(self._entries):
            return self._entries[pos].term
        return -1

    def entry_at(self, index: int) -> Optional[LogEntry]:
        pos = self._phys(index)
        if 0 <= pos < len(self._entries):
            return self._entries[pos]
        return None

    def has_entry(self, index: int) -> bool:
        return self.entry_at(index) is not None or index == self.last_included_index

    # -- mutation ----------------------------------------------------------
    def append(self, entry: LogEntry):
        self._entries.append(entry)

    def append_command(self, term: int, command: dict) -> LogEntry:
        entry = LogEntry(term=term, index=self.last_index() + 1, command=command)
        self._entries.append(entry)
        return entry

    def truncate_after(self, index: int):
        """Remove all entries with log index > `index`."""
        pos = self._phys(index) + 1
        if pos < 0:
            pos = 0
        self._entries = self._entries[:pos]

    def entries_from(self, index: int) -> List[LogEntry]:
        """Return all entries with log index >= index."""
        pos = self._phys(index)
        pos = max(pos, 0)
        return self._entries[pos:]

    def discard_through(self, last_included_index: int, last_included_term: int):
        """Drop entries covered by a new snapshot (log compaction)."""
        pos = self._phys(last_included_index) + 1
        pos = max(pos, 0)
        self._entries = self._entries[pos:]
        self.last_included_index = last_included_index
        self.last_included_term = last_included_term

    def __len__(self):
        return self.last_index()
