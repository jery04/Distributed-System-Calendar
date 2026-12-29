"""In-memory Raft log with an optional snapshot base."""

from typing import Iterable, List, Optional  # Imports Iterable, List, Optional from typing for implementation support

from .messages import LogEntry  # Imports LogEntry from messages for implementation support


class RaftLog:
    """Ordered Raft log."""

    # 0. Define a supporting implementation
    def __init__(
        self,
        entries: Optional[Iterable[LogEntry]] = None,
        snapshot_index: int = 0,
        snapshot_term: int = 0,
    ) -> None:
        """Initialize the instance and its required state."""
        # 0. Apply conditional handling
        if snapshot_index < 0 or snapshot_term < 0:
            raise ValueError("raft: snapshot index and term must be non-negative")
        # 1. Update or initialize state
        self.snapshot_index = snapshot_index
        # 2. Update or initialize state
        self.snapshot_term = snapshot_term
        # 3. Update or initialize typed state
        self._entries: List[LogEntry] = list(entries or [])
        # 4. Execute the operation
        self._validate_contiguous()

    # 1. Define a supporting implementation
    def _validate_contiguous(self) -> None:
        """Validate contiguous."""
        # 0. Update or initialize state
        expected = self.snapshot_index + 1
        # 1. Iterate through the items
        for entry in self._entries:
            if entry.index != expected:
                raise ValueError("raft: log entries must be contiguous")
            expected += 1

    @property
    # 2. Define a supporting implementation
    def entries(self) -> List[LogEntry]:
        """Return a copy of the stored entries."""
        # 0. Return the prepared result
        return list(self._entries)

    @property
    # 3. Define a supporting implementation
    def last_index(self) -> int:
        """Return the index of the last stored log entry."""
        # 0. Return the prepared result
        return self._entries[-1].index if self._entries else self.snapshot_index

    @property
    # 4. Define a supporting implementation
    def last_term(self) -> int:
        """Return the term of the last stored log entry."""
        # 0. Return the prepared result
        return self._entries[-1].term if self._entries else self.snapshot_term

    # 5. Define a supporting implementation
    def term_at(self, index: int) -> int:
        """Return the term of ``index``; raise if it is outside the log."""
        # 0. Apply conditional handling
        if index == self.snapshot_index:
            return self.snapshot_term
        # 1. Update or initialize state
        entry = self.entry(index)
        # 2. Apply conditional handling
        if entry is None:
            raise IndexError(f"raft: no entry at index {index}")
        # 3. Return the prepared result
        return entry.term

    # 6. Define a supporting implementation
    def entry(self, index: int) -> Optional[LogEntry]:
        """Return the entry at ``index`` or ``None`` if it is not stored."""
        # 0. Update or initialize state
        offset = index - self.snapshot_index - 1
        # 1. Apply conditional handling
        if offset < 0 or offset >= len(self._entries):
            return None
        # 2. Return the prepared result
        return self._entries[offset]

    # 7. Define a supporting implementation
    def append(self, entry: LogEntry) -> None:
        """Append a single entry; indexes must be consecutive."""
        # 0. Apply conditional handling
        if entry.index != self.last_index + 1:
            raise ValueError("raft: entries must be appended in order")
        # 1. Execute the operation
        self._entries.append(entry)

    # 8. Define a supporting implementation
    def append_entries(
        self,
        prev_log_index: int,
        prev_log_term: int,
        entries: Iterable[LogEntry],
    ) -> bool:
        """Replicate ``entries`` after ``prev_log_index``."""
        # 0. Apply conditional handling
        if prev_log_index < self.snapshot_index:
            return False
        # 1. Apply conditional handling
        if prev_log_index > self.last_index:
            return False
        # 2. Apply conditional handling
        if self.term_at(prev_log_index) != prev_log_term:
            return False

        # 3. Iterate through the items
        for entry in entries:
            if entry.index <= prev_log_index:
                raise ValueError("raft: entry index must follow prev_log_index")
            existing = self.entry(entry.index)
            if existing is not None:
                if existing.term == entry.term:
                    if existing.command != entry.command:
                        return False
                    continue
                self.truncate_from(entry.index)
            if entry.index != self.last_index + 1:
                raise ValueError("raft: gap in replicated entries")
            self._entries.append(entry)
        # 4. Return the prepared result
        return True

    # 9. Define a supporting implementation
    def truncate_from(self, index: int) -> None:
        """Drop every entry with ``index`` or greater."""
        # 0. Apply conditional handling
        if index <= self.snapshot_index:
            raise ValueError("raft: cannot truncate compacted entries")
        # 1. Update or initialize state
        offset = index - self.snapshot_index - 1
        # 2. Remove state that is no longer needed
        del self._entries[offset:]

    # 10. Define a supporting implementation
    def slice(self, start: int, end: Optional[int] = None) -> List[LogEntry]:
        """Return entries with ``start <= index < end`` (``end`` exclusive)."""
        # 0. Apply conditional handling
        if start <= self.snapshot_index:
            raise ValueError("raft: start index is compacted")
        # 1. Update or initialize state
        stop = self.last_index + 1 if end is None else end
        # 2. Return the prepared result
        return [entry for entry in self._entries if start <= entry.index < stop]

    # 11. Define a supporting implementation
    def compact(self, index: int) -> None:
        """Discard entries up to ``index`` after taking a snapshot there."""
        # 0. Apply conditional handling
        if index < self.snapshot_index:
            raise ValueError("raft: cannot compact backwards")
        # 1. Apply conditional handling
        if index > self.last_index:
            raise ValueError("raft: cannot compact beyond last index")
        # 2. Update or initialize state
        self.snapshot_term = self.term_at(index)
        # 3. Update or initialize state
        self.snapshot_index = index
        # 4. Update or initialize state
        self._entries = [entry for entry in self._entries if entry.index > index]
