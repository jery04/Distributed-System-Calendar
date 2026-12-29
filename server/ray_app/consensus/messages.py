"""Raft message types exchanged between coordinator replicas."""

from dataclasses import dataclass, field  # Imports dataclass, field from dataclasses for implementation support
from typing import Any, Dict, List  # Imports Any, Dict, List from typing for implementation support


@dataclass(frozen=True)
class LogEntry:
    """A command stored in the replicated log."""

    # 0. Update or initialize typed state
    index: int
    # 1. Update or initialize typed state
    term: int
    # 2. Update or initialize typed state
    command: Dict[str, Any]


@dataclass(frozen=True)
class PreVote:
    """Candidate asks whether peers would vote in a prospective term."""

    # 0. Update or initialize typed state
    prospective_term: int
    # 1. Update or initialize typed state
    candidate_id: str
    # 2. Update or initialize typed state
    last_log_index: int
    # 3. Update or initialize typed state
    last_log_term: int


@dataclass(frozen=True)
class PreVoteResponse:
    """Reply to :class:`PreVote`."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    vote_granted: bool


@dataclass(frozen=True)
class RequestVote:
    """Candidate asks a peer for its vote in ``term``."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    candidate_id: str
    # 2. Update or initialize typed state
    last_log_index: int
    # 3. Update or initialize typed state
    last_log_term: int


@dataclass(frozen=True)
class RequestVoteResponse:
    """Reply to :class:`RequestVote`."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    vote_granted: bool


@dataclass(frozen=True)
class AppendEntries:
    """Leader replicates entries and acts as a heartbeat when empty."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    leader_id: str
    # 2. Update or initialize typed state
    prev_log_index: int
    # 3. Update or initialize typed state
    prev_log_term: int
    # 4. Update or initialize typed state
    entries: List[LogEntry] = field(default_factory=list)
    # 5. Update or initialize typed state
    leader_commit: int = 0


@dataclass(frozen=True)
class AppendEntriesResponse:
    """Reply to :class:`AppendEntries`."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    success: bool
    # 2. Update or initialize typed state
    match_index: int = 0
    # 3. Update or initialize typed state
    conflict_index: int = 0


@dataclass(frozen=True)
class InstallSnapshot:
    """Leader sends a compacted state to a lagging follower."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    leader_id: str
    # 2. Update or initialize typed state
    last_included_index: int
    # 3. Update or initialize typed state
    last_included_term: int
    # 4. Update or initialize typed state
    data: bytes


@dataclass(frozen=True)
class InstallSnapshotResponse:
    """Reply to :class:`InstallSnapshot`."""

    # 0. Update or initialize typed state
    term: int
    # 1. Update or initialize typed state
    success: bool
