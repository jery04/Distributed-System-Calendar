"""Single-node Raft state machine: pre-vote, elections and heartbeats."""

import random  # Imports random for implementation support
from dataclasses import dataclass  # Imports dataclass from dataclasses for implementation support
from enum import Enum  # Imports Enum from enum for implementation support
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple  # Imports Any, Callable, Dict, Iterable, List, Optional, Set, Tuple from typing for implementation support

from ..logging_config import get_logger  # Imports get_logger from logging_config for implementation support
from .clock import Clock, RealClock  # Imports Clock, RealClock from clock for implementation support
from .log import RaftLog  # Imports RaftLog from log for implementation support
from .messages import (  # Imports AppendEntries, AppendEntriesResponse, InstallSnapshot, InstallSnapshotResponse, LogEntry, PreVote, PreVoteResponse, RequestVote, RequestVoteResponse from messages for implementation support
    AppendEntries,
    AppendEntriesResponse,
    InstallSnapshot,
    InstallSnapshotResponse,
    LogEntry,
    PreVote,
    PreVoteResponse,
    RequestVote,
    RequestVoteResponse,
)
from .storage import Storage  # Imports Storage from storage for implementation support
from .transport import TransportError  # Imports TransportError from transport for implementation support

DEFAULT_SNAPSHOT_THRESHOLD = 1000
_INTERNAL_NOOP = {"_raft_internal": "noop"}


class Role(str, Enum):
    """Raft role of a replica."""

    # 0. Update or initialize state
    FOLLOWER = "follower"
    # 1. Update or initialize state
    PRE_CANDIDATE = "pre_candidate"
    # 2. Update or initialize state
    CANDIDATE = "candidate"
    # 3. Update or initialize state
    LEADER = "leader"


def _msg_id(command: Any) -> str:
    """Return the command ``msg_id`` for logs, or ``"-"`` when absent."""
    # 0. Apply conditional handling
    if isinstance(command, dict):
        value = command.get("msg_id")
        if value is not None:
            return str(value)
    # 1. Return the prepared result
    return "-"


class NotLeaderError(Exception):
    """Raised when a client command is sent to a non-leader replica."""

    # 0. Define a supporting implementation
    def __init__(self, leader_id: Optional[str] = None) -> None:
        """Initialize the node with its peers, transport, state machine, and timers."""
        # 0. Update or initialize state
        self.leader_id = leader_id
        # 1. Execute the operation
        super().__init__("raft: not the leader")


@dataclass(frozen=True)
class Outbound:
    """One Raft message that the caller must deliver on the node's behalf."""

    # 0. Update or initialize typed state
    peer: str
    # 1. Update or initialize typed state
    message: Any
    # 2. Update or initialize typed state
    kind: str


class RaftNode:
    """Raft replica with elections, replication, commit, apply and snapshots."""

    # 0. Define a supporting implementation
    def __init__(
        self,
        node_id: str,
        peers: Iterable[str],
        transport: Any,
        clock: Optional[Clock] = None,
        election_timeout: Tuple[float, float] = (0.15, 0.3),
        heartbeat_interval: float = 0.05,
        random_source: Optional[random.Random] = None,
        apply_command: Optional[Callable[[Dict[str, Any]], Any]] = None,
        storage: Optional[Storage] = None,
        snapshot_provider: Optional[Callable[[], bytes]] = None,
        snapshot_restorer: Optional[Callable[[bytes], None]] = None,
        snapshot_threshold: int = DEFAULT_SNAPSHOT_THRESHOLD,
    ) -> None:
        """Initialize the instance and its required state."""
        # 0. Apply conditional handling
        if (
            not isinstance(snapshot_threshold, int)
            or isinstance(snapshot_threshold, bool)
            or snapshot_threshold < 1
        ):
            raise ValueError("raft: snapshot threshold must be a positive integer")
        # 1. Update or initialize state
        self.node_id = node_id
        # 2. Update or initialize state
        self.peers = [peer for peer in peers if peer != node_id]
        # 3. Update or initialize state
        self.transport = transport
        # 4. Update or initialize state
        self.clock = clock or RealClock()
        # 5. Update or initialize state
        self.storage = storage
        # 6. Update or initialize state
        self._snapshot_provider = snapshot_provider
        # 7. Update or initialize state
        self._snapshot_restorer = snapshot_restorer
        # 8. Update or initialize state
        self._snapshot_threshold = snapshot_threshold
        # 9. Update or initialize typed state
        self._snapshot_data: Optional[bytes] = None
        # 10. Update or initialize state
        self.log = RaftLog()
        # 11. Update or initialize state
        self.role = Role.FOLLOWER
        # 12. Update or initialize state
        self.current_term = 0
        # 13. Update or initialize typed state
        self.voted_for: Optional[str] = None
        # 14. Apply conditional handling
        if storage is not None:
            meta = storage.load_meta()
            self.current_term = int(meta.get("current_term", 0))
            self.voted_for = meta.get("voted_for")
            self.log = RaftLog(
                storage.load_log(),
                snapshot_index=int(meta.get("snapshot_index", 0)),
                snapshot_term=int(meta.get("snapshot_term", 0)),
            )
        # 15. Update or initialize typed state
        self.leader_id: Optional[str] = None
        # 16. Update or initialize state
        self.commit_index = 0
        # 17. Update or initialize state
        self.last_applied = 0
        # 18. Update or initialize state
        self._apply_command = apply_command or (lambda command: None)
        # 19. Update or initialize typed state
        self._results: Dict[int, Any] = {}
        # 20. Update or initialize state
        self._election_timeout = election_timeout
        # 21. Update or initialize state
        self._heartbeat_interval = heartbeat_interval
        # 22. Update or initialize state
        self._minimum_election_timeout = min(election_timeout)
        # 23. Update or initialize state
        self._random = random_source or random.Random()
        # 24. Update or initialize typed state
        self._votes: Set[str] = set()
        # 25. Update or initialize typed state
        self._pre_votes: Set[str] = set()
        # 26. Update or initialize typed state
        self._pre_vote_term: Optional[int] = None
        # 27. Update or initialize typed state
        self._next_index: Dict[str, int] = {}
        # 28. Update or initialize typed state
        self._match_index: Dict[str, int] = {}
        # 29. Update or initialize typed state
        self._peer_acks: Dict[str, float] = {}
        # 30. Update or initialize state
        self._election_deadline = 0.0
        # 31. Update or initialize state
        self._heartbeat_deadline = 0.0
        # 32. Update or initialize typed state
        self._last_leader_contact: Optional[float] = None
        # 33. Update or initialize state
        self._defer_sends = False
        # 34. Update or initialize typed state
        self._outbound: List[Outbound] = []
        # 35. Update or initialize state
        self.logger = get_logger("raft.node")
        # 36. Execute the operation
        self._reset_election_deadline()
        # 37. Apply conditional handling
        if storage is not None:
            self._restore_stored_snapshot()

    # 1. Define a supporting implementation
    def _restore_stored_snapshot(self) -> None:
        """Restore stored snapshot."""
        # 0. Update or initialize state
        snapshot = self.storage.load_snapshot() if self.storage is not None else None
        # 1. Apply conditional handling
        if snapshot is None:
            return
        # 2. Update or initialize state
        index, term, data = snapshot
        # 3. Apply conditional handling
        if index != self.log.snapshot_index or term != self.log.snapshot_term:
            raise ValueError("raft: snapshot and meta disagree")
        # 4. Update or initialize state
        self._snapshot_data = data
        # 5. Apply conditional handling
        if self._snapshot_restorer is None:
            raise ValueError(
                "raft: snapshot found but no snapshot restorer is configured"
            )
        # 6. Execute the operation
        self._snapshot_restorer(data)
        # 7. Update or initialize state
        self.commit_index = index
        # 8. Update or initialize state
        self.last_applied = index

    @property
    # 2. Define a supporting implementation
    def quorum(self) -> int:
        """Number of votes needed to win an election."""
        # 0. Return the prepared result
        return (len(self.peers) + 1) // 2 + 1

    @property
    # 3. Define a supporting implementation
    def deferred_sends(self) -> bool:
        """Return whether outbound messages are collected instead of sent."""
        # 0. Return the prepared result
        return self._defer_sends

    # 4. Define a supporting implementation
    def enable_deferred_sends(self) -> None:
        """Collect outbound messages so callers can release their lock first."""
        # 0. Update or initialize state
        self._defer_sends = True

    # 5. Define a supporting implementation
    def take_outbound(self) -> List[Outbound]:
        """Return and clear the messages waiting to be delivered."""
        # 0. Update or initialize state
        messages = self._outbound
        # 1. Update or initialize state
        self._outbound = []
        # 2. Return the prepared result
        return messages

    # 6. Define a supporting implementation
    def deliver(self, peer: str, kind: str, response: Any) -> str:
        """Apply one peer response captured from a deferred send.

        Returns ``ok`` when the response was useful, ``retry`` when the leader
        must send another replication attempt and ``stop`` when the response is
        stale or terminates the current operation.
        """
        # 0. Apply conditional handling
        if kind == "pre_vote":
            self.handle_pre_vote_response(peer, response)
            outcome = "ok"
        elif kind == "request_vote":
            self.handle_request_vote_response(peer, response)
            outcome = "ok"
        elif kind == "append_entries":
            outcome = self._apply_append_entries_response(peer, response)
        elif kind == "install_snapshot":
            outcome = self._apply_install_snapshot_response(peer, response)
        else:
            raise ValueError(f"raft: unknown outbound kind {kind!r}")
        # 1. Apply conditional handling
        if self._defer_sends:
            self._complete_deferred_step(peer, kind, outcome)
        # 2. Return the prepared result
        return outcome

    # 7. Define a supporting implementation
    def deliver_all(
        self, deliveries: Iterable[Tuple[str, str, Any]]
    ) -> List[str]:
        """Apply several deferred responses in the order they are given."""
        # 0. Return the prepared result
        return [
            self.deliver(peer, kind, response)
            for peer, kind, response in deliveries
        ]

    # 8. Define a supporting implementation
    def result_at(self, index: int, term: int) -> Optional[Any]:
        """Return the committed result of the entry at ``index``/``term``."""
        # 0. Apply conditional handling
        if index > self.commit_index:
            return None
        # 1. Handle guarded operations and failures
        try:
            stored_term: Optional[int] = self.log.term_at(index)
        except IndexError:
            stored_term = None
        # 2. Apply conditional handling
        if stored_term is not None and stored_term != term:
            return None
        # 3. Return the prepared result
        return self._results.get(index)

    # 9. Define a supporting implementation
    def _complete_deferred_step(
        self, peer: str, kind: str, outcome: str
    ) -> None:
        """Finish transitions that an inline send would have driven."""
        # 0. Apply conditional handling
        if kind == "pre_vote":
            if (
                self.role is Role.PRE_CANDIDATE
                and len(self._pre_votes) >= self.quorum
            ):
                self._start_candidate_term()
            return
        # 1. Apply conditional handling
        if kind in ("append_entries", "install_snapshot"):
            if self.role is not Role.LEADER:
                return
            if outcome == "retry" or (kind == "install_snapshot" and outcome == "ok"):
                self._replicate(peer)

    # 10. Define a supporting implementation
    def _exchange(
        self, peer: str, message: Any, kind: str
    ) -> Optional[str]:
        """Send ``message`` inline or queue it for a deferred caller."""
        # 0. Apply conditional handling
        if self._defer_sends:
            self._outbound.append(Outbound(peer, message, kind))
            return None
        # 1. Update or initialize state
        response = self.transport.send(self.node_id, peer, message)
        # 2. Return the prepared result
        return self.deliver(peer, kind, response)

    # 11. Define a supporting implementation
    def tick(self) -> None:
        """Advance timers; callers drive this from a thread or a test."""
        # 0. Update or initialize state
        now = self.clock.now()
        # 1. Apply conditional handling
        if self.role is Role.LEADER:
            if now >= self._heartbeat_deadline:
                self._reset_heartbeat_deadline()
                self.send_heartbeats()
            return
        # 2. Apply conditional handling
        if now >= self._election_deadline:
            self.start_election()

    # 12. Define a supporting implementation
    def start_election(self) -> None:
        """Run a pre-vote round and start a real election after a quorum."""
        # 0. Apply conditional handling
        if self.role is Role.LEADER:
            return
        # 1. Apply conditional handling
        if self._leader_lease_active():
            self._reset_election_deadline()
            return

        # 2. Update or initialize state
        prospective_term = self.current_term + 1
        # 3. Update or initialize state
        self.role = Role.PRE_CANDIDATE
        # 4. Update or initialize state
        self.leader_id = None
        # 5. Update or initialize state
        self._pre_vote_term = prospective_term
        # 6. Update or initialize state
        self._pre_votes = {self.node_id}
        # 7. Execute the operation
        self._reset_election_deadline()

        # 8. Update or initialize state
        message = PreVote(
            prospective_term=prospective_term,
            candidate_id=self.node_id,
            last_log_index=self.log.last_index,
            last_log_term=self.log.last_term,
        )
        # 9. Iterate through the items
        for peer in self.peers:
            try:
                outcome = self._exchange(peer, message, "pre_vote")
            except TransportError:
                continue
            if outcome is not None and self.role is not Role.PRE_CANDIDATE:
                break
        # 10. Apply conditional handling
        if self.role is Role.PRE_CANDIDATE and len(self._pre_votes) >= self.quorum:
            self._start_candidate_term()

    # 13. Define a supporting implementation
    def _start_candidate_term(self) -> None:
        """Increment the term and request binding votes after a pre-vote."""
        # 0. Apply conditional handling
        if self.role is not Role.PRE_CANDIDATE:
            return
        # 1. Apply conditional handling
        if self._pre_vote_term != self.current_term + 1:
            return
        # 2. Apply conditional handling
        if len(self._pre_votes) < self.quorum:
            return

        # 3. Update or initialize state
        self.current_term = self._pre_vote_term
        # 4. Update or initialize state
        self.role = Role.CANDIDATE
        # 5. Update or initialize state
        self.voted_for = self.node_id
        # 6. Update or initialize state
        self.leader_id = None
        # 7. Update or initialize state
        self._votes = {self.node_id}
        # 8. Update or initialize state
        self._pre_votes = set()
        # 9. Update or initialize state
        self._pre_vote_term = None
        # 10. Execute the operation
        self._persist_meta()
        # 11. Execute the operation
        self._reset_election_deadline()

        # 12. Update or initialize state
        message = RequestVote(
            term=self.current_term,
            candidate_id=self.node_id,
            last_log_index=self.log.last_index,
            last_log_term=self.log.last_term,
        )
        # 13. Iterate through the items
        for peer in self.peers:
            try:
                outcome = self._exchange(peer, message, "request_vote")
            except TransportError:
                continue
            if outcome is not None and self.role is not Role.CANDIDATE:
                break
        # 14. Apply conditional handling
        if self.role is Role.CANDIDATE and len(self._votes) >= self.quorum:
            self._become_leader()

    # 14. Define a supporting implementation
    def propose(self, command: Dict[str, Any]) -> Any:
        """Append a client command and return its result once committed."""
        # 0. Apply conditional handling
        if command == _INTERNAL_NOOP:
            raise ValueError("raft: internal no-op cannot be proposed by a client")
        # 1. Return the prepared result
        return self._append_entry(command)[1]

    # 15. Define a supporting implementation
    def propose_handle(
        self, command: Dict[str, Any]
    ) -> Tuple[int, int, Any]:
        """Append a command and return ``(index, term, result-or-None)``."""
        # 0. Apply conditional handling
        if command == _INTERNAL_NOOP:
            raise ValueError("raft: internal no-op cannot be proposed by a client")
        # 1. Update or initialize state
        entry, result = self._append_entry(command)
        # 2. Return the prepared result
        return entry.index, entry.term, result

    # 16. Define a supporting implementation
    def _append_and_replicate(self, command: Dict[str, Any]) -> Any:
        """Append and replicate."""
        # 0. Return the prepared result
        return self._append_entry(command)[1]

    # 17. Define a supporting implementation
    def _append_entry(
        self, command: Dict[str, Any]
    ) -> Tuple[LogEntry, Any]:
        """Append the command, start replication and return its entry."""
        # 0. Apply conditional handling
        if self.role is not Role.LEADER:
            raise NotLeaderError(self.leader_id)
        # 1. Update or initialize state
        entry = LogEntry(
            index=self.log.last_index + 1,
            term=self.current_term,
            command=command,
        )
        # Persist before mutating the in-memory log: if the write fails, the
        # entry never exists in memory and the replica does not drift from disk.
        # 2. Execute the operation
        self._persist_log([entry])
        # 3. Execute the operation
        self.log.append(entry)
        # 4. Execute the operation
        self._replicate_all()
        # 5. Execute the operation
        self._advance_commit()
        # 6. Apply conditional handling
        if self.commit_index >= entry.index:
            self.logger.debug(
                "committed command node_id=%s index=%d term=%d msg_id=%s",
                self.node_id,
                entry.index,
                entry.term,
                _msg_id(entry.command),
            )
            return entry, self._results.get(entry.index)
        # 7. Execute the operation
        self.logger.warning(
            "command pending without quorum node_id=%s index=%d term=%d msg_id=%s",
            self.node_id,
            entry.index,
            entry.term,
            _msg_id(entry.command),
        )
        # 8. Return the prepared result
        return entry, None

    # 18. Define a supporting implementation
    def take_snapshot(self) -> bool:
        """Compact the applied prefix and persist a state-machine snapshot."""
        # 0. Apply conditional handling
        if self._snapshot_provider is None:
            raise RuntimeError("raft: snapshot provider is not configured")
        # 1. Update or initialize state
        index = self.last_applied
        # 2. Apply conditional handling
        if index <= self.log.snapshot_index:
            return False
        # 3. Update or initialize state
        term = self.log.term_at(index)
        # 4. Update or initialize state
        data = self._snapshot_provider()
        # 5. Apply conditional handling
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("raft: snapshot provider must return bytes")
        # 6. Update or initialize state
        data = bytes(data)
        # 7. Execute the operation
        self._persist_snapshot(index, term, data)
        # 8. Execute the operation
        self.log.compact(index)
        # 9. Update or initialize state
        self._snapshot_data = data
        # 10. Update or initialize state
        self._results = {
            key: value for key, value in self._results.items() if key >= index
        }
        # 11. Execute the operation
        self.logger.info(
            "compacted snapshot node_id=%s index=%d term=%d",
            self.node_id,
            index,
            term,
        )
        # 12. Return the prepared result
        return True

    # 19. Define a supporting implementation
    def handle_message(self, message: Any) -> Any:
        """Dispatch an incoming RPC to its handler."""
        # 0. Apply conditional handling
        if isinstance(message, PreVote):
            return self.handle_pre_vote(message)
        # 1. Apply conditional handling
        if isinstance(message, RequestVote):
            return self.handle_request_vote(message)
        # 2. Apply conditional handling
        if isinstance(message, AppendEntries):
            return self.handle_append_entries(message)
        # 3. Apply conditional handling
        if isinstance(message, InstallSnapshot):
            return self.handle_install_snapshot(message)
        # 4. Report the error condition
        raise TypeError(f"raft: unsupported message {type(message).__name__}")

    # 20. Define a supporting implementation
    def handle_pre_vote(self, message: PreVote) -> PreVoteResponse:
        """Answer whether this replica would vote in the prospective term."""
        # 0. Apply conditional handling
        if message.prospective_term <= self.current_term:
            return PreVoteResponse(self.current_term, False)
        # 1. Apply conditional handling
        if self.role is Role.LEADER or self._leader_lease_active():
            return PreVoteResponse(self.current_term, False)

        # The vote is for a new prospective term, so a vote recorded in the
        # current term does not constrain it. Log freshness still applies.
        # 2. Update or initialize state
        up_to_date = (
            message.last_log_term > self.log.last_term
            or (
                message.last_log_term == self.log.last_term
                and message.last_log_index >= self.log.last_index
            )
        )
        # 3. Return the prepared result
        return PreVoteResponse(self.current_term, up_to_date)

    # 21. Define a supporting implementation
    def handle_pre_vote_response(
        self, peer: str, response: PreVoteResponse
    ) -> None:
        """Count a pre-vote response without changing the current term."""
        # 0. Apply conditional handling
        if response.term > self.current_term:
            self._become_follower(response.term)
            return
        # 1. Apply conditional handling
        if self.role is not Role.PRE_CANDIDATE:
            return
        # 2. Apply conditional handling
        if response.term != self.current_term:
            return
        # 3. Apply conditional handling
        if response.vote_granted:
            self._pre_votes.add(peer)

    # 22. Define a supporting implementation
    def handle_request_vote(self, message: RequestVote) -> RequestVoteResponse:
        """Process a Raft vote request and return the vote response."""
        # 0. Apply conditional handling
        if message.term < self.current_term:
            return RequestVoteResponse(self.current_term, False)
        # 1. Apply conditional handling
        if message.term > self.current_term:
            self._become_follower(message.term)

        # 2. Update or initialize state
        up_to_date = (
            message.last_log_term > self.log.last_term
            or (
                message.last_log_term == self.log.last_term
                and message.last_log_index >= self.log.last_index
            )
        )
        # 3. Update or initialize state
        can_vote = self.voted_for in (None, message.candidate_id)
        # 4. Apply conditional handling
        if can_vote and up_to_date:
            self.voted_for = message.candidate_id
            self._persist_meta()
            self._reset_election_deadline()
            return RequestVoteResponse(self.current_term, True)
        # 5. Return the prepared result
        return RequestVoteResponse(self.current_term, False)

    # 23. Define a supporting implementation
    def handle_request_vote_response(
        self, peer: str, response: RequestVoteResponse
    ) -> None:
        """Process a peer response to the current vote request."""
        # 0. Apply conditional handling
        if response.term > self.current_term:
            self._become_follower(response.term)
            return
        # 1. Apply conditional handling
        if self.role is not Role.CANDIDATE or response.term != self.current_term:
            return
        # 2. Apply conditional handling
        if not response.vote_granted:
            return
        # 3. Execute the operation
        self._votes.add(peer)
        # 4. Apply conditional handling
        if len(self._votes) >= self.quorum:
            self._become_leader()

    # 24. Define a supporting implementation
    def handle_append_entries(self, message: AppendEntries) -> AppendEntriesResponse:
        """Process a leader log replication request or heartbeat."""
        # 0. Apply conditional handling
        if message.term < self.current_term:
            return AppendEntriesResponse(self.current_term, False)
        # 1. Apply conditional handling
        if message.term > self.current_term:
            self._become_follower(message.term)
        else:
            self.role = Role.FOLLOWER
        # 2. Update or initialize state
        self.leader_id = message.leader_id
        # 3. Update or initialize state
        self._last_leader_contact = self.clock.now()
        # 4. Execute the operation
        self._reset_election_deadline()

        # 5. Apply conditional handling
        if message.prev_log_index < self.log.snapshot_index:
            return AppendEntriesResponse(
                self.current_term,
                False,
                conflict_index=self.log.snapshot_index + 1,
            )
        # 6. Apply conditional handling
        if message.prev_log_index > self.log.last_index:
            return AppendEntriesResponse(
                self.current_term,
                False,
                conflict_index=self.log.last_index + 1,
            )
        # 7. Apply conditional handling
        if self.log.term_at(message.prev_log_index) != message.prev_log_term:
            return AppendEntriesResponse(
                self.current_term,
                False,
                conflict_index=self._first_index_of_term(message.prev_log_index),
            )

        # 8. Update or initialize state
        replace_from = next(
            (
                entry.index
                for entry in message.entries
                if (existing := self.log.entry(entry.index)) is not None
                and existing.term != entry.term
            ),
            None,
        )
        # Build the post-append log off to the side and persist it before
        # swapping it in: if the write fails, memory must not run ahead of disk.
        # 9. Update or initialize state
        candidate = RaftLog(
            self.log.entries, self.log.snapshot_index, self.log.snapshot_term
        )
        # 10. Apply conditional handling
        if not candidate.append_entries(
            message.prev_log_index, message.prev_log_term, message.entries
        ):
            return AppendEntriesResponse(self.current_term, False)
        # 11. Apply conditional handling
        if message.entries:
            if replace_from is None:
                appended = candidate.slice(self.log.last_index + 1)
                if appended:
                    self._persist_log(appended)
            else:
                self._persist_log(
                    candidate.slice(replace_from), truncate_from=replace_from
                )
            self.log = candidate

        # 12. Apply conditional handling
        if message.leader_commit > self.commit_index:
            self.commit_index = min(message.leader_commit, self.log.last_index)
            self._apply_committed()
        # 13. Return the prepared result
        return AppendEntriesResponse(
            self.current_term,
            True,
            match_index=message.prev_log_index + len(message.entries),
        )

    # 25. Define a supporting implementation
    def handle_append_entries_response(
        self, peer: str, response: AppendEntriesResponse
    ) -> None:
        """Update replication progress from a follower response."""
        # 0. Execute the operation
        self._apply_append_entries_response(peer, response)

    # 26. Define a supporting implementation
    def _apply_append_entries_response(
        self, peer: str, response: AppendEntriesResponse
    ) -> str:
        """Apply a follower response and report whether to retry the peer."""
        # 0. Apply conditional handling
        if response.term > self.current_term:
            self._become_follower(response.term)
            return "stop"
        # 1. Apply conditional handling
        if self.role is not Role.LEADER or response.term != self.current_term:
            return "stop"
        # 2. Apply conditional handling
        if response.success:
            self._peer_acks[peer] = self.clock.now()
            # A duplicate reply from an earlier attempt in the same term must
            # not move replication progress backwards: match_index is
            # monotonic within a term.
            matched = response.match_index
            if matched > self._match_index.get(peer, 0):
                self._match_index[peer] = matched
            self._next_index[peer] = max(
                self._next_index.get(peer, 1), matched + 1
            )
            self._advance_commit()
            return "ok"
        # 3. Update or initialize state
        current_next = self._next_index.get(peer, 1)
        # 4. Update or initialize state
        conflict = response.conflict_index or (current_next - 1)
        # 5. Update or initialize state
        self._next_index[peer] = max(1, min(current_next - 1, conflict))
        # 6. Return the prepared result
        return "retry"

    # 27. Define a supporting implementation
    def handle_install_snapshot(
        self, message: InstallSnapshot
    ) -> InstallSnapshotResponse:
        """Process a snapshot sent by the current leader."""
        # 0. Apply conditional handling
        if message.term < self.current_term:
            return InstallSnapshotResponse(self.current_term, False)
        # 1. Apply conditional handling
        if message.term > self.current_term:
            self._become_follower(message.term)
        else:
            self.role = Role.FOLLOWER
        # 2. Update or initialize state
        self.leader_id = message.leader_id
        # 3. Update or initialize state
        self._last_leader_contact = self.clock.now()
        # 4. Execute the operation
        self._reset_election_deadline()

        # 5. Apply conditional handling
        if message.last_included_index <= self.log.snapshot_index:
            return InstallSnapshotResponse(self.current_term, True)
        # 6. Apply conditional handling
        if message.last_included_index <= self.commit_index:
            return InstallSnapshotResponse(self.current_term, True)

        # Persist before touching memory: a failed write must not leave the
        # state machine or the log ahead of what is on disk.
        # 7. Execute the operation
        self._persist_snapshot(
            message.last_included_index,
            message.last_included_term,
            message.data,
        )
        # 8. Execute the operation
        self._persist_log([], replace=True)
        # 9. Execute the operation
        self._restore_snapshot(message.data)
        # 10. Update or initialize state
        self.log = RaftLog(
            snapshot_index=message.last_included_index,
            snapshot_term=message.last_included_term,
        )
        # 11. Update or initialize state
        self.commit_index = message.last_included_index
        # 12. Update or initialize state
        self.last_applied = message.last_included_index
        # 13. Update or initialize state
        self._snapshot_data = message.data
        # 14. Update or initialize state
        self._results = {}
        # 15. Execute the operation
        self.logger.info(
            "installed snapshot node_id=%s index=%d term=%d",
            self.node_id,
            message.last_included_index,
            message.last_included_term,
        )
        # 16. Return the prepared result
        return InstallSnapshotResponse(self.current_term, True)

    # 28. Define a supporting implementation
    def send_heartbeats(self) -> None:
        """Replicate pending entries (or send an empty heartbeat) to every peer."""
        # 0. Execute the operation
        self._replicate_all()

    # 29. Define a supporting implementation
    def _replicate_all(self) -> None:
        """Replicate all."""
        # 0. Iterate through the items
        for peer in self.peers:
            self._replicate(peer)
            if self.role is not Role.LEADER:
                break

    # 30. Define a supporting implementation
    def _replicate(self, peer: str) -> bool:
        """Send pending entries to one peer, retrying on log mismatch."""
        # 0. Repeat while the condition holds
        while self.role is Role.LEADER:
            outcome = self._replicate_once(peer)
            if outcome == "retry":
                continue
            return outcome == "ok"
        # 1. Return the prepared result
        return False

    # 31. Define a supporting implementation
    def _replicate_once(self, peer: str) -> str:
        """Send one replication message to ``peer`` and report the outcome."""
        # 0. Update or initialize state
        next_index = self._next_index.get(peer, self.log.last_index + 1)
        # 1. Apply conditional handling
        if next_index <= self.log.snapshot_index:
            return self._send_snapshot_once(peer)
        # 2. Update or initialize state
        prev_index = next_index - 1
        # 3. Handle guarded operations and failures
        try:
            prev_term = self.log.term_at(prev_index)
        except IndexError:
            return "stop"
        # 4. Update or initialize state
        entries = (
            self.log.slice(next_index)
            if next_index <= self.log.last_index
            else []
        )
        # 5. Update or initialize state
        message = AppendEntries(
            term=self.current_term,
            leader_id=self.node_id,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=self.commit_index,
        )
        # 6. Handle guarded operations and failures
        try:
            outcome = self._exchange(peer, message, "append_entries")
        except TransportError:
            return "stop"
        # 7. Apply conditional handling
        if outcome is None:
            return "deferred"
        # 8. Apply conditional handling
        if outcome == "retry" and self._next_index.get(peer, next_index) >= next_index:
            return "stop"
        # 9. Return the prepared result
        return outcome

    # 32. Define a supporting implementation
    def _send_snapshot(self, peer: str) -> bool:
        """Send the latest compacted state to a peer that fell behind."""
        # 0. Return the prepared result
        return self._send_snapshot_once(peer) == "ok"

    # 33. Define a supporting implementation
    def _send_snapshot_once(self, peer: str) -> str:
        """Send the latest compacted state once and report the outcome."""
        # 0. Apply conditional handling
        if self._snapshot_data is None:
            return "stop"
        # 1. Update or initialize state
        message = InstallSnapshot(
            term=self.current_term,
            leader_id=self.node_id,
            last_included_index=self.log.snapshot_index,
            last_included_term=self.log.snapshot_term,
            data=self._snapshot_data,
        )
        # 2. Handle guarded operations and failures
        try:
            outcome = self._exchange(peer, message, "install_snapshot")
        except TransportError:
            return "stop"
        # 3. Apply conditional handling
        if outcome is None:
            return "deferred"
        # 4. Apply conditional handling
        if outcome != "ok":
            return "stop"
        # 5. Return the prepared result
        return "retry"

    # 34. Define a supporting implementation
    def _apply_install_snapshot_response(
        self, peer: str, response: InstallSnapshotResponse
    ) -> str:
        """Apply an install-snapshot response from a peer."""
        # 0. Apply conditional handling
        if response.term > self.current_term:
            self._become_follower(response.term)
            return "stop"
        # 1. Apply conditional handling
        if self.role is not Role.LEADER or response.term != self.current_term:
            return "stop"
        # 2. Apply conditional handling
        if not response.success:
            return "stop"
        # 3. Update or initialize state
        self._peer_acks[peer] = self.clock.now()
        # 4. Update or initialize state
        self._next_index[peer] = self.log.snapshot_index + 1
        # 5. Update or initialize state
        self._match_index[peer] = max(
            self._match_index.get(peer, 0), self.log.snapshot_index
        )
        # 6. Execute the operation
        self._advance_commit()
        # 7. Return the prepared result
        return "ok"

    # 35. Define a supporting implementation
    def _advance_commit(self) -> None:
        """Advance commit."""
        # 0. Apply conditional handling
        if self.role is not Role.LEADER:
            return
        # 1. Iterate through the items
        for index in range(self.log.last_index, self.commit_index, -1):
            if self.log.term_at(index) != self.current_term:
                continue
            replicated = 1 + sum(
                1 for peer in self.peers if self._match_index.get(peer, 0) >= index
            )
            if replicated >= self.quorum:
                self.commit_index = index
                break
        # 2. Execute the operation
        self._apply_committed()

    # 36. Define a supporting implementation
    def _apply_committed(self) -> None:
        """Apply committed."""
        # 0. Repeat while the condition holds
        while self.last_applied < self.commit_index:
            index = self.last_applied + 1
            entry = self.log.entry(index)
            if entry is None:
                raise RuntimeError(f"raft: missing entry at index {index}")
            result = (
                {"ok": True, "internal": "noop"}
                if entry.command == _INTERNAL_NOOP
                else self._apply_command(entry.command)
            )
            self.last_applied = index
            self._results[index] = result
        # 1. Apply conditional handling
        if (
            self._snapshot_provider is not None
            and self.last_applied - self.log.snapshot_index > self._snapshot_threshold
        ):
            self.take_snapshot()

    # 37. Define a supporting implementation
    def status(self) -> Dict[str, Any]:
        """Expose election state for debugging and the API status endpoint."""
        # 0. Return the prepared result
        return {
            "node_id": self.node_id,
            "role": self.role.value,
            "term": self.current_term,
            "voted_for": self.voted_for,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "last_log_index": self.log.last_index,
            "last_log_term": self.log.last_term,
            "snapshot_index": self.log.snapshot_index,
            "snapshot_term": self.log.snapshot_term,
            "quorum_confirmed": self._quorum_recently_confirmed(),
        }

    # 38. Define a supporting implementation
    def _quorum_recently_confirmed(self) -> bool:
        """Return whether the leader recently heard from a majority.

        The leader counts itself plus every peer that answered a current-term
        AppendEntries or InstallSnapshot successfully inside one minimum
        election-timeout window. A leader cut off from most followers stops
        claiming quorum once those acknowledgements age out.
        """
        # 0. Apply conditional handling
        if self.role is not Role.LEADER:
            return False
        # 1. Update or initialize state
        now = self.clock.now()
        # 2. Update or initialize state
        window = self._minimum_election_timeout
        # 3. Update or initialize state
        recent = 1
        # 4. Iterate through the items
        for peer in self.peers:
            acked = self._peer_acks.get(peer)
            if acked is not None and now - acked <= window:
                recent += 1
        # 5. Return the prepared result
        return recent >= self.quorum

    # 39. Define a supporting implementation
    def _become_follower(self, term: int) -> None:
        """Transition this node to follower state for the supplied term and leader."""
        # 0. Update or initialize state
        previous_role = self.role
        # 1. Update or initialize state
        previous_term = self.current_term
        # 2. Apply conditional handling
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._last_leader_contact = None
            self._persist_meta()
        # 3. Update or initialize state
        self.role = Role.FOLLOWER
        # 4. Update or initialize state
        self.leader_id = None
        # 5. Update or initialize state
        self._pre_votes = set()
        # 6. Update or initialize state
        self._pre_vote_term = None
        # 7. Update or initialize state
        self._peer_acks = {}
        # 8. Execute the operation
        self._reset_election_deadline()
        # 9. Apply conditional handling
        if previous_role is Role.LEADER:
            self.logger.info(
                "stepped down node_id=%s from_role=leader term=%d previous_term=%d",
                self.node_id,
                self.current_term,
                previous_term,
            )
        elif previous_role in (Role.CANDIDATE, Role.PRE_CANDIDATE):
            self.logger.info(
                "abandoned election node_id=%s from_role=%s term=%d previous_term=%d",
                self.node_id,
                previous_role.value,
                self.current_term,
                previous_term,
            )
        elif term > previous_term:
            self.logger.debug(
                "advanced term node_id=%s term=%d previous_term=%d",
                self.node_id,
                self.current_term,
                previous_term,
            )

    # 40. Define a supporting implementation
    def _become_leader(self) -> None:
        """Transition this node to leader state and initialize peer replication progress."""
        # 0. Update or initialize state
        self.role = Role.LEADER
        # 1. Update or initialize state
        self.leader_id = self.node_id
        # 2. Update or initialize state
        self._last_leader_contact = self.clock.now()
        # 3. Update or initialize state
        self._pre_votes = set()
        # 4. Update or initialize state
        self._pre_vote_term = None
        # 5. Update or initialize state
        self._next_index = {peer: self.log.last_index + 1 for peer in self.peers}
        # 6. Update or initialize state
        self._match_index = {peer: 0 for peer in self.peers}
        # 7. Update or initialize state
        self._peer_acks = {}
        # 8. Execute the operation
        self._reset_heartbeat_deadline()
        # 9. Execute the operation
        self.logger.info(
            "became leader node_id=%s term=%d last_log_index=%d",
            self.node_id,
            self.current_term,
            self.log.last_index,
        )
        # 10. Apply conditional handling
        if self.log.last_index > self.last_applied:
            self._append_and_replicate(dict(_INTERNAL_NOOP))
        # 11. Execute the operation
        self.send_heartbeats()

    # 41. Define a supporting implementation
    def _persist_meta(self) -> None:
        """Persist the current term and voting state."""
        # 0. Apply conditional handling
        if self.storage is not None:
            self.storage.save_meta(
                self.current_term,
                self.voted_for,
                self.log.snapshot_index,
                self.log.snapshot_term,
            )

    # 42. Define a supporting implementation
    def _persist_log(
        self,
        entries: Optional[Iterable[LogEntry]] = None,
        replace: bool = False,
        truncate_from: Optional[int] = None,
    ) -> None:
        """Persist the current Raft log or its changed suffix."""
        # 0. Apply conditional handling
        if self.storage is not None:
            self.storage.save_log(
                self.log.entries if entries is None else entries,
                replace=replace,
                truncate_from=truncate_from,
            )

    # 43. Define a supporting implementation
    def _persist_snapshot(self, index: int, term: int, data: bytes) -> None:
        """Persist the current state-machine snapshot."""
        # 0. Apply conditional handling
        if self.storage is not None:
            self.storage.save_snapshot(index, term, data)

    # 44. Define a supporting implementation
    def _restore_snapshot(self, data: bytes) -> None:
        """Restore snapshot."""
        # 0. Apply conditional handling
        if self._snapshot_restorer is None:
            raise RuntimeError("raft: snapshot restorer is not configured")
        # 1. Execute the operation
        self._snapshot_restorer(data)

    # 45. Define a supporting implementation
    def _reset_election_deadline(self) -> None:
        """Reset election deadline."""
        # 0. Update or initialize state
        low, high = self._election_timeout
        # 1. Update or initialize state
        self._election_deadline = self.clock.now() + self._random.uniform(low, high)

    # 46. Define a supporting implementation
    def _leader_lease_active(self) -> bool:
        """Return whether a recent heartbeat still protects the current leader."""
        # 0. Apply conditional handling
        if self._last_leader_contact is None:
            return False
        # 1. Update or initialize state
        elapsed = self.clock.now() - self._last_leader_contact
        # 2. Return the prepared result
        return elapsed < self._minimum_election_timeout

    # 47. Define a supporting implementation
    def _reset_heartbeat_deadline(self) -> None:
        """Reset heartbeat deadline."""
        # 0. Update or initialize state
        self._heartbeat_deadline = self.clock.now() + self._heartbeat_interval

    # 48. Define a supporting implementation
    def _first_index_of_term(self, index: int) -> int:
        """Find the first retained log index belonging to the specified term."""
        # 0. Update or initialize state
        term = self.log.term_at(index)
        # 1. Update or initialize state
        first = index
        # 2. Repeat while the condition holds
        while (
            first > self.log.snapshot_index + 1
            and self.log.term_at(first - 1) == term
        ):
            first -= 1
        # 3. Return the prepared result
        return first
