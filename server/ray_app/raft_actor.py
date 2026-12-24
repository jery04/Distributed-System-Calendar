"""Plain Raft replica implementation shared by the native runtime."""

import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Protocol, Tuple

from .consensus.clock import RealClock
from .consensus.node import DEFAULT_SNAPSHOT_THRESHOLD, RaftNode, Role
from .consensus.storage import SQLiteStorage
from .state import CalendarState

DEFAULT_TRANSPORT_TIMEOUT = 0.1
DEFAULT_ELECTION_TIMEOUT = (0.5, 1.5)
DEFAULT_HEARTBEAT_INTERVAL = 0.05


class ReplicatedState(Protocol):
    """State machine owned by a replica."""

    def apply(self, command: Dict[str, Any]) -> Any:
        """Apply a committed command and return its result."""

    def snapshot(self) -> bytes:
        """Serialize the whole state."""

    def restore(self, data: bytes) -> None:
        """Replace the whole state from a snapshot."""

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return account credential hashes for API authentication."""

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the busy windows of the requested users."""

    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the events of ``user`` that overlap the given window."""

    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Return the applied entries after the given cursor."""


class ReplicaTransport(Protocol):
    """Synchronous transport used for Raft RPCs."""

    def send(self, source: str, target: str, message: Any) -> Any:
        """Deliver a message and return the target's reply."""


class RaftReplica:
    """Plain replica implementation used by the native replica processes."""

    def __init__(
        self,
        node_id: str,
        peers: Iterable[str],
        db_path: str,
        state_factory: Callable[[], ReplicatedState] = CalendarState,
        election_timeout: Tuple[float, float] = DEFAULT_ELECTION_TIMEOUT,
        heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL,
        transport: Optional[ReplicaTransport] = None,
        snapshot_threshold: int = DEFAULT_SNAPSHOT_THRESHOLD,
    ) -> None:
        """Initialize the instance and its required state."""
        if transport is None:
            raise ValueError("raft: transport is required")
        self.state = state_factory()
        self.storage = SQLiteStorage(db_path)
        self.transport = transport
        self.node = RaftNode(
            node_id,
            peers,
            self.transport,
            clock=RealClock(),
            election_timeout=election_timeout,
            heartbeat_interval=heartbeat_interval,
            apply_command=self.state.apply,
            storage=self.storage,
            snapshot_provider=self.state.snapshot,
            snapshot_restorer=self.state.restore,
            snapshot_threshold=snapshot_threshold,
        )
        self._next_expiration_check = 0.0

    def handle_message(self, message: Any) -> Any:
        """Dispatch an incoming Raft message and return its response."""
        return self.node.handle_message(message)

    def tick(self) -> None:
        """Advance replica timers and perform any due leader work."""
        self.node.tick()
        now_monotonic = time.monotonic()
        if (
            self.node.role is not Role.LEADER
            or now_monotonic < self._next_expiration_check
        ):
            return
        self._next_expiration_check = now_monotonic + 1.0
        now = datetime.now(timezone.utc).isoformat()
        has_expired_events = getattr(self.state, "has_expired_events", None)
        if not callable(has_expired_events) or not has_expired_events(now):
            return
        if not self.node.status()["quorum_confirmed"]:
            return
        if any(
            entry.index > self.node.commit_index
            and entry.command.get("type") == "EVALUATE"
            for entry in self.node.log.entries
        ):
            return
        self.node.propose(
            {
                "deployment_id": "sd-calendar",
                "group_id": "system",
                "msg_id": f"evaluate-{uuid.uuid4().hex}",
                "type": "EVALUATE",
                "uid": "system:calendar",
                "sender_id": "system",
                "key_id": "",
                "sequence": 0,
                "seen_sequence": 0,
                "client_sent_at": now,
                "payload": {"now": now},
            }
        )

    def start_election(self) -> None:
        """Start an election when this replica is eligible to become leader."""
        self.node.start_election()

    def send_heartbeats(self) -> None:
        """Send heartbeat messages to the peer replicas."""
        self.node.send_heartbeats()

    def propose(self, command: Dict[str, Any]) -> Any:
        """Propose a command to the Raft leader for replication and commit."""
        return self.node.propose(command)

    def propose_handle(self, command: Dict[str, Any]) -> Tuple[int, int, Any]:
        """Propose a command and return its index, term and immediate result."""
        return self.node.propose_handle(command)

    def enable_deferred_sends(self) -> None:
        """Collect outbound Raft messages so the caller can send them."""
        self.node.enable_deferred_sends()

    @property
    def deferred_sends(self) -> bool:
        """Return whether this replica collects outbound messages."""
        return self.node.deferred_sends

    def take_outbound(self) -> List[Any]:
        """Return and clear the messages waiting to be delivered."""
        return self.node.take_outbound()

    def send_outbound(self, outbound: Any) -> Any:
        """Deliver one queued outbound message through the transport."""
        return self.transport.send(
            self.node.node_id, outbound.peer, outbound.message
        )

    def deliver(self, peer: str, kind: str, response: Any) -> str:
        """Apply one peer response captured from a deferred send."""
        return self.node.deliver(peer, kind, response)

    def deliver_all(self, deliveries: List[Tuple[str, str, Any]]) -> List[str]:
        """Apply several deferred peer responses in order."""
        return self.node.deliver_all(deliveries)

    def result_at(self, index: int, term: int) -> Any:
        """Return the committed result of the entry at ``index``/``term``."""
        return self.node.result_at(index, term)

    def take_snapshot(self) -> bool:
        """Persist a snapshot and compact the covered log prefix."""
        return self.node.take_snapshot()

    def snapshot(self) -> bytes:
        """Serialize the current state for durable snapshot storage."""
        return self.state.snapshot()

    def state_snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Return the replica state, optionally including its replicated log."""
        read_snapshot = getattr(self.state, "read_snapshot", None)
        if not include_log and callable(read_snapshot):
            return read_snapshot()
        snapshot = json.loads(self.state.snapshot().decode("utf-8"))
        if not include_log:
            snapshot.pop("log", None)
        return snapshot

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        return self.state.accounts_snapshot()

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        method = getattr(self.state, "device_keys_snapshot", None)
        if callable(method):
            return method(user_id)
        return {}

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        return self.state.availability(users, start, end, viewer, exclude_uid)

    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return events that overlap the requested time range."""
        return self.state.conflicts(user, start, end, exclude_uid)

    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        return self.state.sync(since, limit, user_id, include_snapshot)

    def status(self) -> Dict[str, Any]:
        """Return the current service or replica status."""
        return self.node.status()

    def close(self) -> None:
        """Close the resources owned by this instance."""
        self.storage.close()
