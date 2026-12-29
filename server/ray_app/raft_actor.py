"""Plain Raft replica implementation shared by the native runtime."""

import json  # Imports json for implementation support
import time  # Imports time for implementation support
import uuid  # Imports uuid for implementation support
from datetime import datetime, timezone  # Imports datetime, timezone from datetime for implementation support
from typing import Any, Callable, Dict, Iterable, List, Optional, Protocol, Tuple  # Imports Any, Callable, Dict, Iterable, List, Optional, Protocol, Tuple from typing for implementation support

from .consensus.clock import RealClock  # Imports RealClock from consensus.clock for implementation support
from .consensus.node import DEFAULT_SNAPSHOT_THRESHOLD, RaftNode, Role  # Imports DEFAULT_SNAPSHOT_THRESHOLD, RaftNode, Role from consensus.node for implementation support
from .consensus.storage import SQLiteStorage  # Imports SQLiteStorage from consensus.storage for implementation support
from .state import CalendarState  # Imports CalendarState from state for implementation support

DEFAULT_TRANSPORT_TIMEOUT = 0.1
DEFAULT_ELECTION_TIMEOUT = (0.5, 1.5)
DEFAULT_HEARTBEAT_INTERVAL = 0.05


class ReplicatedState(Protocol):
    """State machine owned by a replica."""

    # 0. Define a supporting implementation
    def apply(self, command: Dict[str, Any]) -> Any:
        """Apply a committed command and return its result."""

    # 1. Define a supporting implementation
    def snapshot(self) -> bytes:
        """Serialize the whole state."""

    # 2. Define a supporting implementation
    def restore(self, data: bytes) -> None:
        """Replace the whole state from a snapshot."""

    # 3. Define a supporting implementation
    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return account credential hashes for API authentication."""

    # 4. Define a supporting implementation
    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""

    # 5. Define a supporting implementation
    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the busy windows of the requested users."""

    # 6. Define a supporting implementation
    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the events of ``user`` that overlap the given window."""

    # 7. Define a supporting implementation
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

    # 0. Define a supporting implementation
    def send(self, source: str, target: str, message: Any) -> Any:
        """Deliver a message and return the target's reply."""


class RaftReplica:
    """Plain replica implementation used by the native replica processes."""

    # 0. Define a supporting implementation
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
        # 0. Apply conditional handling
        if transport is None:
            raise ValueError("raft: transport is required")
        # 1. Update or initialize state
        self.state = state_factory()
        # 2. Update or initialize state
        self.storage = SQLiteStorage(db_path)
        # 3. Update or initialize state
        self.transport = transport
        # 4. Update or initialize state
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
        # 5. Update or initialize state
        self._next_expiration_check = 0.0

    # 1. Define a supporting implementation
    def handle_message(self, message: Any) -> Any:
        """Dispatch an incoming Raft message and return its response."""
        # 0. Return the prepared result
        return self.node.handle_message(message)

    # 2. Define a supporting implementation
    def tick(self) -> None:
        """Advance replica timers and perform any due leader work."""
        # 0. Execute the operation
        self.node.tick()
        # 1. Update or initialize state
        now_monotonic = time.monotonic()
        # 2. Apply conditional handling
        if (
            self.node.role is not Role.LEADER
            or now_monotonic < self._next_expiration_check
        ):
            return
        # 3. Update or initialize state
        self._next_expiration_check = now_monotonic + 1.0
        # 4. Update or initialize state
        now = datetime.now(timezone.utc).isoformat()
        # 5. Update or initialize state
        has_expired_events = getattr(self.state, "has_expired_events", None)
        # 6. Apply conditional handling
        if not callable(has_expired_events) or not has_expired_events(now):
            return
        # 7. Apply conditional handling
        if not self.node.status()["quorum_confirmed"]:
            return
        # 8. Apply conditional handling
        if any(
            entry.index > self.node.commit_index
            and entry.command.get("type") == "EVALUATE"
            for entry in self.node.log.entries
        ):
            return
        # 9. Execute the operation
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

    # 3. Define a supporting implementation
    def start_election(self) -> None:
        """Start an election when this replica is eligible to become leader."""
        # 0. Execute the operation
        self.node.start_election()

    # 4. Define a supporting implementation
    def send_heartbeats(self) -> None:
        """Send heartbeat messages to the peer replicas."""
        # 0. Execute the operation
        self.node.send_heartbeats()

    # 5. Define a supporting implementation
    def propose(self, command: Dict[str, Any]) -> Any:
        """Propose a command to the Raft leader for replication and commit."""
        # 0. Return the prepared result
        return self.node.propose(command)

    # 6. Define a supporting implementation
    def propose_handle(self, command: Dict[str, Any]) -> Tuple[int, int, Any]:
        """Propose a command and return its index, term and immediate result."""
        # 0. Return the prepared result
        return self.node.propose_handle(command)

    # 7. Define a supporting implementation
    def enable_deferred_sends(self) -> None:
        """Collect outbound Raft messages so the caller can send them."""
        # 0. Execute the operation
        self.node.enable_deferred_sends()

    @property
    # 8. Define a supporting implementation
    def deferred_sends(self) -> bool:
        """Return whether this replica collects outbound messages."""
        # 0. Return the prepared result
        return self.node.deferred_sends

    # 9. Define a supporting implementation
    def take_outbound(self) -> List[Any]:
        """Return and clear the messages waiting to be delivered."""
        # 0. Return the prepared result
        return self.node.take_outbound()

    # 10. Define a supporting implementation
    def send_outbound(self, outbound: Any) -> Any:
        """Deliver one queued outbound message through the transport."""
        # 0. Return the prepared result
        return self.transport.send(
            self.node.node_id, outbound.peer, outbound.message
        )

    # 11. Define a supporting implementation
    def deliver(self, peer: str, kind: str, response: Any) -> str:
        """Apply one peer response captured from a deferred send."""
        # 0. Return the prepared result
        return self.node.deliver(peer, kind, response)

    # 12. Define a supporting implementation
    def deliver_all(self, deliveries: List[Tuple[str, str, Any]]) -> List[str]:
        """Apply several deferred peer responses in order."""
        # 0. Return the prepared result
        return self.node.deliver_all(deliveries)

    # 13. Define a supporting implementation
    def result_at(self, index: int, term: int) -> Any:
        """Return the committed result of the entry at ``index``/``term``."""
        # 0. Return the prepared result
        return self.node.result_at(index, term)

    # 14. Define a supporting implementation
    def take_snapshot(self) -> bool:
        """Persist a snapshot and compact the covered log prefix."""
        # 0. Return the prepared result
        return self.node.take_snapshot()

    # 15. Define a supporting implementation
    def snapshot(self) -> bytes:
        """Serialize the current state for durable snapshot storage."""
        # 0. Return the prepared result
        return self.state.snapshot()

    # 16. Define a supporting implementation
    def state_snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Return the replica state, optionally including its replicated log."""
        # 0. Update or initialize state
        read_snapshot = getattr(self.state, "read_snapshot", None)
        # 1. Apply conditional handling
        if not include_log and callable(read_snapshot):
            return read_snapshot()
        # 2. Update or initialize state
        snapshot = json.loads(self.state.snapshot().decode("utf-8"))
        # 3. Apply conditional handling
        if not include_log:
            snapshot.pop("log", None)
        # 4. Return the prepared result
        return snapshot

    # 17. Define a supporting implementation
    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        # 0. Return the prepared result
        return self.state.accounts_snapshot()

    # 18. Define a supporting implementation
    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        # 0. Update or initialize state
        method = getattr(self.state, "device_keys_snapshot", None)
        # 1. Apply conditional handling
        if callable(method):
            return method(user_id)
        # 2. Return the prepared result
        return {}

    # 19. Define a supporting implementation
    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        # 0. Return the prepared result
        return self.state.availability(users, start, end, viewer, exclude_uid)

    # 20. Define a supporting implementation
    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return events that overlap the requested time range."""
        # 0. Return the prepared result
        return self.state.conflicts(user, start, end, exclude_uid)

    # 21. Define a supporting implementation
    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        # 0. Return the prepared result
        return self.state.sync(since, limit, user_id, include_snapshot)

    # 22. Define a supporting implementation
    def status(self) -> Dict[str, Any]:
        """Return the current service or replica status."""
        # 0. Return the prepared result
        return self.node.status()

    # 23. Define a supporting implementation
    def close(self) -> None:
        """Close the resources owned by this instance."""
        # 0. Execute the operation
        self.storage.close()
