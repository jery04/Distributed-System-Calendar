"""Ray actor wrapper for one Raft replica."""

import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Protocol, Tuple

from .consensus.clock import RealClock
from .consensus.node import DEFAULT_SNAPSHOT_THRESHOLD, RaftNode, Role
from .consensus.storage import SQLiteStorage
from .raft_placement import placement_options
from .raft_startup import create_named_actor
from .raft_transport import DEFAULT_NAMESPACE, RayTransport, actor_name
from .state import CalendarState

DEFAULT_TRANSPORT_TIMEOUT = 0.1
DEFAULT_ELECTION_TIMEOUT = (0.5, 1.5)
DEFAULT_HEARTBEAT_INTERVAL = 0.05

try:
    import ray
except ImportError:
    ray = None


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

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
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
    """Plain replica implementation; wrapped by ``RaftActor`` in Ray."""

    def __init__(
        self,
        node_id: str,
        peers: Iterable[str],
        db_path: str,
        state_factory: Callable[[], ReplicatedState] = CalendarState,
        namespace: str = DEFAULT_NAMESPACE,
        transport_timeout: float = DEFAULT_TRANSPORT_TIMEOUT,
        election_timeout: Tuple[float, float] = DEFAULT_ELECTION_TIMEOUT,
        heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL,
        placement_key: Optional[str] = None,
        transport: Optional[ReplicaTransport] = None,
        snapshot_threshold: int = DEFAULT_SNAPSHOT_THRESHOLD,
    ) -> None:
        """Initialize the instance and its required state."""
        self.state = state_factory()
        self.storage = SQLiteStorage(db_path)
        self.placement_key = placement_key
        if transport is None:
            transport = RayTransport(namespace=namespace, timeout=transport_timeout)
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

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        return self.state.availability(users, start, end, viewer)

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
        status = self.node.status()
        status["placement_key"] = self.placement_key
        if ray is not None and ray.is_initialized():
            status["ray_node_id"] = ray.get_runtime_context().get_node_id()
        return status

    def close(self) -> None:
        """Close the resources owned by this instance."""
        self.storage.close()


RaftActor = ray.remote(num_cpus=0)(RaftReplica) if ray is not None else None


def start_raft_cluster(
    node_ids: Iterable[str],
    db_paths: Dict[str, str],
    state_factory: Callable[[], ReplicatedState] = CalendarState,
    namespace: str = DEFAULT_NAMESPACE,
    membership: Optional[Iterable[str]] = None,
    detached: bool = True,
    get_if_exists: bool = True,
    node_assignments: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Start one actor per node and return ``node_id -> actor handle``."""
    if ray is None or RaftActor is None:
        raise RuntimeError("raft: ray is not installed")
    started = list(node_ids)
    members = list(membership) if membership is not None else started
    assignments = dict(node_assignments or {})
    targets = [
        assignments[node_id]
        for node_id in started
        if assignments.get(node_id)
    ]
    if len(set(targets)) != len(targets):
        raise ValueError("raft: replica placement requires distinct Ray nodes")
    actors: Dict[str, Any] = {}
    for node_id in started:
        target_node = assignments.get(node_id)
        peers = [other for other in members if other != node_id]
        options: Dict[str, Any] = {"get_if_exists": get_if_exists}
        if detached:
            options["lifetime"] = "detached"
        if target_node:
            options.update(placement_options(target_node))
        actors[node_id] = create_named_actor(
            RaftActor,
            node_id,
            peers,
            db_paths[node_id],
            state_factory,
            namespace,
            DEFAULT_TRANSPORT_TIMEOUT,
            DEFAULT_ELECTION_TIMEOUT,
            DEFAULT_HEARTBEAT_INTERVAL,
            target_node,
            name=actor_name(node_id),
            namespace=namespace,
            start_method="status",
            wait_for_start=True,
            **options,
        )
    if actors:
        # Wait for every constructor to finish before the caller starts
        # elections; otherwise the first RPC can race actor creation.
        ray.get(
            [actor.status.remote() for actor in actors.values()],
            timeout=30.0,
        )
    return actors


def stop_raft_cluster(actors: Dict[str, Any]) -> None:
    """Close storage and kill every actor in ``actors``."""
    if ray is None:
        return
    for actor in actors.values():
        try:
            ray.get(actor.close.remote(), timeout=2.0)
        except Exception:
            pass
        try:
            ray.kill(actor)
        except Exception:
            pass
