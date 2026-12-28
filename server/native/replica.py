"""Native Raft replica runtime and its internal HTTP surface."""

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Response

from server.ray_app.consensus.codec import CodecError, decode, encode
from server.ray_app.consensus.messages import AppendEntries
from server.ray_app.consensus.node import NotLeaderError
from server.ray_app.consensus.transport import TransportError
from server.ray_app.logging_config import get_logger
from server.ray_app.http_security import (
    SecurityMiddleware,
    max_request_bytes_from_environment,
)
from server.ray_app.fsm import MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS
from server.ray_app.raft_actor import RaftReplica

from .auth import (
    ENV_INTERNAL_TOKEN,
    INTERNAL_TOKEN_HEADER,
    InternalAuth,
    normalize_internal_token,
    resolve_internal_auth,
)
from .config import DEFAULT_TICK_INTERVAL, ReplicaConfig
from .metrics import ReplicaMetrics
from .transport import transport_from_environment

MAX_ROUNDS = 8
MAX_SEND_WORKERS = 8
MAX_REPLICA_REQUEST_BYTES = max_request_bytes_from_environment(
    default=8 * 1024 * 1024,
    env_name="SDCAL_REPLICA_MAX_REQUEST_BYTES",
)


class ReplicaRuntime:
    """Own a replica, its tick thread and the lock serializing both."""

    def __init__(
        self,
        replica: Any,
        replica_id: str,
        tick_interval: float = DEFAULT_TICK_INTERVAL,
    ) -> None:
        """Initialize the runtime around one plain replica instance."""
        if tick_interval <= 0:
            raise ValueError("raft: replica tick interval must be positive")
        self.replica = replica
        self.replica_id = replica_id
        self.tick_interval = tick_interval
        self._lock = threading.RLock()
        self._applied_changed = threading.Condition(self._lock)
        self._last_observed_applied = self._applied_index()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._closed = False
        self._last_heartbeat: Optional[float] = None
        self._pool: Optional[ThreadPoolExecutor] = None
        self._pool_lock = threading.Lock()
        self.metrics = ReplicaMetrics()
        self.logger = get_logger("raft.replica")
        enable = getattr(replica, "enable_deferred_sends", None)
        if callable(enable):
            enable()

    def start(self) -> None:
        """Start the periodic tick thread once."""
        if self._closed:
            raise RuntimeError("raft: replica runtime is closed")
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop,
            name=f"raft-tick-{self.replica_id}",
            daemon=True,
        )
        self._thread.start()

    def _loop(self) -> None:
        """Advance the replica timer every configured interval."""
        while not self._stop.wait(self.tick_interval):
            try:
                self.tick()
            except Exception as exc:
                self.logger.warning(
                    "replica tick failed replica_id=%s reason=%r",
                    self.replica_id,
                    exc,
                )

    def tick(self) -> None:
        """Advance the replica, releasing the lock while RPCs are in flight."""
        started = time.monotonic()
        held = 0.0
        with self._lock:
            acquired = time.monotonic()
            try:
                self.replica.tick()
                outbound = self._drain_outbound()
            finally:
                finished = time.monotonic()
                held += finished - acquired
                self._observe_consensus()
                self._notify_applied()
        held = self._deliver_rounds(outbound, held)
        self.metrics.record_tick(
            acquired - started, held, time.monotonic() - started
        )

    def handle_message(self, message: Any) -> Any:
        """Handle one Raft RPC while holding the consensus lock."""
        started = time.monotonic()
        with self._lock:
            self.metrics.record_rpc_wait(time.monotonic() - started)
            if isinstance(message, AppendEntries):
                previous = self._last_heartbeat
                self._last_heartbeat = started
                if previous is not None:
                    self.metrics.record_heartbeat_gap(started - previous)
            try:
                reply = self.replica.handle_message(message)
                outbound = self._drain_outbound()
            finally:
                self._observe_consensus()
                self._notify_applied()
        if outbound:
            self._deliver_rounds(outbound, 0.0)
        return reply

    def propose(self, command: Dict[str, Any]) -> Any:
        """Propose a command and collect its result without holding the lock."""
        started = time.monotonic()
        held = 0.0
        index: Optional[int] = None
        term: Optional[int] = None
        with self._lock:
            acquired = time.monotonic()
            self.metrics.record_rpc_wait(acquired - started)
            try:
                propose_handle = getattr(self.replica, "propose_handle", None)
                if callable(propose_handle):
                    index, term, result = propose_handle(command)
                else:
                    result = self.replica.propose(command)
                outbound = self._drain_outbound()
            finally:
                held += time.monotonic() - acquired
                self._observe_consensus()
                self._notify_applied()
        self._deliver_rounds(outbound, held)
        if result is None and index is not None and term is not None:
            with self._lock:
                resolved = getattr(self.replica, "result_at", None)
                if callable(resolved):
                    result = resolved(index, term)
        return result

    def take_snapshot(self) -> bool:
        """Compact this replica's log while holding the consensus lock."""
        with self._lock:
            try:
                return self.replica.take_snapshot()
            finally:
                self._observe_consensus()

    def status(self) -> Dict[str, Any]:
        """Return the replica status while holding the consensus lock."""
        with self._lock:
            return self.replica.status()

    def state_snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Return the leader's calendar state while holding the lock."""
        with self._lock:
            return self.replica.state_snapshot(include_log)

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credentials while holding the lock."""
        with self._lock:
            return self.replica.accounts_snapshot()

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys under the lock."""
        with self._lock:
            method = getattr(self.replica, "device_keys_snapshot", None)
            if not callable(method):
                return {}
            return method(user_id)

    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = 0,
    ) -> Dict[str, Any]:
        """Wait briefly for an applied entry, then return one sync page."""
        if (
            not isinstance(wait_timeout, (int, float))
            or isinstance(wait_timeout, bool)
            or wait_timeout < 0
            or wait_timeout > MAX_SYNC_WAIT_SECONDS
        ):
            raise ValueError("invalid_sync_wait")
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise ValueError("invalid_sync_cursor")
        with self._applied_changed:
            if (
                not include_snapshot
                and self._applied_index() <= since
                and wait_timeout
            ):
                self._applied_changed.wait_for(
                    lambda: self._applied_index() > since,
                    timeout=wait_timeout,
                )
            return self.replica.sync(
                since, limit, user_id, include_snapshot
            )

    def _applied_index(self) -> int:
        """Read the applied index from the consensus status."""
        status_method = getattr(self.replica, "status", None)
        if not callable(status_method):
            return 0
        status = status_method()
        if not isinstance(status, dict):
            return 0
        index = status.get("last_applied", 0)
        return index if isinstance(index, int) and not isinstance(index, bool) else 0

    def _notify_applied(self) -> None:
        """Wake sync waiters only after the committed index advances."""
        index = self._applied_index()
        if index > self._last_observed_applied:
            self._last_observed_applied = index
            self._applied_changed.notify_all()

    def metrics_snapshot(self) -> Dict[str, Any]:
        """Return this replica's instrumented tick and RPC metrics."""
        with self._lock:
            transport = getattr(self.replica, "transport", None)
            errors = getattr(transport, "error_count", 0)
            snapshot = self.metrics.snapshot(errors)
            snapshot["replica_id"] = self.replica_id
            return snapshot

    def reset_metrics(self) -> None:
        """Reset metric samples and transport errors to a fresh baseline."""
        with self._lock:
            transport = getattr(self.replica, "transport", None)
            reset = getattr(transport, "reset_metrics", None)
            if callable(reset):
                reset()
            self._last_heartbeat = None
            self.metrics.reset()

    def close(self) -> None:
        """Stop the tick thread and close the replica exactly once."""
        if self._closed:
            return
        self._closed = True
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=max(1.0, self.tick_interval * 4))
            if thread.is_alive():
                self.logger.warning(
                    "replica tick thread did not stop replica_id=%s",
                    self.replica_id,
                )
        with self._pool_lock:
            pool = self._pool
            self._pool = None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)
        with self._lock:
            self.replica.close()

    def _drain_outbound(self) -> List[Any]:
        """Return every message the replica wants sent, if it defers sends."""
        take = getattr(self.replica, "take_outbound", None)
        if not callable(take):
            return []
        return list(take())

    def _deliver_rounds(self, outbound: List[Any], held: float) -> float:
        """Send queued messages unlocked and apply the replies under lock."""
        rounds = 0
        while outbound and rounds < MAX_ROUNDS:
            rounds += 1
            sendable = self._send_order(outbound)
            futures = [
                (message, self._pool_executor().submit(
                    self.replica.send_outbound, message
                ))
                for message in sendable
            ]
            deliveries: List[Tuple[str, str, Any]] = []
            # Collect in the original order so responses are applied
            # deterministically even though the HTTP sends overlap.
            for message, future in futures:
                try:
                    response = future.result()
                except TransportError:
                    continue
                deliveries.append((message.peer, message.kind, response))
            with self._lock:
                acquired = time.monotonic()
                try:
                    self.replica.deliver_all(deliveries)
                    outbound = self._drain_outbound()
                finally:
                    held += time.monotonic() - acquired
                    self._observe_consensus()
                    self._notify_applied()
        return held

    def _send_order(self, outbound: List[Any]) -> List[Any]:
        """Skip peers in cooldown and try healthy peers before failing ones."""
        transport = getattr(self.replica, "transport", None)
        blocked = getattr(transport, "is_blocked", None)
        degraded = getattr(transport, "is_degraded", None)
        sendable = [
            message
            for message in outbound
            if not (callable(blocked) and blocked(message.peer))
        ]
        if callable(degraded):
            # Stable sort: keep the Raft order inside each priority class and
            # never let a peer with recent failures delay a healthy heartbeat.
            sendable.sort(key=lambda message: degraded(message.peer))
        return sendable

    def _pool_executor(self) -> ThreadPoolExecutor:
        """Return the shared executor used to overlap outgoing Raft RPCs."""
        with self._pool_lock:
            if self._pool is None:
                self._pool = ThreadPoolExecutor(
                    max_workers=MAX_SEND_WORKERS,
                    thread_name_prefix=f"raft-send-{self.replica_id}",
                )
            return self._pool

    def _observe_consensus(self) -> None:
        """Record the node's term, leader and role for transition metrics."""
        node = getattr(self.replica, "node", None)
        if node is None:
            return
        self.metrics.observe(
            node.current_term, node.leader_id, node.role.value
        )


def _internal_token_from_config(config: ReplicaConfig) -> Optional[str]:
    """Resolve the outbound internal token from env or cluster secret file."""
    token = normalize_internal_token(os.environ.get(ENV_INTERNAL_TOKEN))
    if token is not None:
        return token
    path = config.internal_token_file
    if path is None or not path.is_file():
        return None
    try:
        token = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(
            f"raft: cannot read internal token file {path}: {exc}"
        ) from exc
    return token or None


def build_replica(
    config: ReplicaConfig,
    transport: Optional[Any] = None,
) -> RaftReplica:
    """Build the plain replica owned by a native process."""
    if transport is None:
        tls_values = (
            config.tls_ca_file,
            config.tls_cert_file,
            config.tls_key_file,
        )
        tls_kwargs = {}
        if any(value is not None for value in tls_values):
            if not all(value is not None for value in tls_values):
                raise ValueError(
                    "raft: replica TLS requires CA, certificate and key"
                )
            tls_kwargs = {
                "ca_file": config.tls_ca_file,
                "cert_file": config.tls_cert_file,
                "key_file": config.tls_key_file,
            }
        token = _internal_token_from_config(config)
        transport = transport_from_environment(
            config.peers,
            default_timeout=config.transport_timeout,
            default_failure_cooldown=config.failure_cooldown,
            internal_token=token,
            **tls_kwargs,
        )
    return RaftReplica(
        config.replica_id,
        sorted(config.peers),
        str(config.db_path),
        election_timeout=(
            config.election_timeout_low,
            config.election_timeout_high,
        ),
        heartbeat_interval=config.heartbeat_interval,
        transport=transport,
        snapshot_threshold=config.snapshot_threshold,
    )


def create_replica_app(
    runtime: ReplicaRuntime,
    internal_auth: Optional[InternalAuth] = None,
) -> FastAPI:
    """Create the internal HTTP application for one replica runtime."""
    if internal_auth is None:
        internal_auth = resolve_internal_auth()

    def require_internal_token(
        presented: Optional[str] = Header(
            default=None, alias=INTERNAL_TOKEN_HEADER
        ),
    ) -> None:
        """Require the configured shared secret on internal endpoints."""
        rejection = internal_auth.accepts(presented)
        if rejection == 401:
            raise HTTPException(
                status_code=401,
                detail={"reason": "internal_token_required"},
            )
        if rejection == 403:
            raise HTTPException(
                status_code=403,
                detail={"reason": "internal_token_invalid"},
            )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Start ticking on startup and release the replica on shutdown."""
        runtime.start()
        try:
            yield
        finally:
            runtime.close()

    app = FastAPI(
        title="SD Calendario replica",
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.add_middleware(
        SecurityMiddleware, max_body_bytes=MAX_REPLICA_REQUEST_BYTES
    )

    @app.get("/health")
    def health() -> Dict[str, str]:
        """Report process liveness without touching the consensus state."""
        return {"status": "ok", "replica_id": runtime.replica_id}

    @app.get("/status")
    def status(_: None = Depends(require_internal_token)) -> Dict[str, Any]:
        """Return the replica's current Raft status to trusted callers."""
        return runtime.status()

    @app.get("/metrics")
    def metrics(_: None = Depends(require_internal_token)) -> Dict[str, Any]:
        """Return tick, lock-wait and consensus-transition metrics."""
        return runtime.metrics_snapshot()

    @app.post("/metrics/reset")
    def metrics_reset(_: None = Depends(require_internal_token)) -> Dict[str, bool]:
        """Reset metrics so a test can measure one clean window."""
        runtime.reset_metrics()
        return {"reset": True}

    @app.post("/message")
    def message(
        payload: bytes = Body(..., media_type="application/octet-stream"),
        _: None = Depends(require_internal_token),
    ) -> Response:
        """Decode one Raft RPC, handle it and encode the reply."""
        try:
            incoming = decode(payload)
        except CodecError as exc:
            raise HTTPException(
                status_code=400, detail={"reason": str(exc)}
            ) from exc
        reply = runtime.handle_message(incoming)
        try:
            encoded = encode(reply)
        except CodecError as exc:
            raise HTTPException(
                status_code=500, detail={"reason": str(exc)}
            ) from exc
        return Response(content=encoded, media_type="application/octet-stream")

    @app.post("/propose")
    def propose(
        command: Dict[str, Any] = Body(...),
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Propose one client command on this replica."""
        try:
            result = runtime.propose(command)
        except NotLeaderError as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "reason": "raft: not the leader",
                    "leader_id": exc.leader_id,
                },
            ) from exc
        if result is None:
            raise HTTPException(
                status_code=503,
                detail={"reason": "raft: command not committed"},
            )
        return result

    @app.post("/snapshot")
    def snapshot(_: None = Depends(require_internal_token)) -> Dict[str, Any]:
        """Compact this replica's applied log into a snapshot."""
        taken = runtime.take_snapshot()
        return {"taken": taken, "status": runtime.status()}

    @app.get("/state")
    def state(
        include_log: bool = False,
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Return the leader-side calendar snapshot for cluster reads."""
        return runtime.state_snapshot(include_log)

    @app.get("/accounts")
    def accounts(
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        return runtime.accounts_snapshot()

    @app.get("/keys")
    def device_keys(
        user_id: Optional[str] = None,
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        return runtime.device_keys_snapshot(user_id)

    @app.get("/sync")
    def sync(
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = 0,
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        try:
            return runtime.sync(
                since, limit, user_id, include_snapshot, wait_timeout
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"reason": str(exc)}
            ) from exc

    return app
