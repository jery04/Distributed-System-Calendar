"""Native Raft replica runtime and its internal HTTP surface."""

import os  # Imports os for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from concurrent.futures import ThreadPoolExecutor  # Imports ThreadPoolExecutor from concurrent.futures for implementation support
from contextlib import asynccontextmanager  # Imports asynccontextmanager from contextlib for implementation support
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple  # Imports Any, AsyncIterator, Dict, List, Optional, Tuple from typing for implementation support

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Response  # Imports Body, Depends, FastAPI, Header, HTTPException, Response from fastapi for implementation support

from server.ray_app.consensus.codec import CodecError, decode, encode  # Imports CodecError, decode, encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import AppendEntries  # Imports AppendEntries from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.node import NotLeaderError  # Imports NotLeaderError from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support
from server.ray_app.logging_config import get_logger  # Imports get_logger from server.ray_app.logging_config for implementation support
from server.ray_app.http_security import (  # Imports SecurityMiddleware, max_request_bytes_from_environment from server.ray_app.http_security for implementation support
    SecurityMiddleware,
    max_request_bytes_from_environment,
)
from server.ray_app.fsm import MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS  # Imports MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS from server.ray_app.fsm for implementation support
from server.ray_app.raft_actor import RaftReplica  # Imports RaftReplica from server.ray_app.raft_actor for implementation support

from .auth import (  # Imports ENV_INTERNAL_TOKEN, INTERNAL_TOKEN_HEADER, InternalAuth, normalize_internal_token, resolve_internal_auth from auth for implementation support
    ENV_INTERNAL_TOKEN,
    INTERNAL_TOKEN_HEADER,
    InternalAuth,
    normalize_internal_token,
    resolve_internal_auth,
)
from .config import DEFAULT_TICK_INTERVAL, ReplicaConfig  # Imports DEFAULT_TICK_INTERVAL, ReplicaConfig from config for implementation support
from .metrics import ReplicaMetrics  # Imports ReplicaMetrics from metrics for implementation support
from .transport import transport_from_environment  # Imports transport_from_environment from transport for implementation support

MAX_ROUNDS = 8
MAX_SEND_WORKERS = 8
MAX_REPLICA_REQUEST_BYTES = max_request_bytes_from_environment(
    default=8 * 1024 * 1024,
    env_name="SDCAL_REPLICA_MAX_REQUEST_BYTES",
)


class ReplicaRuntime:
    """Own a replica, its tick thread and the lock serializing both."""

    # 0. Define a supporting implementation
    def __init__(
        self,
        replica: Any,
        replica_id: str,
        tick_interval: float = DEFAULT_TICK_INTERVAL,
    ) -> None:
        """Initialize the runtime around one plain replica instance."""
        # 0. Apply conditional handling
        if tick_interval <= 0:
            raise ValueError("raft: replica tick interval must be positive")
        # 1. Update or initialize state
        self.replica = replica
        # 2. Update or initialize state
        self.replica_id = replica_id
        # 3. Update or initialize state
        self.tick_interval = tick_interval
        # 4. Update or initialize state
        self._lock = threading.RLock()
        # 5. Update or initialize state
        self._applied_changed = threading.Condition(self._lock)
        # 6. Update or initialize state
        self._last_observed_applied = self._applied_index()
        # 7. Update or initialize state
        self._stop = threading.Event()
        # 8. Update or initialize typed state
        self._thread: Optional[threading.Thread] = None
        # 9. Update or initialize state
        self._closed = False
        # 10. Update or initialize typed state
        self._last_heartbeat: Optional[float] = None
        # 11. Update or initialize typed state
        self._pool: Optional[ThreadPoolExecutor] = None
        # 12. Update or initialize state
        self._pool_lock = threading.Lock()
        # 13. Update or initialize state
        self.metrics = ReplicaMetrics()
        # 14. Update or initialize state
        self.logger = get_logger("raft.replica")
        # 15. Update or initialize state
        enable = getattr(replica, "enable_deferred_sends", None)
        # 16. Apply conditional handling
        if callable(enable):
            enable()

    # 1. Define a supporting implementation
    def start(self) -> None:
        """Start the periodic tick thread once."""
        # 0. Apply conditional handling
        if self._closed:
            raise RuntimeError("raft: replica runtime is closed")
        # 1. Apply conditional handling
        if self._thread is not None and self._thread.is_alive():
            return
        # 2. Execute the operation
        self._stop.clear()
        # 3. Update or initialize state
        self._thread = threading.Thread(
            target=self._loop,
            name=f"raft-tick-{self.replica_id}",
            daemon=True,
        )
        # 4. Execute the operation
        self._thread.start()

    # 2. Define a supporting implementation
    def _loop(self) -> None:
        """Advance the replica timer every configured interval."""
        # 0. Repeat while the condition holds
        while not self._stop.wait(self.tick_interval):
            try:
                self.tick()
            except Exception as exc:
                self.logger.warning(
                    "replica tick failed replica_id=%s reason=%r",
                    self.replica_id,
                    exc,
                )

    # 3. Define a supporting implementation
    def tick(self) -> None:
        """Advance the replica, releasing the lock while RPCs are in flight."""
        # 0. Update or initialize state
        started = time.monotonic()
        # 1. Update or initialize state
        held = 0.0
        # 2. Use resources within a scoped context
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
        # 3. Update or initialize state
        held = self._deliver_rounds(outbound, held)
        # 4. Execute the operation
        self.metrics.record_tick(
            acquired - started, held, time.monotonic() - started
        )

    # 4. Define a supporting implementation
    def handle_message(self, message: Any) -> Any:
        """Handle one Raft RPC while holding the consensus lock."""
        # 0. Update or initialize state
        started = time.monotonic()
        # 1. Use resources within a scoped context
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
        # 2. Apply conditional handling
        if outbound:
            self._deliver_rounds(outbound, 0.0)
        # 3. Return the prepared result
        return reply

    # 5. Define a supporting implementation
    def propose(self, command: Dict[str, Any]) -> Any:
        """Propose a command and collect its result without holding the lock."""
        # 0. Update or initialize state
        started = time.monotonic()
        # 1. Update or initialize state
        held = 0.0
        # 2. Update or initialize typed state
        index: Optional[int] = None
        # 3. Update or initialize typed state
        term: Optional[int] = None
        # 4. Use resources within a scoped context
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
        # 5. Execute the operation
        self._deliver_rounds(outbound, held)
        # 6. Apply conditional handling
        if result is None and index is not None and term is not None:
            with self._lock:
                resolved = getattr(self.replica, "result_at", None)
                if callable(resolved):
                    result = resolved(index, term)
        # 7. Return the prepared result
        return result

    # 6. Define a supporting implementation
    def take_snapshot(self) -> bool:
        """Compact this replica's log while holding the consensus lock."""
        # 0. Use resources within a scoped context
        with self._lock:
            try:
                return self.replica.take_snapshot()
            finally:
                self._observe_consensus()

    # 7. Define a supporting implementation
    def status(self) -> Dict[str, Any]:
        """Return the replica status while holding the consensus lock."""
        # 0. Use resources within a scoped context
        with self._lock:
            return self.replica.status()

    # 8. Define a supporting implementation
    def state_snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Return the leader's calendar state while holding the lock."""
        # 0. Use resources within a scoped context
        with self._lock:
            return self.replica.state_snapshot(include_log)

    # 9. Define a supporting implementation
    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credentials while holding the lock."""
        # 0. Use resources within a scoped context
        with self._lock:
            return self.replica.accounts_snapshot()

    # 10. Define a supporting implementation
    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys under the lock."""
        # 0. Use resources within a scoped context
        with self._lock:
            method = getattr(self.replica, "device_keys_snapshot", None)
            if not callable(method):
                return {}
            return method(user_id)

    # 11. Define a supporting implementation
    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = 0,
    ) -> Dict[str, Any]:
        """Wait briefly for an applied entry, then return one sync page."""
        # 0. Apply conditional handling
        if (
            not isinstance(wait_timeout, (int, float))
            or isinstance(wait_timeout, bool)
            or wait_timeout < 0
            or wait_timeout > MAX_SYNC_WAIT_SECONDS
        ):
            raise ValueError("invalid_sync_wait")
        # 1. Apply conditional handling
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        # 2. Apply conditional handling
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise ValueError("invalid_sync_cursor")
        # 3. Use resources within a scoped context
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

    # 12. Define a supporting implementation
    def _applied_index(self) -> int:
        """Read the applied index from the consensus status."""
        # 0. Update or initialize state
        status_method = getattr(self.replica, "status", None)
        # 1. Apply conditional handling
        if not callable(status_method):
            return 0
        # 2. Update or initialize state
        status = status_method()
        # 3. Apply conditional handling
        if not isinstance(status, dict):
            return 0
        # 4. Update or initialize state
        index = status.get("last_applied", 0)
        # 5. Return the prepared result
        return index if isinstance(index, int) and not isinstance(index, bool) else 0

    # 13. Define a supporting implementation
    def _notify_applied(self) -> None:
        """Wake sync waiters only after the committed index advances."""
        # 0. Update or initialize state
        index = self._applied_index()
        # 1. Apply conditional handling
        if index > self._last_observed_applied:
            self._last_observed_applied = index
            self._applied_changed.notify_all()

    # 14. Define a supporting implementation
    def metrics_snapshot(self) -> Dict[str, Any]:
        """Return this replica's instrumented tick and RPC metrics."""
        # 0. Use resources within a scoped context
        with self._lock:
            transport = getattr(self.replica, "transport", None)
            errors = getattr(transport, "error_count", 0)
            snapshot = self.metrics.snapshot(errors)
            snapshot["replica_id"] = self.replica_id
            return snapshot

    # 15. Define a supporting implementation
    def reset_metrics(self) -> None:
        """Reset metric samples and transport errors to a fresh baseline."""
        # 0. Use resources within a scoped context
        with self._lock:
            transport = getattr(self.replica, "transport", None)
            reset = getattr(transport, "reset_metrics", None)
            if callable(reset):
                reset()
            self._last_heartbeat = None
            self.metrics.reset()

    # 16. Define a supporting implementation
    def close(self) -> None:
        """Stop the tick thread and close the replica exactly once."""
        # 0. Apply conditional handling
        if self._closed:
            return
        # 1. Update or initialize state
        self._closed = True
        # 2. Execute the operation
        self._stop.set()
        # 3. Update or initialize state
        thread = self._thread
        # 4. Apply conditional handling
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=max(1.0, self.tick_interval * 4))
            if thread.is_alive():
                self.logger.warning(
                    "replica tick thread did not stop replica_id=%s",
                    self.replica_id,
                )
        # 5. Use resources within a scoped context
        with self._pool_lock:
            pool = self._pool
            self._pool = None
        # 6. Apply conditional handling
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)
        # 7. Use resources within a scoped context
        with self._lock:
            self.replica.close()

    # 17. Define a supporting implementation
    def _drain_outbound(self) -> List[Any]:
        """Return every message the replica wants sent, if it defers sends."""
        # 0. Update or initialize state
        take = getattr(self.replica, "take_outbound", None)
        # 1. Apply conditional handling
        if not callable(take):
            return []
        # 2. Return the prepared result
        return list(take())

    # 18. Define a supporting implementation
    def _deliver_rounds(self, outbound: List[Any], held: float) -> float:
        """Send queued messages unlocked and apply the replies under lock."""
        # 0. Update or initialize state
        rounds = 0
        # 1. Repeat while the condition holds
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
        # 2. Return the prepared result
        return held

    # 19. Define a supporting implementation
    def _send_order(self, outbound: List[Any]) -> List[Any]:
        """Skip peers in cooldown and try healthy peers before failing ones."""
        # 0. Update or initialize state
        transport = getattr(self.replica, "transport", None)
        # 1. Update or initialize state
        blocked = getattr(transport, "is_blocked", None)
        # 2. Update or initialize state
        degraded = getattr(transport, "is_degraded", None)
        # 3. Update or initialize state
        sendable = [
            message
            for message in outbound
            if not (callable(blocked) and blocked(message.peer))
        ]
        # 4. Apply conditional handling
        if callable(degraded):
            # Stable sort: keep the Raft order inside each priority class and
            # never let a peer with recent failures delay a healthy heartbeat.
            sendable.sort(key=lambda message: degraded(message.peer))
        # 5. Return the prepared result
        return sendable

    # 20. Define a supporting implementation
    def _pool_executor(self) -> ThreadPoolExecutor:
        """Return the shared executor used to overlap outgoing Raft RPCs."""
        # 0. Use resources within a scoped context
        with self._pool_lock:
            if self._pool is None:
                self._pool = ThreadPoolExecutor(
                    max_workers=MAX_SEND_WORKERS,
                    thread_name_prefix=f"raft-send-{self.replica_id}",
                )
            return self._pool

    # 21. Define a supporting implementation
    def _observe_consensus(self) -> None:
        """Record the node's term, leader and role for transition metrics."""
        # 0. Update or initialize state
        node = getattr(self.replica, "node", None)
        # 1. Apply conditional handling
        if node is None:
            return
        # 2. Execute the operation
        self.metrics.observe(
            node.current_term, node.leader_id, node.role.value
        )


def _internal_token_from_config(config: ReplicaConfig) -> Optional[str]:
    """Resolve the outbound internal token from env or cluster secret file."""
    # 0. Update or initialize state
    token = normalize_internal_token(os.environ.get(ENV_INTERNAL_TOKEN))
    # 1. Apply conditional handling
    if token is not None:
        return token
    # 2. Update or initialize state
    path = config.internal_token_file
    # 3. Apply conditional handling
    if path is None or not path.is_file():
        return None
    # 4. Handle guarded operations and failures
    try:
        token = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(
            f"raft: cannot read internal token file {path}: {exc}"
        ) from exc
    # 5. Return the prepared result
    return token or None


def build_replica(
    config: ReplicaConfig,
    transport: Optional[Any] = None,
) -> RaftReplica:
    """Build the plain replica owned by a native process."""
    # 0. Apply conditional handling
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
    # 1. Return the prepared result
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
    # 0. Apply conditional handling
    if internal_auth is None:
        internal_auth = resolve_internal_auth()

    # 1. Define a supporting implementation
    def require_internal_token(
        presented: Optional[str] = Header(
            default=None, alias=INTERNAL_TOKEN_HEADER
        ),
    ) -> None:
        """Require the configured shared secret on internal endpoints."""
        # 0. Update or initialize state
        rejection = internal_auth.accepts(presented)
        # 1. Apply conditional handling
        if rejection == 401:
            raise HTTPException(
                status_code=401,
                detail={"reason": "internal_token_required"},
            )
        # 2. Apply conditional handling
        if rejection == 403:
            raise HTTPException(
                status_code=403,
                detail={"reason": "internal_token_invalid"},
            )

    @asynccontextmanager
    # 2. Define an asynchronous supporting implementation
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Start ticking on startup and release the replica on shutdown."""
        # 0. Execute the operation
        runtime.start()
        # 1. Handle guarded operations and failures
        try:
            yield
        finally:
            runtime.close()

    # 3. Update or initialize state
    app = FastAPI(
        title="SD Calendario replica",
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    # 4. Execute the operation
    app.add_middleware(
        SecurityMiddleware, max_body_bytes=MAX_REPLICA_REQUEST_BYTES
    )

    @app.get("/health")
    # 5. Define a supporting implementation
    def health() -> Dict[str, str]:
        """Report process liveness without touching the consensus state."""
        # 0. Return the prepared result
        return {"status": "ok", "replica_id": runtime.replica_id}

    @app.get("/status")
    # 6. Define a supporting implementation
    def status(_: None = Depends(require_internal_token)) -> Dict[str, Any]:
        """Return the replica's current Raft status to trusted callers."""
        # 0. Return the prepared result
        return runtime.status()

    @app.get("/metrics")
    # 7. Define a supporting implementation
    def metrics(_: None = Depends(require_internal_token)) -> Dict[str, Any]:
        """Return tick, lock-wait and consensus-transition metrics."""
        # 0. Return the prepared result
        return runtime.metrics_snapshot()

    @app.post("/metrics/reset")
    # 8. Define a supporting implementation
    def metrics_reset(_: None = Depends(require_internal_token)) -> Dict[str, bool]:
        """Reset metrics so a test can measure one clean window."""
        # 0. Execute the operation
        runtime.reset_metrics()
        # 1. Return the prepared result
        return {"reset": True}

    @app.post("/message")
    # 9. Define a supporting implementation
    def message(
        payload: bytes = Body(..., media_type="application/octet-stream"),
        _: None = Depends(require_internal_token),
    ) -> Response:
        """Decode one Raft RPC, handle it and encode the reply."""
        # 0. Handle guarded operations and failures
        try:
            incoming = decode(payload)
        except CodecError as exc:
            raise HTTPException(
                status_code=400, detail={"reason": str(exc)}
            ) from exc
        # 1. Update or initialize state
        reply = runtime.handle_message(incoming)
        # 2. Handle guarded operations and failures
        try:
            encoded = encode(reply)
        except CodecError as exc:
            raise HTTPException(
                status_code=500, detail={"reason": str(exc)}
            ) from exc
        # 3. Return the prepared result
        return Response(content=encoded, media_type="application/octet-stream")

    @app.post("/propose")
    # 10. Define a supporting implementation
    def propose(
        command: Dict[str, Any] = Body(...),
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Propose one client command on this replica."""
        # 0. Handle guarded operations and failures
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
        # 1. Apply conditional handling
        if result is None:
            raise HTTPException(
                status_code=503,
                detail={"reason": "raft: command not committed"},
            )
        # 2. Return the prepared result
        return result

    @app.post("/snapshot")
    # 11. Define a supporting implementation
    def snapshot(_: None = Depends(require_internal_token)) -> Dict[str, Any]:
        """Compact this replica's applied log into a snapshot."""
        # 0. Update or initialize state
        taken = runtime.take_snapshot()
        # 1. Return the prepared result
        return {"taken": taken, "status": runtime.status()}

    @app.get("/state")
    # 12. Define a supporting implementation
    def state(
        include_log: bool = False,
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Return the leader-side calendar snapshot for cluster reads."""
        # 0. Return the prepared result
        return runtime.state_snapshot(include_log)

    @app.get("/accounts")
    # 13. Define a supporting implementation
    def accounts(
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        # 0. Return the prepared result
        return runtime.accounts_snapshot()

    @app.get("/keys")
    # 14. Define a supporting implementation
    def device_keys(
        user_id: Optional[str] = None,
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        # 0. Return the prepared result
        return runtime.device_keys_snapshot(user_id)

    @app.get("/sync")
    # 15. Define a supporting implementation
    def sync(
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = 0,
        _: None = Depends(require_internal_token),
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        # 0. Handle guarded operations and failures
        try:
            return runtime.sync(
                since, limit, user_id, include_snapshot, wait_timeout
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"reason": str(exc)}
            ) from exc

    # 16. Return the prepared result
    return app
