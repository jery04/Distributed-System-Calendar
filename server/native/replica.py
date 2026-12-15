"""Native Raft replica runtime and its internal HTTP surface."""

import threading
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, Optional

from fastapi import Body, FastAPI, HTTPException, Response

from server.ray_app.consensus.codec import CodecError, decode, encode
from server.ray_app.consensus.node import NotLeaderError
from server.ray_app.logging_config import get_logger
from server.ray_app.raft_actor import RaftReplica

from .config import DEFAULT_TICK_INTERVAL, ReplicaConfig
from .metrics import ReplicaMetrics
from .transport import transport_from_environment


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
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._closed = False
        self.metrics = ReplicaMetrics()
        self.logger = get_logger("raft.replica")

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
        """Advance the replica once while holding the consensus lock."""
        started = time.monotonic()
        with self._lock:
            acquired = time.monotonic()
            try:
                self.replica.tick()
            finally:
                finished = time.monotonic()
                self.metrics.record_tick(
                    acquired - started, finished - acquired
                )
                self._observe_consensus()

    def handle_message(self, message: Any) -> Any:
        """Handle one Raft RPC while holding the consensus lock."""
        started = time.monotonic()
        with self._lock:
            self.metrics.record_rpc_wait(time.monotonic() - started)
            try:
                return self.replica.handle_message(message)
            finally:
                self._observe_consensus()

    def propose(self, command: Dict[str, Any]) -> Any:
        """Propose a command on this replica while holding the consensus lock."""
        started = time.monotonic()
        with self._lock:
            self.metrics.record_rpc_wait(time.monotonic() - started)
            try:
                return self.replica.propose(command)
            finally:
                self._observe_consensus()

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
        with self._lock:
            self.replica.close()

    def _observe_consensus(self) -> None:
        """Record the node's term, leader and role for transition metrics."""
        node = getattr(self.replica, "node", None)
        if node is None:
            return
        self.metrics.observe(
            node.current_term, node.leader_id, node.role.value
        )


def build_replica(
    config: ReplicaConfig,
    transport: Optional[Any] = None,
) -> RaftReplica:
    """Build the plain replica owned by a native process."""
    if transport is None:
        transport = transport_from_environment(config.peers)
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


def create_replica_app(runtime: ReplicaRuntime) -> FastAPI:
    """Create the internal HTTP application for one replica runtime."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        """Start ticking on startup and release the replica on shutdown."""
        runtime.start()
        try:
            yield
        finally:
            runtime.close()

    app = FastAPI(title="SD Calendario replica", lifespan=lifespan)

    @app.get("/health")
    def health() -> Dict[str, str]:
        """Report process liveness without touching the consensus state."""
        return {"status": "ok", "replica_id": runtime.replica_id}

    @app.get("/status")
    def status() -> Dict[str, Any]:
        """Return the replica's current Raft status."""
        return runtime.status()

    @app.get("/metrics")
    def metrics() -> Dict[str, Any]:
        """Return tick, lock-wait and consensus-transition metrics."""
        return runtime.metrics_snapshot()

    @app.post("/metrics/reset")
    def metrics_reset() -> Dict[str, bool]:
        """Reset metrics so a test can measure one clean window."""
        runtime.reset_metrics()
        return {"reset": True}

    @app.post("/message")
    def message(
        payload: bytes = Body(..., media_type="application/octet-stream"),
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
    def propose(command: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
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
    def snapshot() -> Dict[str, Any]:
        """Compact this replica's applied log into a snapshot."""
        taken = runtime.take_snapshot()
        return {"taken": taken, "status": runtime.status()}

    return app
