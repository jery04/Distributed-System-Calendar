"""Native Raft replica runtime and its internal HTTP surface."""

import threading
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, Optional

from fastapi import FastAPI, HTTPException, Request, Response

from server.ray_app.consensus.codec import CodecError, decode, encode
from server.ray_app.consensus.transport import TransportError
from server.ray_app.logging_config import get_logger
from server.ray_app.raft_actor import RaftReplica

from .config import DEFAULT_TICK_INTERVAL, ReplicaConfig


class PendingNativeTransport:
    """Temporal: sustituido por NativeTransport en T4."""

    def send(self, source: str, target: str, message: Any) -> Any:
        """Reject RPCs until the native transport is introduced in T4."""
        raise TransportError(
            "raft: native transport is not configured "
            f"({source} -> {target})"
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
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._closed = False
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
        with self._lock:
            self.replica.tick()

    def handle_message(self, message: Any) -> Any:
        """Handle one Raft RPC while holding the consensus lock."""
        with self._lock:
            return self.replica.handle_message(message)

    def status(self) -> Dict[str, Any]:
        """Return the replica status while holding the consensus lock."""
        with self._lock:
            return self.replica.status()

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


def build_replica(
    config: ReplicaConfig,
    transport: Optional[Any] = None,
) -> RaftReplica:
    """Build the plain replica owned by a native process."""
    return RaftReplica(
        config.replica_id,
        sorted(config.peers),
        str(config.db_path),
        transport=(
            transport
            if transport is not None
            else PendingNativeTransport()
        ),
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

    @app.post("/message")
    async def message(request: Request) -> Response:
        """Decode one Raft RPC, handle it and encode the reply."""
        body = await request.body()
        try:
            incoming = decode(body)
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

    return app
