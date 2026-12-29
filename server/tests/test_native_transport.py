"""Tests for the synchronous native HTTP transport."""

import socket  # Imports socket for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # Imports BaseHTTPRequestHandler, ThreadingHTTPServer from http.server for implementation support

import pytest  # Imports pytest for implementation support

from server.native.auth import ENV_INTERNAL_TOKEN, INTERNAL_TOKEN_HEADER  # Imports ENV_INTERNAL_TOKEN, INTERNAL_TOKEN_HEADER from server.native.auth for implementation support
from server.native.config import build_config  # Imports build_config from server.native.config for implementation support
from server.native.replica import build_replica  # Imports build_replica from server.native.replica for implementation support
from server.native.transport import (  # Imports DEFAULT_FAILURE_COOLDOWN, DEFAULT_FAILURE_THRESHOLD, DEFAULT_TIMEOUT, ENV_FAILURE_COOLDOWN, ENV_FAILURE_THRESHOLD, ENV_TIMEOUT, NativeTransport, transport_from_environment from server.native.transport for implementation support
    DEFAULT_FAILURE_COOLDOWN,
    DEFAULT_FAILURE_THRESHOLD,
    DEFAULT_TIMEOUT,
    ENV_FAILURE_COOLDOWN,
    ENV_FAILURE_THRESHOLD,
    ENV_TIMEOUT,
    NativeTransport,
    transport_from_environment,
)
from server.ray_app.consensus.codec import decode, encode  # Imports decode, encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import (  # Imports InstallSnapshot, InstallSnapshotResponse, PreVote, PreVoteResponse from server.ray_app.consensus.messages for implementation support
    InstallSnapshot,
    InstallSnapshotResponse,
    PreVote,
    PreVoteResponse,
)
from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support


def free_port():
    """Return a currently available localhost TCP port."""
    # 0. Use resources within a scoped context
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class FakePeer:
    """Local HTTP peer that records and controls its Raft RPC replies."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Create a peer bound to an ephemeral localhost port."""
        # 0. Update or initialize state
        self.requests = 0
        # 1. Update or initialize state
        self.status = 200
        # 2. Update or initialize state
        self.delay = 0.0
        # 3. Update or initialize state
        self.reply = PreVoteResponse(0, True)
        # 4. Update or initialize state
        self.received = []
        # 5. Update or initialize state
        self.headers = []
        # 6. Update or initialize state
        self._lock = threading.Lock()
        # 7. Update or initialize state
        owner = self

        # 8. Define a supporting data or behavior type
        class Handler(BaseHTTPRequestHandler):
            """Describe what Handler class does.
            """
            # 0. Define a supporting implementation
            def do_POST(self):
                """Read one encoded Raft message and answer with the reply."""
                # 0. Update or initialize state
                length = int(self.headers.get("content-length", "0"))
                # 1. Update or initialize state
                body = self.rfile.read(length)
                # 2. Use resources within a scoped context
                with owner._lock:
                    owner.requests += 1
                    owner.received.append(decode(body))
                    owner.headers.append(dict(self.headers.items()))
                    status = owner.status
                    delay = owner.delay
                    reply = owner.reply
                # 3. Apply conditional handling
                if delay:
                    time.sleep(delay)
                # 4. Update or initialize state
                payload = encode(reply) if status == 200 else b"{}"
                # 5. Execute the operation
                self.send_response(status)
                # 6. Execute the operation
                self.send_header("content-type", "application/octet-stream")
                # 7. Execute the operation
                self.send_header("content-length", str(len(payload)))
                # 8. Execute the operation
                self.end_headers()
                # 9. Handle guarded operations and failures
                try:
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            # 1. Define a supporting implementation
            def log_message(self, *args):
                """Keep test output free of per-request access logs."""

        # 9. Update or initialize state
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # 10. Update or initialize state
        self._server.daemon_threads = True
        # 11. Update or initialize state
        self._thread = threading.Thread(
            target=self._server.serve_forever, daemon=True
        )

    @property
    # 1. Define a supporting implementation
    def url(self):
        """Return the base URL of this peer."""
        # 0. Update or initialize state
        host, port = self._server.server_address
        # 1. Return the prepared result
        return f"http://{host}:{port}"

    # 2. Define a supporting implementation
    def start(self):
        """Start serving in a background thread."""
        # 0. Execute the operation
        self._thread.start()
        # 1. Return the prepared result
        return self

    # 3. Define a supporting implementation
    def stop(self):
        """Stop the HTTP server and wait for its thread."""
        # 0. Execute the operation
        self._server.shutdown()
        # 1. Execute the operation
        self._server.server_close()
        # 2. Execute the operation
        self._thread.join(timeout=5)

    # 4. Define a supporting implementation
    def snapshot(self):
        """Return the request count and received messages atomically."""
        # 0. Use resources within a scoped context
        with self._lock:
            return self.requests, list(self.received)

    # 5. Define a supporting implementation
    def sent_headers(self):
        """Return lower-cased copies of the headers seen on each request."""
        # 0. Use resources within a scoped context
        with self._lock:
            return [
                {key.lower(): value for key, value in headers.items()}
                for headers in self.headers
            ]

    # 6. Define a supporting implementation
    def __enter__(self):
        """Start the peer when entering a context."""
        # 0. Return the prepared result
        return self.start()

    # 7. Define a supporting implementation
    def __exit__(self, *exc_info):
        """Stop the peer when leaving a context."""
        # 0. Execute the operation
        self.stop()


def test_transport_round_trips_messages_over_http():
    """Verify that sends are encoded, delivered and decoded back."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        transport = NativeTransport({"n1": peer.url}, timeout=0.5)

        reply = transport.send("n0", "n1", PreVote(1, "n0", 0, 0))

        assert reply == PreVoteResponse(0, True)
        requests, received = peer.snapshot()
        assert requests == 1
        assert received == [PreVote(1, "n0", 0, 0)]


def test_transport_sends_the_internal_token_header():
    """Verify peers receive the configured shared secret on every RPC."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=0.5,
            internal_token="raft-shared-secret",
        )

        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))

        headers = peer.sent_headers()
        assert headers[0][INTERNAL_TOKEN_HEADER.lower()] == "raft-shared-secret"


def test_transport_reads_the_internal_token_from_the_environment(monkeypatch):
    """Verify replica RPCs use the same environment secret as the server."""
    # 0. Execute the operation
    monkeypatch.setenv(ENV_INTERNAL_TOKEN, "  raft-env-secret  ")

    # 1. Update or initialize state
    transport = transport_from_environment({})

    # 2. Validate the expected condition
    assert transport.internal_token == "raft-env-secret"


def test_transport_preserves_binary_snapshots():
    """Verify that snapshot bytes survive the HTTP round trip unchanged."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        peer.reply = InstallSnapshotResponse(2, True)
        transport = NativeTransport({"n1": peer.url}, timeout=0.5)
        snapshot = InstallSnapshot(2, "n0", 7, 2, bytes(range(256)))

        reply = transport.send("n0", "n1", snapshot)

        assert reply == InstallSnapshotResponse(2, True)
        _, received = peer.snapshot()
        assert received == [snapshot]
        assert received[0].data == bytes(range(256))


def test_transport_reports_connection_refused():
    """Verify that an unreachable peer raises TransportError."""
    # 0. Update or initialize state
    port = free_port()
    # 1. Update or initialize state
    transport = NativeTransport(
        {"n1": f"http://127.0.0.1:{port}"}, timeout=0.2
    )

    # 2. Use resources within a scoped context
    with pytest.raises(TransportError, match="n1"):
        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))


def test_transport_times_out_on_a_slow_peer():
    """Verify that a peer slower than the timeout raises promptly."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        peer.delay = 1.0
        transport = NativeTransport({"n1": peer.url}, timeout=0.05)

        started = time.monotonic()
        with pytest.raises(TransportError, match="n1"):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        elapsed = time.monotonic() - started

        assert elapsed < 0.5


def test_transport_reports_http_error_status():
    """Verify that a non-success HTTP status becomes a TransportError."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        peer.status = 500
        transport = NativeTransport({"n1": peer.url}, timeout=0.5)

        with pytest.raises(TransportError, match="n1"):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))


def test_transport_cools_down_after_two_failures_and_recovers():
    """Verify the two-failure threshold, silent cooldown and recovery."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        peer.status = 500
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=0.2,
            failure_threshold=2,
            failure_cooldown=0.2,
        )

        for _ in range(2):
            with pytest.raises(TransportError):
                transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert peer.snapshot()[0] == 2

        peer.status = 200
        with pytest.raises(TransportError, match="marked as down"):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert peer.snapshot()[0] == 2

        time.sleep(0.3)
        reply = transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert reply == PreVoteResponse(0, True)
        assert peer.snapshot()[0] == 3


def test_transport_reports_cooling_down_and_degraded_peers():
    """Verify the runtime can ask which peers are blocked or failing."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        peer.status = 500
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=0.2,
            failure_threshold=2,
            failure_cooldown=0.2,
        )
        assert transport.is_blocked("n1") is False
        assert transport.is_degraded("n1") is False

        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert transport.is_blocked("n1") is False
        assert transport.is_degraded("n1") is True

        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
        assert transport.is_blocked("n1") is True
        assert transport.is_degraded("n1") is True

        time.sleep(0.3)
        assert transport.is_blocked("n1") is False
        assert transport.is_degraded("n1") is False

        assert NativeTransport({}).is_degraded("n2") is False


def test_success_clears_the_failure_count():
    """Verify that a successful reply resets previous failures."""
    # 0. Use resources within a scoped context
    with FakePeer() as peer:
        transport = NativeTransport(
            {"n1": peer.url},
            timeout=0.2,
            failure_threshold=2,
            failure_cooldown=60.0,
        )

        peer.status = 500
        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))

        peer.status = 200
        assert transport.send(
            "n0", "n1", PreVote(1, "n0", 0, 0)
        ) == PreVoteResponse(0, True)

        peer.status = 500
        with pytest.raises(TransportError):
            transport.send("n0", "n1", PreVote(1, "n0", 0, 0))

        peer.status = 200
        assert transport.send(
            "n0", "n1", PreVote(1, "n0", 0, 0)
        ) == PreVoteResponse(0, True)


def test_unknown_peer_is_a_transport_error_and_accumulates_failures():
    """Verify that an unmapped target fails and can enter cooldown."""
    # 0. Update or initialize state
    transport = NativeTransport(
        {}, failure_threshold=1, failure_cooldown=60.0
    )

    # 1. Use resources within a scoped context
    with pytest.raises(TransportError, match="unknown peer"):
        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
    # 2. Use resources within a scoped context
    with pytest.raises(TransportError, match="marked as down"):
        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))


def test_transport_policy_comes_from_the_environment(monkeypatch):
    """Verify that timeout and failure policy are configurable via env."""
    # 0. Execute the operation
    monkeypatch.setenv(ENV_TIMEOUT, "0.25")
    # 1. Execute the operation
    monkeypatch.setenv(ENV_FAILURE_THRESHOLD, "3")
    # 2. Execute the operation
    monkeypatch.setenv(ENV_FAILURE_COOLDOWN, "1.5")

    # 3. Update or initialize state
    transport = transport_from_environment({"n1": "http://127.0.0.1:8091"})

    # 4. Validate the expected condition
    assert transport.timeout == 0.25
    # 5. Validate the expected condition
    assert transport.failure_threshold == 3
    # 6. Validate the expected condition
    assert transport.failure_cooldown == 1.5
    # 7. Validate the expected condition
    assert transport.peers == {"n1": "http://127.0.0.1:8091"}


def test_transport_defaults_match_the_documented_values():
    """Verify that defaults preserve the documented timings."""
    # 0. Update or initialize state
    transport = transport_from_environment({}, environ={})

    # 1. Validate the expected condition
    assert transport.timeout == DEFAULT_TIMEOUT == 0.1
    # 2. Validate the expected condition
    assert transport.failure_threshold == DEFAULT_FAILURE_THRESHOLD == 2
    # 3. Validate the expected condition
    assert transport.failure_cooldown == DEFAULT_FAILURE_COOLDOWN == 0.5


@pytest.mark.parametrize(
    "name,value",
    [
        (ENV_TIMEOUT, "0"),
        (ENV_TIMEOUT, "nan"),
        (ENV_FAILURE_THRESHOLD, "0"),
        (ENV_FAILURE_THRESHOLD, "2.5"),
        (ENV_FAILURE_COOLDOWN, "-0.1"),
    ],
)
def test_invalid_transport_policy_is_rejected(monkeypatch, name, value):
    """Verify that invalid transport settings fail at startup."""
    # 0. Execute the operation
    monkeypatch.setenv(name, value)

    # 1. Use resources within a scoped context
    with pytest.raises(ValueError, match="raft:"):
        transport_from_environment({})


@pytest.mark.parametrize(
    "address",
    ["127.0.0.1:8090", "ftp://127.0.0.1:8090", "http://"],
)
def test_invalid_peer_address_is_rejected(address):
    """Verify that peers must be explicit HTTP endpoints."""
    # 0. Use resources within a scoped context
    with pytest.raises(ValueError, match="raft:"):
        NativeTransport({"n1": address})


def test_reset_forgets_failures_for_one_peer():
    """Verify that reset clears both the counter and the cooldown."""
    # 0. Update or initialize state
    transport = NativeTransport(
        {}, failure_threshold=1, failure_cooldown=60.0
    )

    # 1. Use resources within a scoped context
    with pytest.raises(TransportError):
        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))
    # 2. Use resources within a scoped context
    with pytest.raises(TransportError, match="marked as down"):
        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))

    # 3. Execute the operation
    transport.reset("n1")

    # 4. Use resources within a scoped context
    with pytest.raises(TransportError, match="unknown peer"):
        transport.send("n0", "n1", PreVote(1, "n0", 0, 0))


def test_build_replica_uses_the_native_transport(monkeypatch, tmp_path):
    """Verify that the replica process wires peers into NativeTransport."""
    # 0. Execute the operation
    monkeypatch.setenv(ENV_TIMEOUT, "0.2")
    # 1. Execute the operation
    monkeypatch.setenv(ENV_INTERNAL_TOKEN, "replica-shared-secret")
    # 2. Update or initialize state
    config = build_config(
        replica_id="n0",
        peers={"n1": "http://127.0.0.1:8091", "n2": "http://127.0.0.1:8092"},
        data_dir=str(tmp_path),
        host="127.0.0.1",
        port=8090,
        tick_interval=0.05,
    )

    # 3. Update or initialize state
    replica = build_replica(config)
    # 4. Handle guarded operations and failures
    try:
        assert isinstance(replica.transport, NativeTransport)
        assert replica.transport.peers == {
            "n1": "http://127.0.0.1:8091",
            "n2": "http://127.0.0.1:8092",
        }
        assert replica.transport.timeout == 0.2
        assert replica.transport.internal_token == "replica-shared-secret"
    finally:
        replica.close()
