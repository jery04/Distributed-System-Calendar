"""Tests for native replica metrics, endpoints and threaded HTTP serving."""

import inspect  # Imports inspect for implementation support
import socket  # Imports socket for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import httpx  # Imports httpx for implementation support
import pytest  # Imports pytest for implementation support
import uvicorn  # Imports uvicorn for implementation support
from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

from server.native.metrics import ReplicaMetrics  # Imports ReplicaMetrics from server.native.metrics for implementation support
from server.native.auth import InternalAuth  # Imports InternalAuth from server.native.auth for implementation support
from server.native.replica import ReplicaRuntime, create_replica_app  # Imports ReplicaRuntime, create_replica_app from server.native.replica for implementation support
from server.ray_app.consensus.codec import encode  # Imports encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import AppendEntries, PreVote, PreVoteResponse  # Imports AppendEntries, PreVote, PreVoteResponse from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.node import NotLeaderError  # Imports NotLeaderError from server.ray_app.consensus.node for implementation support


class FakeNode:
    """Minimal consensus node exposing the fields metrics observe."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize a stable leader state."""
        # 0. Update or initialize state
        self.current_term = 3
        # 1. Update or initialize state
        self.leader_id = "n0"
        # 2. Update or initialize state
        self.role = SimpleNamespace(value="leader")


class InstrumentedReplica:
    """Replica double that counts calls and returns canned results."""

    # 0. Define a supporting implementation
    def __init__(self, result=None, error=None):
        """Initialize the fake replica with one canned proposal outcome."""
        # 0. Update or initialize state
        self.node = FakeNode()
        # 1. Update or initialize state
        self.result = result
        # 2. Update or initialize state
        self.error = error
        # 3. Update or initialize state
        self.ticks = 0
        # 4. Update or initialize state
        self.messages = []
        # 5. Update or initialize state
        self.proposals = []
        # 6. Update or initialize state
        self.snapshots = 0
        # 7. Update or initialize state
        self.closed = False
        # 8. Update or initialize state
        self.transport = SimpleNamespace(error_count=4)

    # 1. Define a supporting implementation
    def tick(self):
        """Count one tick."""
        # 0. Apply an in-place state update
        self.ticks += 1

    # 2. Define a supporting implementation
    def handle_message(self, message):
        """Record one message and return a fixed reply."""
        # 0. Execute the operation
        self.messages.append(message)
        # 1. Return the prepared result
        return PreVoteResponse(3, True)

    # 3. Define a supporting implementation
    def propose(self, command):
        """Record one command and return or raise the configured outcome."""
        # 0. Execute the operation
        self.proposals.append(command)
        # 1. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 2. Return the prepared result
        return self.result

    # 4. Define a supporting implementation
    def take_snapshot(self):
        """Count one snapshot request."""
        # 0. Apply an in-place state update
        self.snapshots += 1
        # 1. Return the prepared result
        return True

    # 5. Define a supporting implementation
    def status(self):
        """Return a status payload derived from the fake node."""
        # 0. Return the prepared result
        return {
            "node_id": "n0",
            "role": self.node.role.value,
            "term": self.node.current_term,
            "leader_id": self.node.leader_id,
        }

    # 6. Define a supporting implementation
    def close(self):
        """Mark the fake as closed."""
        # 0. Update or initialize state
        self.closed = True


def test_metric_summaries_use_nearest_rank_percentiles():
    """Verify count, p50, p99 and max for a known sample."""
    # 0. Update or initialize state
    metrics = ReplicaMetrics()
    # 1. Iterate through the items
    for value in range(1, 101):
        metrics.record_tick(0.0, 0.5, float(value))
    # 2. Execute the operation
    metrics.record_rpc_wait(0.2)

    # 3. Update or initialize state
    snapshot = metrics.snapshot(transport_errors=7)

    # 4. Validate the expected condition
    assert snapshot["tick"]["count"] == 100
    # 5. Validate the expected condition
    assert snapshot["tick"]["p50"] == 50.0
    # 6. Validate the expected condition
    assert snapshot["tick"]["p99"] == 99.0
    # 7. Validate the expected condition
    assert snapshot["tick"]["max"] == 100.0
    # 8. Validate the expected condition
    assert snapshot["tick_lock_held"]["max"] == 0.5
    # 9. Validate the expected condition
    assert snapshot["rpc_lock_wait"]["max"] == 0.2
    # 10. Validate the expected condition
    assert snapshot["transport_errors"] == 7


def test_metric_reset_keeps_the_current_state_as_baseline():
    """Verify that reset clears samples but not the transition baseline."""
    # 0. Update or initialize state
    metrics = ReplicaMetrics()
    # 1. Execute the operation
    metrics.observe(1, None, "follower")
    # 2. Execute the operation
    metrics.observe(2, "n1", "leader")
    # 3. Execute the operation
    metrics.observe(2, "n1", "leader")
    # 4. Execute the operation
    metrics.record_tick(0.0, 0.0, 0.1)

    # 5. Validate the expected condition
    assert metrics.snapshot()["term_changes"] == 1
    # 6. Validate the expected condition
    assert metrics.snapshot()["leader_changes"] == 1

    # 7. Execute the operation
    metrics.reset()
    # 8. Update or initialize state
    snapshot = metrics.snapshot()

    # 9. Validate the expected condition
    assert snapshot["tick"]["count"] == 0
    # 10. Validate the expected condition
    assert snapshot["term_changes"] == 0
    # 11. Validate the expected condition
    assert snapshot["leader_changes"] == 0
    # 12. Validate the expected condition
    assert snapshot["term"] == 2
    # 13. Validate the expected condition
    assert snapshot["leader_id"] == "n1"


def test_runtime_instruments_ticks_and_rpc_lock_waits():
    """Verify that ticks, messages and proposals feed the metrics."""
    # 0. Update or initialize state
    replica = InstrumentedReplica(result={"code": 200})
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 2. Execute the operation
    runtime.tick()
    # 3. Execute the operation
    runtime.handle_message(PreVote(1, "n1", 0, 0))
    # 4. Validate the expected condition
    assert runtime.propose({"msg_id": "m1"}) == {"code": 200}
    # 5. Validate the expected condition
    assert runtime.take_snapshot() is True

    # 6. Update or initialize state
    snapshot = runtime.metrics_snapshot()

    # 7. Validate the expected condition
    assert snapshot["replica_id"] == "n0"
    # 8. Validate the expected condition
    assert snapshot["tick"]["count"] == 1
    # 9. Validate the expected condition
    assert snapshot["tick"]["max"] >= 0.0
    # 10. Validate the expected condition
    assert snapshot["rpc_lock_wait"]["count"] == 2
    # 11. Validate the expected condition
    assert snapshot["transport_errors"] == 4
    # 12. Validate the expected condition
    assert snapshot["term_changes"] == 0
    # 13. Validate the expected condition
    assert replica.ticks == 1
    # 14. Validate the expected condition
    assert replica.messages == [PreVote(1, "n1", 0, 0)]
    # 15. Validate the expected condition
    assert replica.proposals == [{"msg_id": "m1"}]
    # 16. Validate the expected condition
    assert replica.snapshots == 1


def test_metrics_reset_clears_runtime_and_transport_counters():
    """Verify that the reset endpoint baseline clears both counters."""
    # 0. Update or initialize state
    replica = InstrumentedReplica(result={"code": 200})
    # 1. Update or initialize state
    replica.transport.reset_metrics = lambda: setattr(
        replica.transport, "error_count", 0
    )
    # 2. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    # 3. Execute the operation
    runtime.tick()
    # 4. Execute the operation
    runtime.handle_message(PreVote(1, "n1", 0, 0))

    # 5. Execute the operation
    runtime.reset_metrics()
    # 6. Update or initialize state
    snapshot = runtime.metrics_snapshot()

    # 7. Validate the expected condition
    assert snapshot["tick"]["count"] == 0
    # 8. Validate the expected condition
    assert snapshot["rpc_lock_wait"]["count"] == 0
    # 9. Validate the expected condition
    assert snapshot["transport_errors"] == 0


def test_propose_endpoint_returns_the_command_result():
    """Verify that the propose endpoint returns the FSM result."""
    # 0. Update or initialize state
    replica = InstrumentedReplica(
        result={"code": 200, "deduplicated": False, "applied_index": 1}
    )
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 2. Use resources within a scoped context
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/propose", json={"msg_id": "m1"})

    # 3. Validate the expected condition
    assert response.status_code == 200
    # 4. Validate the expected condition
    assert response.json()["applied_index"] == 1
    # 5. Validate the expected condition
    assert replica.proposals == [{"msg_id": "m1"}]


def test_propose_endpoint_maps_not_leader_and_pending_commands():
    """Verify the 409 leader hint and the 503 uncommitted result."""
    # 0. Update or initialize state
    not_leader = InstrumentedReplica(
        error=NotLeaderError("n2")
    )
    # 1. Update or initialize state
    runtime = ReplicaRuntime(not_leader, replica_id="n0", tick_interval=0.5)
    # 2. Use resources within a scoped context
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/propose", json={"msg_id": "m1"})

    # 3. Validate the expected condition
    assert response.status_code == 409
    # 4. Validate the expected condition
    assert response.json()["detail"] == {
        "reason": "raft: not the leader",
        "leader_id": "n2",
    }

    # 5. Update or initialize state
    pending = InstrumentedReplica(result=None)
    # 6. Update or initialize state
    runtime = ReplicaRuntime(pending, replica_id="n0", tick_interval=0.5)
    # 7. Use resources within a scoped context
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/propose", json={"msg_id": "m1"})

    # 8. Validate the expected condition
    assert response.status_code == 503
    # 9. Validate the expected condition
    assert response.json()["detail"]["reason"] == "raft: command not committed"


def test_snapshot_endpoint_reports_whether_it_compacted():
    """Verify that the snapshot endpoint returns taken and status."""
    # 0. Update or initialize state
    replica = InstrumentedReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 2. Use resources within a scoped context
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/snapshot")

    # 3. Validate the expected condition
    assert response.status_code == 200
    # 4. Validate the expected condition
    assert response.json()["taken"] is True
    # 5. Validate the expected condition
    assert response.json()["status"]["node_id"] == "n0"
    # 6. Validate the expected condition
    assert replica.snapshots == 1


def test_metrics_endpoints_expose_and_reset_the_series():
    """Verify that /metrics and /metrics/reset round trip."""
    # 0. Update or initialize state
    replica = InstrumentedReplica()
    # 1. Update or initialize state
    replica.transport.reset_metrics = lambda: setattr(
        replica.transport, "error_count", 0
    )
    # 2. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    # 3. Execute the operation
    runtime.tick()

    # 4. Use resources within a scoped context
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        before = client.get("/metrics").json()
        reset = client.post("/metrics/reset").json()
        after = client.get("/metrics").json()

    # 5. Validate the expected condition
    assert before["tick"]["count"] >= 1
    # 6. Validate the expected condition
    assert reset == {"reset": True}
    # 7. Validate the expected condition
    assert after["tick"]["count"] == 0


class BlockingReplica(InstrumentedReplica):
    """Replica that blocks inside handle_message until released."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize the blocking handshake events."""
        # 0. Execute the operation
        super().__init__()
        # 1. Update or initialize state
        self.entered = threading.Event()
        # 2. Update or initialize state
        self.release = threading.Event()

    # 1. Define a supporting implementation
    def handle_message(self, message):
        """Signal entry and wait until the test releases the request."""
        # 0. Execute the operation
        self.entered.set()
        # 1. Execute the operation
        self.release.wait(timeout=5)
        # 2. Return the prepared result
        return PreVoteResponse(3, True)


def _wait_for_server(port, process_thread, timeout=10.0):
    """Wait until the in-process Uvicorn server answers /health."""
    # 0. Update or initialize state
    deadline = time.monotonic() + timeout
    # 1. Update or initialize state
    url = f"http://127.0.0.1:{port}/health"
    # 2. Repeat while the condition holds
    while time.monotonic() < deadline:
        if not process_thread.is_alive():
            pytest.fail("uvicorn exited before becoming healthy")
        try:
            response = httpx.get(url, timeout=0.2)
        except httpx.HTTPError:
            time.sleep(0.02)
            continue
        if response.status_code == 200:
            return
    # 3. Execute the operation
    pytest.fail("uvicorn did not become healthy")


def test_replica_server_serves_sync_endpoints_in_threads():
    """Verify a blocked /message does not serialize /health behind it."""
    # 0. Update or initialize state
    replica = BlockingReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    # 2. Update or initialize state
    app = create_replica_app(runtime, internal_auth=InternalAuth.dev())

    # 3. Update or initialize state
    endpoint = next(
        route.endpoint
        for route in app.routes
        if getattr(route, "path", None) == "/message"
    )
    # 4. Validate the expected condition
    assert not inspect.iscoroutinefunction(endpoint)

    # 5. Use resources within a scoped context
    with EphemeralPort() as port:
        config = uvicorn.Config(
            app, host="127.0.0.1", port=port, log_level="error"
        )
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        _wait_for_server(port, thread)
        try:
            result = {}

            def send_message():
                """Describe what send_message function does.
                """
                # 0. Update or initialize state
                result["response"] = httpx.post(
                    f"http://127.0.0.1:{port}/message",
                    content=encode(PreVote(3, "n1", 0, 0)),
                    headers={"content-type": "application/octet-stream"},
                    timeout=5.0,
                )

            request_thread = threading.Thread(target=send_message)
            request_thread.start()
            assert replica.entered.wait(timeout=5.0)

            started = time.monotonic()
            health = httpx.get(
                f"http://127.0.0.1:{port}/health", timeout=1.0
            )
            elapsed = time.monotonic() - started

            assert health.status_code == 200
            assert elapsed < 0.5
            assert health.json()["replica_id"] == "n0"
            replica.release.set()
            request_thread.join(timeout=5.0)
            assert result["response"].status_code == 200
        finally:
            replica.release.set()
            server.should_exit = True
            thread.join(timeout=5.0)


class EphemeralPort:
    """Context manager that reserves and then frees one localhost port."""

    # 0. Define a supporting implementation
    def __enter__(self):
        """Bind an ephemeral port and return its number."""
        # 0. Update or initialize state
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # 1. Execute the operation
        self._socket.bind(("127.0.0.1", 0))
        # 2. Update or initialize state
        self.port = self._socket.getsockname()[1]
        # 3. Execute the operation
        self._socket.close()
        # 4. Return the prepared result
        return self.port

    # 1. Define a supporting implementation
    def __exit__(self, *exc_info):
        """Nothing remains open after the port is released."""
        # 0. Return the prepared result
        return False


class DeferredReplica:
    """Replica double that defers its sends, like the native transport path."""

    # 0. Define a supporting implementation
    def __init__(self, reply=None, error=None):
        """Initialize the outbound state and the send handshake."""
        # 0. Update or initialize state
        self.node = FakeNode()
        # 1. Update or initialize state
        self.reply = reply if reply is not None else PreVoteResponse(3, True)
        # 2. Update or initialize state
        self.error = error
        # 3. Update or initialize state
        self.deferred = False
        # 4. Update or initialize state
        self.outbound = []
        # 5. Update or initialize state
        self.deliveries = []
        # 6. Update or initialize state
        self.sending = threading.Event()
        # 7. Update or initialize state
        self.unblock = threading.Event()
        # 8. Update or initialize state
        self.result = {"code": 200}
        # 9. Update or initialize state
        self.transport = SimpleNamespace(error_count=0)

    # 1. Define a supporting implementation
    def enable_deferred_sends(self):
        """Turn on deferred sends, as the runtime does for real replicas."""
        # 0. Update or initialize state
        self.deferred = True

    # 2. Define a supporting implementation
    def tick(self):
        """Queue one outbound message instead of sending it."""
        # 0. Execute the operation
        self.outbound.append(SimpleNamespace(peer="n1", kind="pre_vote"))

    # 3. Define a supporting implementation
    def take_outbound(self):
        """Return and clear the queued messages."""
        # 0. Update or initialize state
        messages, self.outbound = self.outbound, []
        # 1. Return the prepared result
        return messages

    # 4. Define a supporting implementation
    def send_outbound(self, message):
        """Block until the test allows the send to finish."""
        # 0. Execute the operation
        self.sending.set()
        # 1. Validate the expected condition
        assert self.unblock.wait(timeout=5.0)
        # 2. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 3. Return the prepared result
        return self.reply

    # 5. Define a supporting implementation
    def deliver_all(self, deliveries):
        """Record the delivered responses."""
        # 0. Execute the operation
        self.deliveries.extend(deliveries)
        # 1. Return the prepared result
        return ["ok" for _ in deliveries]

    # 6. Define a supporting implementation
    def handle_message(self, message):
        """Return a fixed reply for incoming RPCs."""
        # 0. Return the prepared result
        return PreVoteResponse(3, True)

    # 7. Define a supporting implementation
    def propose(self, command):
        """Record the command and return the canned result."""
        # 0. Return the prepared result
        return self.result

    # 8. Define a supporting implementation
    def propose_handle(self, command):
        """Return the fixed index/term pair with the canned result."""
        # 0. Return the prepared result
        return 1, 1, self.result

    # 9. Define a supporting implementation
    def result_at(self, index, term):
        """Return the canned result for the tracked proposal."""
        # 0. Return the prepared result
        return self.result

    # 10. Define a supporting implementation
    def take_snapshot(self):
        """Report a snapshot as taken."""
        # 0. Return the prepared result
        return True

    # 11. Define a supporting implementation
    def status(self):
        """Return a minimal status payload."""
        # 0. Return the prepared result
        return {"node_id": "n0", "role": "leader", "term": 3, "leader_id": "n0"}

    # 12. Define a supporting implementation
    def close(self):
        """Nothing to release."""


def test_runtime_releases_the_lock_while_sending_rpcs():
    """Verify an in-flight send does not block an incoming Raft RPC."""
    # 0. Update or initialize state
    replica = DeferredReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    # 2. Validate the expected condition
    assert replica.deferred is True

    # 3. Update or initialize state
    started = time.monotonic()
    # 4. Update or initialize state
    worker = threading.Thread(target=runtime.tick)
    # 5. Execute the operation
    worker.start()
    # 6. Validate the expected condition
    assert replica.sending.wait(timeout=5.0)

    # 7. Update or initialize state
    blocked_for = time.monotonic() - started
    # 8. Update or initialize state
    acquired = time.monotonic()
    # 9. Execute the operation
    runtime.handle_message(PreVote(3, "n1", 0, 0))
    # 10. Update or initialize state
    rpc_wait = time.monotonic() - acquired
    # 11. Validate the expected condition
    assert rpc_wait < 0.2, f"RPC waited {rpc_wait:.3f}s behind a send"

    # 12. Execute the operation
    replica.unblock.set()
    # 13. Execute the operation
    worker.join(timeout=5.0)
    # 14. Validate the expected condition
    assert not worker.is_alive()
    # 15. Validate the expected condition
    assert blocked_for >= 0.0

    # 16. Update or initialize state
    snapshot = runtime.metrics_snapshot()
    # 17. Validate the expected condition
    assert snapshot["tick"]["count"] == 1
    # 18. Validate the expected condition
    assert snapshot["tick"]["max"] >= rpc_wait
    # 19. Validate the expected condition
    assert snapshot["tick_lock_held"]["max"] < 0.2
    # 20. Validate the expected condition
    assert replica.deliveries == [("n1", "pre_vote", replica.reply)]


def test_runtime_skips_failed_sends_and_keeps_going():
    """Verify a transport failure does not stop the deferred round loop."""
    # 0. Load required implementation dependencies
    from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support

    # 1. Update or initialize state
    replica = DeferredReplica(error=TransportError("raft: n1 is down"))
    # 2. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    # 3. Execute the operation
    replica.unblock.set()

    # 4. Execute the operation
    runtime.tick()

    # 5. Validate the expected condition
    assert replica.deliveries == []
    # 6. Validate the expected condition
    assert runtime.metrics_snapshot()["tick"]["count"] == 1


def test_runtime_propose_returns_the_result_delivered_by_the_round():
    """Verify propose collects the committed result after the send round."""
    # 0. Update or initialize state
    replica = DeferredReplica()
    # 1. Execute the operation
    replica.unblock.set()
    # 2. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 3. Validate the expected condition
    assert runtime.propose({"msg_id": "m1"}) == {"code": 200}


def test_runtime_records_only_append_entries_gaps_and_resets_them():
    """Verify heartbeat gaps are measured between AppendEntries only."""
    # 0. Update or initialize state
    replica = InstrumentedReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 2. Execute the operation
    runtime.handle_message(AppendEntries(1, "n1", 0, 0))
    # 3. Execute the operation
    time.sleep(0.05)
    # 4. Execute the operation
    runtime.handle_message(AppendEntries(1, "n1", 0, 0))
    # 5. Execute the operation
    runtime.handle_message(PreVote(1, "n1", 0, 0))

    # 6. Update or initialize state
    snapshot = runtime.metrics_snapshot()
    # 7. Validate the expected condition
    assert snapshot["heartbeat_gap"]["count"] == 1
    # 8. Validate the expected condition
    assert 0.02 <= snapshot["heartbeat_gap"]["max"] < 0.5

    # 9. Execute the operation
    runtime.reset_metrics()
    # 10. Validate the expected condition
    assert runtime.metrics_snapshot()["heartbeat_gap"]["count"] == 0

    # The first message after a reset starts a new baseline.
    # 11. Execute the operation
    runtime.handle_message(AppendEntries(1, "n1", 0, 0))
    # 12. Validate the expected condition
    assert runtime.metrics_snapshot()["heartbeat_gap"]["count"] == 0


class MultiPeerReplica(DeferredReplica):
    """Replica double that queues one message per peer with a send delay."""

    # 0. Define a supporting implementation
    def __init__(self, peers, blocked=(), degraded=(), delay=0.0):
        """Configure the peer list, transport state and artificial delay."""
        # 0. Execute the operation
        super().__init__()
        # 1. Update or initialize state
        self.peers = list(peers)
        # 2. Update or initialize state
        self.sent = []
        # 3. Update or initialize state
        self.delay = delay
        # 4. Update or initialize state
        self.sent_lock = threading.Lock()
        # 5. Update or initialize state
        self.transport = SimpleNamespace(
            error_count=0,
            is_blocked=lambda peer: peer in blocked,
            is_degraded=lambda peer: peer in degraded,
        )

    # 1. Define a supporting implementation
    def tick(self):
        """Queue one AppendEntries message for every configured peer."""
        # 0. Execute the operation
        self.outbound.extend(
            SimpleNamespace(peer=peer, kind="append_entries")
            for peer in self.peers
        )

    # 2. Define a supporting implementation
    def send_outbound(self, message):
        """Record the send, optionally hold it, and return the reply."""
        # 0. Use resources within a scoped context
        with self.sent_lock:
            self.sent.append(message.peer)
        # 1. Apply conditional handling
        if self.delay:
            time.sleep(self.delay)
        # 2. Return the prepared result
        return self.reply


def test_runtime_skips_cooling_peers_and_sends_to_healthy_peers_first():
    """Verify cooldown peers are skipped and failed peers go last."""
    # 0. Update or initialize state
    replica = MultiPeerReplica(
        peers=["blocked", "slow", "healthy-1", "healthy-2"],
        blocked={"blocked"},
        degraded={"slow"},
    )
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 2. Update or initialize state
    outbound = [
        SimpleNamespace(peer=peer, kind="append_entries")
        for peer in replica.peers
    ]
    # 3. Update or initialize state
    ordered = runtime._send_order(outbound)
    # 4. Validate the expected condition
    assert [message.peer for message in ordered] == [
        "healthy-1",
        "healthy-2",
        "slow",
    ]

    # 5. Execute the operation
    runtime.tick()

    # 6. Validate the expected condition
    assert set(replica.sent) == {"slow", "healthy-1", "healthy-2"}
    # 7. Validate the expected condition
    assert "blocked" not in replica.sent
    # 8. Validate the expected condition
    assert {peer for peer, _, _ in replica.deliveries} == set(replica.sent)


def test_runtime_overlaps_the_sends_to_different_peers():
    """Verify concurrent sends keep a hung peer from delaying the others."""
    # 0. Update or initialize state
    replica = MultiPeerReplica(peers=["n1", "n2", "n3"], delay=0.2)
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    # 2. Update or initialize state
    started = time.monotonic()
    # 3. Execute the operation
    runtime.tick()
    # 4. Update or initialize state
    elapsed = time.monotonic() - started

    # Three sequential 0.2 s sends would need 0.6 s; overlapping them does not.
    # 5. Validate the expected condition
    assert elapsed < 0.45, f"tick took {elapsed:.3f}s, sends were not overlapped"
    # 6. Validate the expected condition
    assert set(replica.sent) == {"n1", "n2", "n3"}
    # 7. Validate the expected condition
    assert len(replica.deliveries) == 3
