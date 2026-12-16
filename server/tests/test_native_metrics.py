"""Tests for native replica metrics, endpoints and threaded HTTP serving."""

import inspect
import socket
import threading
import time
from types import SimpleNamespace

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

from server.native.metrics import ReplicaMetrics
from server.native.auth import InternalAuth
from server.native.replica import ReplicaRuntime, create_replica_app
from server.ray_app.consensus.codec import encode
from server.ray_app.consensus.messages import AppendEntries, PreVote, PreVoteResponse
from server.ray_app.consensus.node import NotLeaderError


class FakeNode:
    """Minimal consensus node exposing the fields metrics observe."""

    def __init__(self):
        """Initialize a stable leader state."""
        self.current_term = 3
        self.leader_id = "n0"
        self.role = SimpleNamespace(value="leader")


class InstrumentedReplica:
    """Replica double that counts calls and returns canned results."""

    def __init__(self, result=None, error=None):
        """Initialize the fake replica with one canned proposal outcome."""
        self.node = FakeNode()
        self.result = result
        self.error = error
        self.ticks = 0
        self.messages = []
        self.proposals = []
        self.snapshots = 0
        self.closed = False
        self.transport = SimpleNamespace(error_count=4)

    def tick(self):
        """Count one tick."""
        self.ticks += 1

    def handle_message(self, message):
        """Record one message and return a fixed reply."""
        self.messages.append(message)
        return PreVoteResponse(3, True)

    def propose(self, command):
        """Record one command and return or raise the configured outcome."""
        self.proposals.append(command)
        if self.error is not None:
            raise self.error
        return self.result

    def take_snapshot(self):
        """Count one snapshot request."""
        self.snapshots += 1
        return True

    def status(self):
        """Return a status payload derived from the fake node."""
        return {
            "node_id": "n0",
            "role": self.node.role.value,
            "term": self.node.current_term,
            "leader_id": self.node.leader_id,
        }

    def close(self):
        """Mark the fake as closed."""
        self.closed = True


def test_metric_summaries_use_nearest_rank_percentiles():
    """Verify count, p50, p99 and max for a known sample."""
    metrics = ReplicaMetrics()
    for value in range(1, 101):
        metrics.record_tick(0.0, 0.5, float(value))
    metrics.record_rpc_wait(0.2)

    snapshot = metrics.snapshot(transport_errors=7)

    assert snapshot["tick"]["count"] == 100
    assert snapshot["tick"]["p50"] == 50.0
    assert snapshot["tick"]["p99"] == 99.0
    assert snapshot["tick"]["max"] == 100.0
    assert snapshot["tick_lock_held"]["max"] == 0.5
    assert snapshot["rpc_lock_wait"]["max"] == 0.2
    assert snapshot["transport_errors"] == 7


def test_metric_reset_keeps_the_current_state_as_baseline():
    """Verify that reset clears samples but not the transition baseline."""
    metrics = ReplicaMetrics()
    metrics.observe(1, None, "follower")
    metrics.observe(2, "n1", "leader")
    metrics.observe(2, "n1", "leader")
    metrics.record_tick(0.0, 0.0, 0.1)

    assert metrics.snapshot()["term_changes"] == 1
    assert metrics.snapshot()["leader_changes"] == 1

    metrics.reset()
    snapshot = metrics.snapshot()

    assert snapshot["tick"]["count"] == 0
    assert snapshot["term_changes"] == 0
    assert snapshot["leader_changes"] == 0
    assert snapshot["term"] == 2
    assert snapshot["leader_id"] == "n1"


def test_runtime_instruments_ticks_and_rpc_lock_waits():
    """Verify that ticks, messages and proposals feed the metrics."""
    replica = InstrumentedReplica(result={"code": 200})
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    runtime.tick()
    runtime.handle_message(PreVote(1, "n1", 0, 0))
    assert runtime.propose({"msg_id": "m1"}) == {"code": 200}
    assert runtime.take_snapshot() is True

    snapshot = runtime.metrics_snapshot()

    assert snapshot["replica_id"] == "n0"
    assert snapshot["tick"]["count"] == 1
    assert snapshot["tick"]["max"] >= 0.0
    assert snapshot["rpc_lock_wait"]["count"] == 2
    assert snapshot["transport_errors"] == 4
    assert snapshot["term_changes"] == 0
    assert replica.ticks == 1
    assert replica.messages == [PreVote(1, "n1", 0, 0)]
    assert replica.proposals == [{"msg_id": "m1"}]
    assert replica.snapshots == 1


def test_metrics_reset_clears_runtime_and_transport_counters():
    """Verify that the reset endpoint baseline clears both counters."""
    replica = InstrumentedReplica(result={"code": 200})
    replica.transport.reset_metrics = lambda: setattr(
        replica.transport, "error_count", 0
    )
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    runtime.tick()
    runtime.handle_message(PreVote(1, "n1", 0, 0))

    runtime.reset_metrics()
    snapshot = runtime.metrics_snapshot()

    assert snapshot["tick"]["count"] == 0
    assert snapshot["rpc_lock_wait"]["count"] == 0
    assert snapshot["transport_errors"] == 0


def test_propose_endpoint_returns_the_command_result():
    """Verify that the propose endpoint returns the FSM result."""
    replica = InstrumentedReplica(
        result={"code": 200, "deduplicated": False, "applied_index": 1}
    )
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/propose", json={"msg_id": "m1"})

    assert response.status_code == 200
    assert response.json()["applied_index"] == 1
    assert replica.proposals == [{"msg_id": "m1"}]


def test_propose_endpoint_maps_not_leader_and_pending_commands():
    """Verify the 409 leader hint and the 503 uncommitted result."""
    not_leader = InstrumentedReplica(
        error=NotLeaderError("n2")
    )
    runtime = ReplicaRuntime(not_leader, replica_id="n0", tick_interval=0.5)
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/propose", json={"msg_id": "m1"})

    assert response.status_code == 409
    assert response.json()["detail"] == {
        "reason": "raft: not the leader",
        "leader_id": "n2",
    }

    pending = InstrumentedReplica(result=None)
    runtime = ReplicaRuntime(pending, replica_id="n0", tick_interval=0.5)
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/propose", json={"msg_id": "m1"})

    assert response.status_code == 503
    assert response.json()["detail"]["reason"] == "raft: command not committed"


def test_snapshot_endpoint_reports_whether_it_compacted():
    """Verify that the snapshot endpoint returns taken and status."""
    replica = InstrumentedReplica()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        response = client.post("/snapshot")

    assert response.status_code == 200
    assert response.json()["taken"] is True
    assert response.json()["status"]["node_id"] == "n0"
    assert replica.snapshots == 1


def test_metrics_endpoints_expose_and_reset_the_series():
    """Verify that /metrics and /metrics/reset round trip."""
    replica = InstrumentedReplica()
    replica.transport.reset_metrics = lambda: setattr(
        replica.transport, "error_count", 0
    )
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    runtime.tick()

    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        before = client.get("/metrics").json()
        reset = client.post("/metrics/reset").json()
        after = client.get("/metrics").json()

    assert before["tick"]["count"] >= 1
    assert reset == {"reset": True}
    assert after["tick"]["count"] == 0


class BlockingReplica(InstrumentedReplica):
    """Replica that blocks inside handle_message until released."""

    def __init__(self):
        """Initialize the blocking handshake events."""
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    def handle_message(self, message):
        """Signal entry and wait until the test releases the request."""
        self.entered.set()
        self.release.wait(timeout=5)
        return PreVoteResponse(3, True)


def _wait_for_server(port, process_thread, timeout=10.0):
    """Wait until the in-process Uvicorn server answers /health."""
    deadline = time.monotonic() + timeout
    url = f"http://127.0.0.1:{port}/health"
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
    pytest.fail("uvicorn did not become healthy")


def test_replica_server_serves_sync_endpoints_in_threads():
    """Verify a blocked /message does not serialize /health behind it."""
    replica = BlockingReplica()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    app = create_replica_app(runtime, internal_auth=InternalAuth.dev())

    endpoint = next(
        route.endpoint
        for route in app.routes
        if getattr(route, "path", None) == "/message"
    )
    assert not inspect.iscoroutinefunction(endpoint)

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

    def __enter__(self):
        """Bind an ephemeral port and return its number."""
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.bind(("127.0.0.1", 0))
        self.port = self._socket.getsockname()[1]
        self._socket.close()
        return self.port

    def __exit__(self, *exc_info):
        """Nothing remains open after the port is released."""
        return False


class DeferredReplica:
    """Replica double that defers its sends, like the native transport path."""

    def __init__(self, reply=None, error=None):
        """Initialize the outbound state and the send handshake."""
        self.node = FakeNode()
        self.reply = reply if reply is not None else PreVoteResponse(3, True)
        self.error = error
        self.deferred = False
        self.outbound = []
        self.deliveries = []
        self.sending = threading.Event()
        self.unblock = threading.Event()
        self.result = {"code": 200}
        self.transport = SimpleNamespace(error_count=0)

    def enable_deferred_sends(self):
        """Turn on deferred sends, as the runtime does for real replicas."""
        self.deferred = True

    def tick(self):
        """Queue one outbound message instead of sending it."""
        self.outbound.append(SimpleNamespace(peer="n1", kind="pre_vote"))

    def take_outbound(self):
        """Return and clear the queued messages."""
        messages, self.outbound = self.outbound, []
        return messages

    def send_outbound(self, message):
        """Block until the test allows the send to finish."""
        self.sending.set()
        assert self.unblock.wait(timeout=5.0)
        if self.error is not None:
            raise self.error
        return self.reply

    def deliver_all(self, deliveries):
        """Record the delivered responses."""
        self.deliveries.extend(deliveries)
        return ["ok" for _ in deliveries]

    def handle_message(self, message):
        """Return a fixed reply for incoming RPCs."""
        return PreVoteResponse(3, True)

    def propose(self, command):
        """Record the command and return the canned result."""
        return self.result

    def propose_handle(self, command):
        """Return the fixed index/term pair with the canned result."""
        return 1, 1, self.result

    def result_at(self, index, term):
        """Return the canned result for the tracked proposal."""
        return self.result

    def take_snapshot(self):
        """Report a snapshot as taken."""
        return True

    def status(self):
        """Return a minimal status payload."""
        return {"node_id": "n0", "role": "leader", "term": 3, "leader_id": "n0"}

    def close(self):
        """Nothing to release."""


def test_runtime_releases_the_lock_while_sending_rpcs():
    """Verify an in-flight send does not block an incoming Raft RPC."""
    replica = DeferredReplica()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    assert replica.deferred is True

    started = time.monotonic()
    worker = threading.Thread(target=runtime.tick)
    worker.start()
    assert replica.sending.wait(timeout=5.0)

    blocked_for = time.monotonic() - started
    acquired = time.monotonic()
    runtime.handle_message(PreVote(3, "n1", 0, 0))
    rpc_wait = time.monotonic() - acquired
    assert rpc_wait < 0.2, f"RPC waited {rpc_wait:.3f}s behind a send"

    replica.unblock.set()
    worker.join(timeout=5.0)
    assert not worker.is_alive()
    assert blocked_for >= 0.0

    snapshot = runtime.metrics_snapshot()
    assert snapshot["tick"]["count"] == 1
    assert snapshot["tick"]["max"] >= rpc_wait
    assert snapshot["tick_lock_held"]["max"] < 0.2
    assert replica.deliveries == [("n1", "pre_vote", replica.reply)]


def test_runtime_skips_failed_sends_and_keeps_going():
    """Verify a transport failure does not stop the deferred round loop."""
    from server.ray_app.consensus.transport import TransportError

    replica = DeferredReplica(error=TransportError("raft: n1 is down"))
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)
    replica.unblock.set()

    runtime.tick()

    assert replica.deliveries == []
    assert runtime.metrics_snapshot()["tick"]["count"] == 1


def test_runtime_propose_returns_the_result_delivered_by_the_round():
    """Verify propose collects the committed result after the send round."""
    replica = DeferredReplica()
    replica.unblock.set()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    assert runtime.propose({"msg_id": "m1"}) == {"code": 200}


def test_runtime_records_only_append_entries_gaps_and_resets_them():
    """Verify heartbeat gaps are measured between AppendEntries only."""
    replica = InstrumentedReplica()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    runtime.handle_message(AppendEntries(1, "n1", 0, 0))
    time.sleep(0.05)
    runtime.handle_message(AppendEntries(1, "n1", 0, 0))
    runtime.handle_message(PreVote(1, "n1", 0, 0))

    snapshot = runtime.metrics_snapshot()
    assert snapshot["heartbeat_gap"]["count"] == 1
    assert 0.02 <= snapshot["heartbeat_gap"]["max"] < 0.5

    runtime.reset_metrics()
    assert runtime.metrics_snapshot()["heartbeat_gap"]["count"] == 0

    # The first message after a reset starts a new baseline.
    runtime.handle_message(AppendEntries(1, "n1", 0, 0))
    assert runtime.metrics_snapshot()["heartbeat_gap"]["count"] == 0


class MultiPeerReplica(DeferredReplica):
    """Replica double that queues one message per peer with a send delay."""

    def __init__(self, peers, blocked=(), degraded=(), delay=0.0):
        """Configure the peer list, transport state and artificial delay."""
        super().__init__()
        self.peers = list(peers)
        self.sent = []
        self.delay = delay
        self.sent_lock = threading.Lock()
        self.transport = SimpleNamespace(
            error_count=0,
            is_blocked=lambda peer: peer in blocked,
            is_degraded=lambda peer: peer in degraded,
        )

    def tick(self):
        """Queue one AppendEntries message for every configured peer."""
        self.outbound.extend(
            SimpleNamespace(peer=peer, kind="append_entries")
            for peer in self.peers
        )

    def send_outbound(self, message):
        """Record the send, optionally hold it, and return the reply."""
        with self.sent_lock:
            self.sent.append(message.peer)
        if self.delay:
            time.sleep(self.delay)
        return self.reply


def test_runtime_skips_cooling_peers_and_sends_to_healthy_peers_first():
    """Verify cooldown peers are skipped and failed peers go last."""
    replica = MultiPeerReplica(
        peers=["blocked", "slow", "healthy-1", "healthy-2"],
        blocked={"blocked"},
        degraded={"slow"},
    )
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    outbound = [
        SimpleNamespace(peer=peer, kind="append_entries")
        for peer in replica.peers
    ]
    ordered = runtime._send_order(outbound)
    assert [message.peer for message in ordered] == [
        "healthy-1",
        "healthy-2",
        "slow",
    ]

    runtime.tick()

    assert set(replica.sent) == {"slow", "healthy-1", "healthy-2"}
    assert "blocked" not in replica.sent
    assert {peer for peer, _, _ in replica.deliveries} == set(replica.sent)


def test_runtime_overlaps_the_sends_to_different_peers():
    """Verify concurrent sends keep a hung peer from delaying the others."""
    replica = MultiPeerReplica(peers=["n1", "n2", "n3"], delay=0.2)
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.5)

    started = time.monotonic()
    runtime.tick()
    elapsed = time.monotonic() - started

    # Three sequential 0.2 s sends would need 0.6 s; overlapping them does not.
    assert elapsed < 0.45, f"tick took {elapsed:.3f}s, sends were not overlapped"
    assert set(replica.sent) == {"n1", "n2", "n3"}
    assert len(replica.deliveries) == 3
