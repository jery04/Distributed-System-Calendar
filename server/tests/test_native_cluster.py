"""Tests specific to the native cluster client behavior."""

import copy  # Imports copy for implementation support
import json  # Imports json for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
import urllib.parse  # Imports urllib.parse for implementation support
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # Imports BaseHTTPRequestHandler, ThreadingHTTPServer from http.server for implementation support

import pytest  # Imports pytest for implementation support
from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

from server.native.auth import INTERNAL_TOKEN_HEADER  # Imports INTERNAL_TOKEN_HEADER from server.native.auth for implementation support
from server.native.cluster import NativeRaftCluster  # Imports NativeRaftCluster from server.native.cluster for implementation support
from server.native.transport import transport_from_environment  # Imports transport_from_environment from server.native.transport for implementation support
from server.ray_app import api  # Imports api from server.ray_app for implementation support
from server.ray_app.raft_cluster import NoLeaderError  # Imports NoLeaderError from server.ray_app.raft_cluster for implementation support

TOKEN = "native-cluster-test-internal-token"

SNAPSHOT = {
    "events": {
        "alice:event-1": {
            "uid": "alice:event-1",
            "state": "CONFIRMED",
            "organizer": "alice",
            "kind": "personal",
            "participants": [],
            "visibility": "private",
            "payload": {
                "title": "Cita",
                "start": "2026-11-21T09:00:00Z",
                "end": "2026-11-21T10:00:00Z",
            },
        }
    },
    "attendance": {},
    "counters": {},
    "calendar_shares": {},
    "busy": {},
    "applied_index": 4,
}


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    """Threaded HTTP/1.1 test server preserving keep-alive connections."""

    # 0. Update or initialize state
    daemon_threads = True
    # 1. Update or initialize state
    allow_reuse_address = True


class FakeNativeCluster:
    """Collection of local HTTP replica endpoints for client tests."""

    # 0. Define a supporting implementation
    def __init__(self, size=5, token=TOKEN, status_delay=0.0):
        """Start the requested number of local replica servers."""
        # 0. Update or initialize state
        self.token = token
        # 1. Update or initialize state
        self.status_delay = status_delay
        # 2. Update or initialize state
        self.lock = threading.Lock()
        # 3. Update or initialize state
        self.node_sequences = {}
        # 4. Update or initialize state
        self.status_requests = []
        # 5. Update or initialize state
        self.propose_requests = []
        # 6. Update or initialize state
        self.state_requests = []
        # 7. Update or initialize state
        self.auth_rejections = []
        # 8. Update or initialize state
        self.connection_count = 0
        # 9. Update or initialize state
        self.close_connections = False
        # 10. Update or initialize state
        self.snapshot = copy.deepcopy(SNAPSHOT)
        # 11. Update or initialize state
        self.accounts = {"alice": {"password_salt": "s", "password_hash": "h"}}
        # 12. Update or initialize state
        self.device_keys = {}
        # 13. Update or initialize state
        self.sync_data = {"entries": [{"index": 1}], "next": 1, "as_of": 4}
        # 14. Update or initialize state
        self.sync_queries = []
        # 15. Update or initialize state
        self.servers = []
        # 16. Update or initialize state
        self.threads = []
        # 17. Update or initialize state
        self.urls = {}
        # 18. Iterate through the items
        for index in range(size):
            node_id = f"n{index}"
            server = self._server(node_id)
            self.servers.append(server)
            thread = threading.Thread(
                target=server.serve_forever,
                kwargs={"poll_interval": 0.01},
                daemon=True,
            )
            thread.start()
            self.threads.append(thread)
            host, port = server.server_address[:2]
            self.urls[node_id] = f"http://{host}:{port}"

    # 1. Define a supporting implementation
    def set_nodes(self, **nodes):
        """Set one status response per node, consuming sequences if needed."""
        # 0. Use resources within a scoped context
        with self.lock:
            for node_id, value in nodes.items():
                if isinstance(value, list):
                    self.node_sequences[node_id] = list(value)
                else:
                    self.node_sequences[node_id] = [value]

    # 2. Define a supporting implementation
    def status_for(self, node_id):
        """Return and consume the next configured status for ``node_id``."""
        # 0. Use resources within a scoped context
        with self.lock:
            self.status_requests.append(node_id)
            sequence = self.node_sequences.get(node_id, [])
            if not sequence:
                return None
            if len(sequence) == 1:
                return copy.deepcopy(sequence[0])
            return copy.deepcopy(sequence.pop(0))

    # 3. Define a supporting implementation
    def _server(self, node_id):
        """Create the request handler for one replica endpoint."""
        # 0. Update or initialize state
        cluster = self

        # 1. Define a supporting data or behavior type
        class Handler(BaseHTTPRequestHandler):
            """Describe what Handler class does.
            """
            # 0. Update or initialize state
            protocol_version = "HTTP/1.1"

            # 1. Define a supporting implementation
            def log_message(self, format, *args):
                """Silence request logging during tests."""
                # 0. Remove state that is no longer needed
                del format, args

            # 2. Define a supporting implementation
            def setup(self):
                """Count accepted TCP connections."""
                # 0. Use resources within a scoped context
                with cluster.lock:
                    cluster.connection_count += 1
                # 1. Execute the operation
                super().setup()

            # 3. Define a supporting implementation
            def _send_json(self, status, payload):
                """Send one JSON response with its content length."""
                # 0. Update or initialize state
                body = json.dumps(payload).encode("utf-8")
                # 1. Execute the operation
                self.send_response(status)
                # 2. Execute the operation
                self.send_header("Content-Type", "application/json")
                # 3. Execute the operation
                self.send_header("Content-Length", str(len(body)))
                # 4. Execute the operation
                self.end_headers()
                # 5. Execute the operation
                self.wfile.write(body)
                # 6. Apply conditional handling
                if cluster.close_connections:
                    self.close_connection = True

            # 4. Define a supporting implementation
            def _authorized(self):
                """Require the configured shared token."""
                # 0. Update or initialize state
                token = self.headers.get(INTERNAL_TOKEN_HEADER)
                # 1. Apply conditional handling
                if token != cluster.token:
                    status = 401 if token is None else 403
                    with cluster.lock:
                        cluster.auth_rejections.append((status, self.path))
                    self._send_json(
                        status,
                        {
                            "detail": {
                                "reason": "internal_token_required"
                                if status == 401
                                else "internal_token_invalid"
                            }
                        },
                    )
                    return False
                # 2. Return the prepared result
                return True

            # 5. Define a supporting implementation
            def _status(self):
                """Return one configured node status."""
                # 0. Return the prepared result
                return cluster.status_for(node_id)

            # 6. Define a supporting implementation
            def do_GET(self):
                """Serve status, state, accounts and sync endpoints."""
                # 0. Update or initialize state
                parsed = urllib.parse.urlsplit(self.path)
                # 1. Apply conditional handling
                if parsed.path == "/status":
                    if cluster.status_delay:
                        time.sleep(cluster.status_delay)
                    status = self._status()
                    if status is None:
                        self._send_json(404, {"detail": "unknown replica"})
                    else:
                        self._send_json(200, status)
                    return
                # 2. Apply conditional handling
                if not self._authorized():
                    return
                # 3. Apply conditional handling
                if parsed.path == "/state":
                    query = urllib.parse.parse_qs(parsed.query)
                    include_log = query.get(
                        "include_log", ["false"]
                    )[0].lower() in ("1", "true", "yes")
                    with cluster.lock:
                        cluster.state_requests.append((node_id, include_log))
                    payload = copy.deepcopy(cluster.snapshot)
                    if include_log:
                        payload["log"] = [{"index": 1}]
                    self._send_json(200, payload)
                    return
                # 4. Apply conditional handling
                if parsed.path == "/accounts":
                    self._send_json(200, copy.deepcopy(cluster.accounts))
                    return
                # 5. Apply conditional handling
                if parsed.path == "/keys":
                    query = urllib.parse.parse_qs(parsed.query)
                    user_id = query.get("user_id", [None])[0]
                    keys = copy.deepcopy(cluster.device_keys)
                    if user_id is not None:
                        keys = keys.get(user_id, {})
                    self._send_json(200, keys)
                    return
                # 6. Apply conditional handling
                if parsed.path == "/sync":
                    with cluster.lock:
                        cluster.sync_queries.append(
                            urllib.parse.parse_qs(parsed.query)
                        )
                    self._send_json(200, copy.deepcopy(cluster.sync_data))
                    return
                # 7. Execute the operation
                self._send_json(404, {"detail": "not found"})

            # 7. Define a supporting implementation
            def do_POST(self):
                """Serve authoritative proposal responses."""
                # 0. Update or initialize state
                parsed = urllib.parse.urlsplit(self.path)
                # 1. Apply conditional handling
                if parsed.path != "/propose":
                    self._send_json(404, {"detail": "not found"})
                    return
                # 2. Apply conditional handling
                if not self._authorized():
                    return
                # 3. Update or initialize state
                length = int(self.headers.get("Content-Length", "0"))
                # 4. Update or initialize state
                command = json.loads(self.rfile.read(length) or b"{}")
                # 5. Use resources within a scoped context
                with cluster.lock:
                    cluster.propose_requests.append((node_id, command))
                    status = cluster.node_sequences.get(node_id, [{}])[0]
                # 6. Apply conditional handling
                if (
                    status.get("role") != "leader"
                    or not status.get("quorum_confirmed", False)
                ):
                    self._send_json(
                        503,
                        {"detail": {"reason": "raft: command not committed"}},
                    )
                    return
                # 7. Execute the operation
                self._send_json(
                    200,
                    {
                        "code": 200,
                        "deduplicated": False,
                        "applied_index": status.get("last_applied", 0) + 1,
                        "result": {"ok": True},
                    },
                )

        # 2. Return the prepared result
        return ReusableThreadingHTTPServer(("127.0.0.1", 0), Handler)

    # 4. Define a supporting implementation
    def client(self, **kwargs):
        """Create a NativeRaftCluster bound to these endpoints."""
        # 0. Return the prepared result
        return NativeRaftCluster(
            self.urls, internal_token=TOKEN, client_timeout=0.5, **kwargs
        )

    # 5. Define a supporting implementation
    def close(self):
        """Stop every local test server."""
        # 0. Iterate through the items
        for server in self.servers:
            server.shutdown()
            server.server_close()
        # 1. Iterate through the items
        for thread in self.threads:
            thread.join(timeout=2.0)


@pytest.fixture
def fake_cluster():
    """Start and tear down five local fake replica servers."""
    # 0. Update or initialize state
    cluster = FakeNativeCluster()
    # 1. Handle guarded operations and failures
    try:
        yield cluster
    finally:
        cluster.close()


def leader_status(node="n0", term=4, applied=9, confirmed=False):
    """Build a status payload for a replica claiming leadership."""
    # 0. Return the prepared result
    return {
        "node_id": node,
        "role": "leader",
        "term": term,
        "leader_id": node,
        "last_applied": applied,
        "commit_index": applied,
        "last_log_index": applied,
        "quorum_confirmed": confirmed,
    }


def follower_status(leader="n0", term=4, applied=9, node="n1"):
    """Build a follower status payload."""
    # 0. Return the prepared result
    return {
        "node_id": node,
        "role": "follower",
        "term": term,
        "leader_id": leader,
        "last_applied": applied,
        "commit_index": applied,
        "last_log_index": applied,
        "quorum_confirmed": False,
    }


def test_native_cluster_rejects_unconfirmed_leader_quorum_and_writes(
    fake_cluster, monkeypatch
):
    """Verify an isolated leader is not ready and its write returns 503."""
    # 0. Execute the operation
    fake_cluster.set_nodes(
        n0=leader_status(confirmed=False),
        n1=follower_status(node="n1"),
        n2=follower_status(node="n2"),
        n3=follower_status(node="n3"),
        n4=follower_status(node="n4"),
    )
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Update or initialize state
    status = cluster.status()
    # 3. Validate the expected condition
    assert status["leader_id"] == "n0"
    # 4. Validate the expected condition
    assert status["alive_replicas"] == 5
    # 5. Validate the expected condition
    assert status["quorum_size"] == 3
    # 6. Validate the expected condition
    assert status["quorum_available"] is False
    # 7. Validate the expected condition
    assert status["applied_index"] == 9

    # 8. Execute the operation
    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes"
    )
    # 9. Execute the operation
    monkeypatch.setenv(
        "SDCAL_API_TOKENS", json.dumps({"alice": "a" * 40})
    )
    # 10. Execute the operation
    api.set_cluster(cluster)
    # 11. Handle guarded operations and failures
    try:
        with TestClient(api.app) as client:
            ready = client.get("/ready")
            assert ready.status_code == 503
            assert ready.json()["detail"]["reason"] == "cluster_not_ready"
            response = client.post(
                "/v1/commands",
                json={
                    "deployment_id": "dep1",
                    "group_id": "team",
                    "msg_id": "01J00000000000000000000002",
                    "type": "REQUEST",
                    "uid": "alice:01J00000000000000000000001",
                    "sender_id": "alice",
                    "key_id": "key1",
                    "sequence": 1,
                    "seen_sequence": 0,
                    "client_sent_at": "2026-11-21T00:00:00Z",
                    "payload": {"title": "Prueba"},
                },
                headers={"Authorization": f"Bearer {'a' * 40}"},
            )
    finally:
        api.set_cluster(None)

    # 12. Validate the expected condition
    assert response.status_code == 503
    # 13. Validate the expected condition
    assert response.json()["detail"]["reason"] == (
        "raft: leader has no confirmed quorum"
    )
    # 14. Validate the expected condition
    assert fake_cluster.propose_requests == []
    # 15. Execute the operation
    cluster.close()


def test_native_cluster_rejects_leader_reads_without_quorum_confirmation(
    fake_cluster,
):
    """Verify reads fail instead of serving a stale isolated leader."""
    # 0. Execute the operation
    fake_cluster.set_nodes(
        n0=leader_status(confirmed=False),
        n1=follower_status(node="n1"),
        n2=follower_status(node="n2"),
        n3=follower_status(node="n3"),
        n4=follower_status(node="n4"),
    )
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Use resources within a scoped context
    with pytest.raises(NoLeaderError, match="quorum"):
        cluster.snapshot()
    # 3. Execute the operation
    cluster.close()


def test_native_cluster_confirms_leader_with_a_second_query(fake_cluster):
    """Verify a stale old-term leader is rejected by the confirmation sweep."""
    # 0. Execute the operation
    fake_cluster.set_nodes(
        n0=[
            leader_status(term=2, confirmed=True),
            follower_status(leader="n1", term=3, node="n0"),
        ],
        n1=[
            follower_status(leader="n0", term=2, node="n1"),
            leader_status(node="n1", term=3, confirmed=True),
        ],
        n2=[
            follower_status(leader="n0", term=2, node="n2"),
            follower_status(leader="n1", term=3, node="n2"),
        ],
        n3=[
            follower_status(leader="n0", term=2, node="n3"),
            follower_status(leader="n1", term=3, node="n3"),
        ],
        n4=[
            follower_status(leader="n0", term=2, node="n4"),
            follower_status(leader="n1", term=3, node="n4"),
        ],
    )
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Validate the expected condition
    assert cluster.leader() is None
    # 3. Validate the expected condition
    assert cluster.leader() == "n1"
    # 4. Validate the expected condition
    assert len(fake_cluster.status_requests) >= 15
    # 5. Execute the operation
    cluster.close()


def test_native_cluster_rechecks_leader_term_against_all_replicas(fake_cluster):
    """Verify a higher-term follower invalidates an old leader candidate."""
    # 0. Execute the operation
    fake_cluster.set_nodes(
        n0=leader_status(term=1, confirmed=True),
        n1=follower_status(leader="n0", term=2, node="n1"),
        n2=follower_status(leader="n0", term=2, node="n2"),
        n3=follower_status(leader="n0", term=2, node="n3"),
        n4=follower_status(leader="n0", term=2, node="n4"),
    )
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Validate the expected condition
    assert cluster.leader() is None
    # 3. Execute the operation
    cluster.close()


def test_native_cluster_requires_both_alive_quorum_and_leader_confirmation(
    fake_cluster,
):
    """Verify alive count below quorum overrides a stale confirmation flag."""
    # 0. Execute the operation
    fake_cluster.set_nodes(n0=leader_status(term=4, confirmed=True))
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Update or initialize state
    status = cluster.status()

    # 3. Validate the expected condition
    assert status["alive_replicas"] == 1
    # 4. Validate the expected condition
    assert status["quorum_size"] == 3
    # 5. Validate the expected condition
    assert status["quorum_available"] is False
    # 6. Execute the operation
    cluster.close()


def test_native_cluster_reuses_pooled_http_connections():
    """Verify repeated status queries reuse one kept-alive connection."""
    # 0. Update or initialize state
    fake = FakeNativeCluster(size=1)
    # 1. Execute the operation
    fake.set_nodes(n0=leader_status(term=1, confirmed=True))
    # 2. Update or initialize state
    cluster = NativeRaftCluster(
        {"n0": fake.urls["n0"]},
        internal_token=TOKEN,
        client_timeout=0.5,
    )
    # 3. Handle guarded operations and failures
    try:
        assert cluster.statuses()["n0"]["role"] == "leader"
        assert cluster.statuses()["n0"]["role"] == "leader"
        assert len(fake.status_requests) == 2
        assert fake.connection_count == 1
    finally:
        cluster.close()
        fake.close()


def test_native_cluster_retries_after_an_idle_connection_was_closed():
    """Verify a stale keep-alive socket does not turn a read into a failure."""
    # 0. Update or initialize state
    fake = FakeNativeCluster(size=1)
    # 1. Update or initialize state
    fake.close_connections = True
    # 2. Execute the operation
    fake.set_nodes(n0=leader_status(term=1, confirmed=True))
    # 3. Update or initialize state
    cluster = NativeRaftCluster(
        {"n0": fake.urls["n0"]},
        internal_token=TOKEN,
        client_timeout=0.5,
    )
    # 4. Handle guarded operations and failures
    try:
        assert cluster.statuses()["n0"]["role"] == "leader"
        assert cluster.statuses()["n0"]["role"] == "leader"
        assert len(fake.status_requests) == 2
        assert fake.connection_count == 2
    finally:
        cluster.close()
        fake.close()


def test_native_cluster_client_timeout_is_configurable_and_separate(
    monkeypatch,
):
    """Verify client HTTP timeout is independent from transport timeout."""
    # 0. Update or initialize state
    fake = FakeNativeCluster(size=1, status_delay=0.2)
    # 1. Execute the operation
    fake.set_nodes(n0=leader_status(term=1, confirmed=True))
    # 2. Handle guarded operations and failures
    try:
        monkeypatch.setenv("SDCAL_RAFT_TRANSPORT_TIMEOUT", "0.01")
        monkeypatch.setenv("SDCAL_CLUSTER_CLIENT_TIMEOUT", "1.0")
        cluster = NativeRaftCluster(
            {"n0": fake.urls["n0"]}, internal_token=TOKEN
        )
        try:
            assert cluster.client_timeout == 1.0
            assert transport_from_environment({}).timeout == 0.01
            assert cluster.statuses()["n0"]["role"] == "leader"
        finally:
            cluster.close()

        short = NativeRaftCluster(
            {"n0": fake.urls["n0"]},
            internal_token=TOKEN,
            client_timeout=0.05,
        )
        try:
            started = time.monotonic()
            assert short.statuses() == {}
            assert time.monotonic() - started < 0.19
        finally:
            short.close()

        monkeypatch.setenv("SDCAL_CLUSTER_CLIENT_TIMEOUT", "0")
        with pytest.raises(ValueError, match="client timeout"):
            NativeRaftCluster({"n0": fake.urls["n0"]})
    finally:
        fake.close()


def test_native_cluster_passes_wait_timeout_to_leader(fake_cluster):
    """Verify incremental long-poll duration reaches the leader endpoint."""
    # 0. Execute the operation
    fake_cluster.set_nodes(n0=leader_status(term=1, confirmed=True))
    # 1. Update or initialize state
    cluster = NativeRaftCluster(
        {"n0": fake_cluster.urls["n0"]},
        internal_token=TOKEN,
        client_timeout=1.0,
    )
    # 2. Handle guarded operations and failures
    try:
        page = cluster.sync(
            since=0,
            limit=100,
            user_id="bob",
            include_snapshot=False,
            wait_timeout=0.5,
        )
    finally:
        cluster.close()

    # 3. Validate the expected condition
    assert page == fake_cluster.sync_data
    # 4. Validate the expected condition
    assert fake_cluster.sync_queries[-1]["wait_timeout"] == ["0.5"]


def test_native_cluster_sends_configured_internal_token(fake_cluster):
    """Verify protected leader endpoints receive the shared secret."""
    # 0. Execute the operation
    fake_cluster.set_nodes(
        n0=leader_status(term=1, confirmed=True),
        n1=follower_status(leader="n0", term=1, node="n1"),
        n2=follower_status(leader="n0", term=1, node="n2"),
        n3=follower_status(leader="n0", term=1, node="n3"),
        n4=follower_status(leader="n0", term=1, node="n4"),
    )
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Validate the expected condition
    assert cluster.accounts_snapshot() == fake_cluster.accounts
    # 3. Validate the expected condition
    assert fake_cluster.state_requests == []
    # 4. Execute the operation
    cluster.close()

    # 5. Update or initialize state
    wrong = NativeRaftCluster(
        {"n0": fake_cluster.urls["n0"]},
        internal_token="wrong-token",
        client_timeout=0.5,
    )
    # 6. Handle guarded operations and failures
    try:
        with pytest.raises(NoLeaderError):
            wrong.accounts_snapshot()
    finally:
        wrong.close()
    # 7. Validate the expected condition
    assert fake_cluster.auth_rejections
    # 8. Validate the expected condition
    assert all(status == 403 for status, _ in fake_cluster.auth_rejections)


def test_native_cluster_availability_uses_one_snapshot(fake_cluster):
    """Verify availability is computed locally from one leader snapshot."""
    # 0. Execute the operation
    fake_cluster.set_nodes(
        n0=leader_status(term=1, confirmed=True),
        n1=follower_status(leader="n0", term=1, node="n1"),
        n2=follower_status(leader="n0", term=1, node="n2"),
        n3=follower_status(leader="n0", term=1, node="n3"),
        n4=follower_status(leader="n0", term=1, node="n4"),
    )
    # 1. Update or initialize state
    cluster = fake_cluster.client()

    # 2. Update or initialize state
    result = cluster.availability(
        ["alice"],
        "2026-11-21T09:30:00Z",
        "2026-11-21T10:30:00Z",
        None,
    )

    # 3. Validate the expected condition
    assert result == {"users": {"alice": "busy"}, "as_of": 4}
    # 4. Validate the expected condition
    assert fake_cluster.state_requests == [("n0", False)]
    # 5. Execute the operation
    cluster.close()


class StubNativeApiCluster:
    """Minimal native facade used to exercise every API route."""

    # 0. Define a supporting implementation
    def status(self):
        """Return a healthy native cluster status."""
        # 0. Return the prepared result
        return {
            "service": "sd-calendario",
            "middleware": "native",
            "leader_id": "n0",
            "replicas": {"n0": {"role": "leader", "term": 1}},
            "expected_replicas": 1,
            "alive_replicas": 1,
            "quorum_size": 1,
            "quorum_available": True,
            "applied_index": 4,
        }

    # 1. Define a supporting implementation
    def snapshot(self):
        """Return the shared test snapshot."""
        # 0. Return the prepared result
        return copy.deepcopy(SNAPSHOT)

    # 2. Define a supporting implementation
    def accounts_snapshot(self):
        """Return an empty account map."""
        # 0. Return the prepared result
        return {}

    # 3. Define a supporting implementation
    def availability(self, *args):
        """Return a minimal availability page."""
        # 0. Return the prepared result
        return {"users": {"alice": "busy"}, "as_of": 4}

    # 4. Define a supporting implementation
    def conflicts(self, *args):
        """Return a minimal conflict page."""
        # 0. Return the prepared result
        return {"user": "alice", "conflicts": [], "as_of": 4}

    # 5. Define a supporting implementation
    def sync(self, *args):
        """Return a minimal synchronization page."""
        # 0. Return the prepared result
        return {"entries": [], "next": 0, "as_of": 4}

    # 6. Define a supporting implementation
    def propose(self, command):
        """Accept one command."""
        # 0. Return the prepared result
        return {"code": 200, "applied_index": 5, "result": {"ok": True}}


def test_api_native_cluster_routes(monkeypatch):
    """Verify every API route works with a native cluster."""
    # 0. Execute the operation
    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes"
    )
    # 1. Execute the operation
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"alice": "a" * 40}))
    # 2. Validate the expected condition
    assert not hasattr(api, "ray")
    # 3. Execute the operation
    api.set_cluster(StubNativeApiCluster())
    # 4. Update or initialize state
    headers = {"Authorization": f"Bearer {'a' * 40}"}
    # 5. Handle guarded operations and failures
    try:
        with TestClient(api.app) as client:
            ready = client.get("/ready")
            status = client.get("/v1/status", headers=headers)
            snapshot = client.get("/v1/kv/*", headers=headers)
            availability = client.get(
                "/v1/availability?users=alice", headers=headers
            )
            conflicts = client.get(
                "/v1/conflicts?user=alice"
                "&start=2026-11-21T09:00:00Z"
                "&end=2026-11-21T10:00:00Z",
                headers=headers,
            )
            sync = client.get("/v1/sync", headers=headers)
            command = client.post(
                "/v1/commands",
                json={
                    "deployment_id": "dep1",
                    "group_id": "team",
                    "msg_id": "01J00000000000000000000002",
                    "type": "REQUEST",
                    "uid": "alice:01J00000000000000000000001",
                    "sender_id": "alice",
                    "key_id": "key1",
                    "sequence": 1,
                    "seen_sequence": 0,
                    "client_sent_at": "2026-11-21T00:00:00Z",
                    "payload": {"title": "Prueba"},
                },
                headers=headers,
            )
    finally:
        api.set_cluster(None)

    # 6. Validate the expected condition
    assert ready.status_code == 200
    # 7. Validate the expected condition
    assert ready.json()["middleware"] == "native"
    # 8. Validate the expected condition
    assert status.status_code == 200
    # 9. Validate the expected condition
    assert status.json()["middleware"] == "native"
    # 10. Validate the expected condition
    assert snapshot.status_code == 200
    # 11. Validate the expected condition
    assert "alice:event-1" in snapshot.json()["events"]
    # 12. Validate the expected condition
    assert availability.status_code == 200
    # 13. Validate the expected condition
    assert availability.json()["as_of"] == 4
    # 14. Validate the expected condition
    assert conflicts.status_code == 200
    # 15. Validate the expected condition
    assert sync.status_code == 200
    # 16. Validate the expected condition
    assert command.status_code == 200
    # 17. Validate the expected condition
    assert command.json()["applied_index"] == 5
