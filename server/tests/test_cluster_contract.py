"""Shared contract tests for the native cluster facade."""

import copy  # Imports copy for implementation support
import json  # Imports json for implementation support
import threading  # Imports threading for implementation support
import urllib.parse  # Imports urllib.parse for implementation support
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # Imports BaseHTTPRequestHandler, ThreadingHTTPServer from http.server for implementation support

import pytest  # Imports pytest for implementation support

from server.native.auth import INTERNAL_TOKEN_HEADER  # Imports INTERNAL_TOKEN_HEADER from server.native.auth for implementation support
from server.native.cluster import NativeRaftCluster  # Imports NativeRaftCluster from server.native.cluster for implementation support
from server.ray_app.raft_cluster import NoLeaderError  # Imports NoLeaderError from server.ray_app.raft_cluster for implementation support

CLUSTER_TOKEN = "cluster-contract-internal-token"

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


class FakeClusterState:
    """In-memory state exercised through both cluster implementations."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize an empty cluster state and its call counters."""
        # 0. Update or initialize state
        self.nodes = {}
        # 1. Update or initialize state
        self.status_calls = {}
        # 2. Update or initialize state
        self.propose_calls = []
        # 3. Update or initialize state
        self.propose_modes = {}
        # 4. Update or initialize state
        self.read_failures = {}
        # 5. Update or initialize state
        self.snapshot_calls = []
        # 6. Update or initialize state
        self.sync_calls = []
        # 7. Update or initialize state
        self.committed = []
        # 8. Update or initialize state
        self.dedupe = {}
        # 9. Update or initialize state
        self.applied_index = 0
        # 10. Update or initialize state
        self.snapshot_data = copy.deepcopy(SNAPSHOT)
        # 11. Update or initialize state
        self.accounts_data = {"alice": {"password_salt": "s", "password_hash": "h"}}
        # 12. Update or initialize state
        self.sync_data = {
            "entries": [{"index": 1}],
            "next": 1,
            "as_of": 4,
        }

    # 1. Define a supporting implementation
    def set_node(self, node_id, **fields):
        """Create or replace one replica status payload."""
        # 0. Update or initialize state
        status = {
            "node_id": node_id,
            "role": "follower",
            "term": 1,
            "leader_id": None,
            "last_applied": 0,
            "commit_index": 0,
            "last_log_index": 0,
            "quorum_confirmed": True,
        }
        # 1. Execute the operation
        status.update(fields)
        # 2. Update or initialize state
        self.nodes[node_id] = status

    # 2. Define a supporting implementation
    def status(self, node_id):
        """Record and return one replica status."""
        # 0. Update or initialize state
        self.status_calls[node_id] = self.status_calls.get(node_id, 0) + 1
        # 1. Apply conditional handling
        if node_id not in self.nodes:
            raise KeyError(node_id)
        # 2. Return the prepared result
        return copy.deepcopy(self.nodes[node_id])

    # 3. Define a supporting implementation
    def commit(self, command):
        """Apply one command with sender/msg deduplication."""
        # 0. Update or initialize state
        key = (command.get("sender_id"), command.get("msg_id"))
        # 1. Apply conditional handling
        if key in self.dedupe:
            result = copy.deepcopy(self.dedupe[key])
            result["deduplicated"] = True
            return result
        # 2. Apply an in-place state update
        self.applied_index += 1
        # 3. Update or initialize state
        result = {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": {"ok": True},
        }
        # 4. Execute the operation
        self.committed.append(copy.deepcopy(command))
        # 5. Update or initialize state
        self.dedupe[key] = copy.deepcopy(result)
        # 6. Return the prepared result
        return result

    # 4. Define a supporting implementation
    def promote_after_death(self, old_leader, new_leader, term):
        """Remove a dead leader and promote another replica in a new term."""
        # 0. Execute the operation
        self.nodes.pop(old_leader, None)
        # 1. Update or initialize state
        existing = self.nodes.get(new_leader, {})
        # 2. Execute the operation
        existing.update(
            {
                "node_id": new_leader,
                "role": "leader",
                "term": term,
                "leader_id": new_leader,
                "quorum_confirmed": True,
            }
        )
        # 3. Update or initialize state
        self.nodes[new_leader] = existing

    # 5. Define a supporting implementation
    def read_state(self, node_id, include_log=False):
        """Record and return the leader state snapshot."""
        # 0. Execute the operation
        self.snapshot_calls.append(node_id)
        # 1. Update or initialize state
        failure = self.read_failures.get(node_id, 0)
        # 2. Apply conditional handling
        if failure > 0:
            self.read_failures[node_id] = failure - 1
            raise RuntimeError("state read failed")
        # 3. Update or initialize state
        result = copy.deepcopy(self.snapshot_data)
        # 4. Apply conditional handling
        if include_log:
            result["log"] = [{"index": 1}]
        # 5. Return the prepared result
        return result

    # 6. Define a supporting implementation
    def read_accounts(self, node_id):
        """Return the leader account snapshot."""
        # 0. Remove state that is no longer needed
        del node_id
        # 1. Return the prepared result
        return copy.deepcopy(self.accounts_data)

    # 7. Define a supporting implementation
    def read_sync(self, node_id, since, limit, user_id, include_snapshot):
        """Record and return one synchronization page."""
        # 0. Execute the operation
        self.sync_calls.append(
            (node_id, since, limit, user_id, include_snapshot)
        )
        # 1. Return the prepared result
        return copy.deepcopy(self.sync_data)


class ContractBackend:
    """Common interface exposed by the backend-specific harness."""

    # 0. Update or initialize state
    expected_middleware = ""

    # 1. Define a supporting implementation
    def __init__(self, state):
        """Keep the shared state used by every contract test."""
        # 0. Update or initialize state
        self.state = state
        # 1. Update or initialize state
        self.propose_calls = []

    # 2. Define a supporting implementation
    def set_node(self, node_id, **fields):
        """Set one replica status in the shared state."""
        # 0. Execute the operation
        self.state.set_node(node_id, **fields)

    # 3. Define a supporting implementation
    def remove_node(self, node_id):
        """Remove a replica from the reachable state."""
        # 0. Execute the operation
        self.state.nodes.pop(node_id, None)

    # 4. Define a supporting implementation
    def fail_propose_not_leader(self, node_id):
        """Make one replica reject proposals as a non-leader."""
        # 0. Update or initialize state
        self.state.propose_modes[node_id] = "not_leader"

    # 5. Define a supporting implementation
    def script_commit_then_die(self, node_id, new_leader, term):
        """Commit then fail before replying, promoting ``new_leader``."""
        # 0. Update or initialize state
        self.state.propose_modes[node_id] = (
            "commit_then_die",
            new_leader,
            term,
        )

    # 6. Define a supporting implementation
    def fail_reads(self, node_id, times):
        """Fail the next ``times`` leader state-snapshot reads."""
        # 0. Update or initialize state
        self.state.read_failures[node_id] = times

    # 7. Define a supporting implementation
    def make_cluster(self):
        """Build the backend's cluster facade over the current nodes."""
        # 0. Report the error condition
        raise NotImplementedError

    # 8. Define a supporting implementation
    def close(self):
        """Release backend-specific resources."""


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    """Threaded test server that leaves connections alive for reuse."""

    # 0. Update or initialize state
    daemon_threads = True
    # 1. Update or initialize state
    allow_reuse_address = True


class NativeContractBackend(ContractBackend):
    """Contract backend backed by the real NativeRaftCluster over HTTP."""

    # 0. Update or initialize state
    expected_middleware = "native"

    # 1. Define a supporting implementation
    def __init__(self, state):
        """Start one local HTTP endpoint per possible replica."""
        # 0. Execute the operation
        super().__init__(state)
        # 1. Update or initialize state
        self.clusters = []
        # 2. Update or initialize state
        self.servers = []
        # 3. Update or initialize state
        self.threads = []
        # 4. Update or initialize state
        self.urls = {}
        # 5. Update or initialize state
        self.connection_count = 0
        # 6. Iterate through the items
        for index in range(5):
            node_id = f"n{index}"
            server = self._start_server(node_id)
            self.servers.append(server)
            self.threads.append(
                threading.Thread(
                    target=server.serve_forever,
                    kwargs={"poll_interval": 0.01},
                    daemon=True,
                )
            )
            self.threads[-1].start()
            host, port = server.server_address[:2]
            self.urls[node_id] = f"http://{host}:{port}"

    # 2. Define a supporting implementation
    def _start_server(self, node_id):
        """Create the request handler closure for one replica endpoint."""
        # 0. Update or initialize state
        backend = self

        # 1. Define a supporting data or behavior type
        class Handler(BaseHTTPRequestHandler):
            """Describe what Handler class does.
            """
            # 0. Update or initialize state
            protocol_version = "HTTP/1.1"

            # 1. Define a supporting implementation
            def log_message(self, format, *args):
                """Silence per-request server logging."""
                # 0. Remove state that is no longer needed
                del format, args

            # 2. Define a supporting implementation
            def setup(self):
                """Count every accepted TCP connection."""
                # 0. Apply an in-place state update
                backend.connection_count += 1
                # 1. Execute the operation
                super().setup()

            # 3. Define a supporting implementation
            def _send_json(self, status, payload):
                """Send one JSON response with an explicit content length."""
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

            # 4. Define a supporting implementation
            def _authorized(self):
                """Reject missing or incorrect internal tokens."""
                # 0. Update or initialize state
                token = self.headers.get(INTERNAL_TOKEN_HEADER)
                # 1. Apply conditional handling
                if token is None:
                    self._send_json(
                        401, {"detail": {"reason": "internal_token_required"}}
                    )
                    return False
                # 2. Apply conditional handling
                if token != CLUSTER_TOKEN:
                    self._send_json(
                        403, {"detail": {"reason": "internal_token_invalid"}}
                    )
                    return False
                # 3. Return the prepared result
                return True

            # 5. Define a supporting implementation
            def _body(self):
                """Read and decode a JSON request body."""
                # 0. Update or initialize state
                length = int(self.headers.get("Content-Length", "0"))
                # 1. Return the prepared result
                return json.loads(self.rfile.read(length) or b"{}")

            # 6. Define a supporting implementation
            def do_GET(self):
                """Serve status and authenticated leader read endpoints."""
                # 0. Update or initialize state
                parsed = urllib.parse.urlsplit(self.path)
                # 1. Update or initialize state
                query = urllib.parse.parse_qs(parsed.query)
                # 2. Apply conditional handling
                if parsed.path == "/status":
                    try:
                        status = backend.state.status(node_id)
                    except KeyError:
                        self._send_json(404, {"detail": "unknown replica"})
                        return
                    self._send_json(200, status)
                    return
                # 3. Apply conditional handling
                if parsed.path not in ("/state", "/accounts", "/sync"):
                    self._send_json(404, {"detail": "not found"})
                    return
                # 4. Apply conditional handling
                if not self._authorized():
                    return
                # 5. Apply conditional handling
                if parsed.path == "/state":
                    try:
                        include_log = query.get(
                            "include_log", ["false"]
                        )[0].lower() in ("1", "true", "yes")
                        payload = backend.state.read_state(
                            node_id, include_log
                        )
                    except RuntimeError as exc:
                        self._send_json(500, {"detail": str(exc)})
                        return
                    self._send_json(200, payload)
                    return
                # 6. Apply conditional handling
                if parsed.path == "/accounts":
                    self._send_json(
                        200, backend.state.read_accounts(node_id)
                    )
                    return
                # 7. Update or initialize state
                since = int(query.get("since", ["0"])[0])
                # 8. Update or initialize state
                limit = int(query.get("limit", ["100"])[0])
                # 9. Update or initialize state
                user_id = query.get("user_id", [None])[0]
                # 10. Update or initialize state
                include_snapshot = query.get(
                    "include_snapshot", ["true"]
                )[0].lower() in ("1", "true", "yes")
                # 11. Execute the operation
                self._send_json(
                    200,
                    backend.state.read_sync(
                        node_id, since, limit, user_id, include_snapshot
                    ),
                )

            # 7. Define a supporting implementation
            def do_POST(self):
                """Serve authenticated proposal requests."""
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
                command = self._body()
                # 4. Execute the operation
                backend.propose_calls.append(
                    (node_id, copy.deepcopy(command))
                )
                # 5. Update or initialize state
                mode = backend.state.propose_modes.get(node_id)
                # 6. Apply conditional handling
                if mode == "not_leader":
                    self._send_json(
                        409,
                        {"detail": {"reason": "raft: not the leader"}},
                    )
                    return
                # 7. Apply conditional handling
                if isinstance(mode, tuple) and mode[0] == "commit_then_die":
                    backend.state.commit(command)
                    backend.state.promote_after_death(
                        node_id, mode[1], mode[2]
                    )
                    self.close_connection = True
                    self.connection.close()
                    return
                # 8. Execute the operation
                self._send_json(200, backend.state.commit(command))

        # 2. Return the prepared result
        return ReusableThreadingHTTPServer(("127.0.0.1", 0), Handler)

    # 3. Define a supporting implementation
    def make_cluster(self):
        """Return a NativeRaftCluster over the test HTTP endpoints."""
        # 0. Update or initialize state
        replicas = {
            node_id: self.urls[node_id] for node_id in self.state.nodes
        }
        # 1. Update or initialize state
        cluster = NativeRaftCluster(
            replicas,
            internal_token=CLUSTER_TOKEN,
            client_timeout=0.5,
        )
        # 2. Execute the operation
        self.clusters.append(cluster)
        # 3. Return the prepared result
        return cluster

    # 4. Define a supporting implementation
    def close(self):
        """Close cluster clients and stop the local HTTP servers."""
        # 0. Iterate through the items
        for cluster in self.clusters:
            cluster.close()
        # 1. Iterate through the items
        for server in self.servers:
            server.shutdown()
            server.server_close()
        # 2. Iterate through the items
        for thread in self.threads:
            thread.join(timeout=2.0)


@pytest.fixture
def backend():
    """Run the contract tests against the native cluster backend."""
    # 0. Update or initialize state
    state = FakeClusterState()
    # 1. Update or initialize state
    harness = NativeContractBackend(state)
    # 2. Handle guarded operations and failures
    try:
        yield harness
    finally:
        harness.close()


def command(msg_id="m1"):
    """Build one minimal command carrying sender/msg identity."""
    # 0. Return the prepared result
    return {
        "sender_id": "alice",
        "msg_id": msg_id,
        "payload": {"title": "Cita"},
    }


def test_contract_propose_uses_the_highest_term_leader(backend):
    """Verify proposal routes to the highest-term leader."""
    # 0. Execute the operation
    backend.set_node("n0", role="leader", term=1, leader_id="n0", last_applied=1)
    # 1. Execute the operation
    backend.set_node("n1", role="leader", term=3, leader_id="n1", last_applied=5)
    # 2. Execute the operation
    backend.set_node("n2", term=3, leader_id="n1", last_applied=4)
    # 3. Update or initialize state
    cluster = backend.make_cluster()

    # 4. Update or initialize state
    result = cluster.propose(command())

    # 5. Validate the expected condition
    assert result["code"] == 200
    # 6. Validate the expected condition
    assert result["deduplicated"] is False
    # 7. Validate the expected condition
    assert backend.propose_calls == [("n1", command())]
    # 8. Validate the expected condition
    assert backend.state.committed == [command()]


def test_contract_propose_retries_three_times_then_reports_unavailable(backend):
    """Verify proposal attempts three times before NoLeaderError."""
    # 0. Execute the operation
    backend.set_node("n0", role="leader", term=1, leader_id="n0")
    # 1. Execute the operation
    backend.fail_propose_not_leader("n0")
    # 2. Update or initialize state
    cluster = backend.make_cluster()

    # 3. Use resources within a scoped context
    with pytest.raises(NoLeaderError, match="raft: leader unavailable"):
        cluster.propose(command())

    # 4. Validate the expected condition
    assert [node for node, _ in backend.propose_calls] == ["n0", "n0", "n0"]


def test_contract_propose_without_leader_reports_no_leader(backend):
    """Verify proposal fails immediately when no replica claims leadership."""
    # 0. Execute the operation
    backend.set_node("n0", role="follower", term=1)
    # 1. Execute the operation
    backend.set_node("n1", role="follower", term=1)
    # 2. Update or initialize state
    cluster = backend.make_cluster()

    # 3. Use resources within a scoped context
    with pytest.raises(NoLeaderError, match="raft: no leader available"):
        cluster.propose(command())

    # 4. Validate the expected condition
    assert backend.propose_calls == []


def test_contract_commit_before_response_dedupes_on_new_leader(backend):
    """Verify a retry after an unacknowledged commit does not duplicate it."""
    # 0. Execute the operation
    backend.set_node("n0", role="leader", term=1, leader_id="n0")
    # 1. Execute the operation
    backend.set_node("n1", role="follower", term=1, leader_id="n0")
    # 2. Execute the operation
    backend.script_commit_then_die("n0", "n1", 2)
    # 3. Update or initialize state
    cluster = backend.make_cluster()

    # 4. Update or initialize state
    result = cluster.propose(command())

    # 5. Validate the expected condition
    assert result["code"] == 200
    # 6. Validate the expected condition
    assert result["deduplicated"] is True
    # 7. Validate the expected condition
    assert len(backend.state.committed) == 1
    # 8. Validate the expected condition
    assert [node for node, _ in backend.propose_calls] == ["n0", "n1"]


def test_contract_status_aggregates_cluster_fields(backend):
    """Verify status exposes every required field and the leader index."""
    # 0. Execute the operation
    backend.set_node(
        "n0",
        role="leader",
        term=3,
        leader_id="n0",
        last_applied=12,
        quorum_confirmed=True,
    )
    # 1. Execute the operation
    backend.set_node(
        "n1",
        role="follower",
        term=3,
        leader_id="n0",
        last_applied=11,
        quorum_confirmed=True,
    )
    # 2. Update or initialize state
    cluster = backend.make_cluster()

    # 3. Update or initialize state
    status = cluster.status()

    # 4. Validate the expected condition
    assert status["service"] == "sd-calendario"
    # 5. Validate the expected condition
    assert status["middleware"] == backend.expected_middleware
    # 6. Validate the expected condition
    assert status["leader_id"] == "n0"
    # 7. Validate the expected condition
    assert set(status["replicas"]) == {"n0", "n1"}
    # 8. Validate the expected condition
    assert status["expected_replicas"] == 2
    # 9. Validate the expected condition
    assert status["alive_replicas"] == 2
    # 10. Validate the expected condition
    assert status["quorum_size"] == 2
    # 11. Validate the expected condition
    assert status["quorum_available"] is True
    # 12. Validate the expected condition
    assert status["applied_index"] == 12


def test_contract_reads_delegate_to_the_leader(backend):
    """Verify snapshot, account and sync reads use leader endpoints."""
    # 0. Execute the operation
    backend.set_node("n0", role="leader", term=2, leader_id="n0")
    # 1. Execute the operation
    backend.set_node("n1", role="follower", term=2, leader_id="n0")
    # 2. Update or initialize state
    cluster = backend.make_cluster()

    # 3. Validate the expected condition
    assert cluster.snapshot() == backend.state.snapshot_data
    # 4. Update or initialize state
    with_log = cluster.snapshot(include_log=True)
    # 5. Validate the expected condition
    assert with_log["log"] == [{"index": 1}]
    # 6. Validate the expected condition
    assert cluster.accounts_snapshot() == backend.state.accounts_data
    # 7. Validate the expected condition
    assert cluster.sync(7, 25, "alice", False) == backend.state.sync_data

    # 8. Validate the expected condition
    assert backend.state.snapshot_calls == ["n0", "n0"]
    # 9. Validate the expected condition
    assert backend.state.sync_calls == [("n0", 7, 25, "alice", False)]
    # 10. Use resources within a scoped context
    with pytest.raises(ValueError, match="invalid_sync_limit"):
        cluster.sync(0, 1001)
    # 11. Use resources within a scoped context
    with pytest.raises(ValueError, match="invalid_sync_cursor"):
        cluster.sync(-1)


def test_contract_calendar_queries_use_one_leader_snapshot(backend):
    """Verify availability and conflicts each read one snapshot."""
    # 0. Execute the operation
    backend.set_node("n0", role="leader", term=2, leader_id="n0")
    # 1. Execute the operation
    backend.set_node("n1", role="follower", term=2, leader_id="n0")
    # 2. Update or initialize state
    cluster = backend.make_cluster()

    # 3. Update or initialize state
    availability = cluster.availability(
        ["alice"],
        "2026-11-21T09:30:00Z",
        "2026-11-21T10:30:00Z",
        None,
    )
    # 4. Validate the expected condition
    assert availability == {
        "users": {"alice": "busy"},
        "as_of": 4,
    }
    # 5. Validate the expected condition
    assert backend.state.snapshot_calls == ["n0"]

    # 6. Execute the operation
    backend.state.snapshot_calls.clear()
    # 7. Update or initialize state
    conflicts = cluster.conflicts(
        "alice",
        "2026-11-21T09:30:00Z",
        "2026-11-21T10:30:00Z",
    )
    # 8. Validate the expected condition
    assert conflicts["user"] == "alice"
    # 9. Validate the expected condition
    assert conflicts["as_of"] == 4
    # 10. Validate the expected condition
    assert [item["uid"] for item in conflicts["conflicts"]] == [
        "alice:event-1"
    ]
    # 11. Validate the expected condition
    assert backend.state.snapshot_calls == ["n0"]


def test_contract_read_failures_retry_then_report_unavailable(backend):
    """Verify leader reads retry three times before NoLeaderError."""
    # 0. Execute the operation
    backend.set_node("n0", role="leader", term=2, leader_id="n0")
    # 1. Execute the operation
    backend.fail_reads("n0", 3)
    # 2. Update or initialize state
    cluster = backend.make_cluster()

    # 3. Use resources within a scoped context
    with pytest.raises(NoLeaderError, match="raft: leader unavailable"):
        cluster.snapshot()

    # 4. Validate the expected condition
    assert backend.state.snapshot_calls == ["n0", "n0", "n0"]
