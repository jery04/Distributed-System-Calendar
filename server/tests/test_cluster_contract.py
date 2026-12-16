"""Shared contract tests for the Ray and native cluster facades."""

import copy
import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

from server.native.auth import INTERNAL_TOKEN_HEADER
from server.native.cluster import NativeRaftCluster
from server.ray_app import raft_cluster as ray_cluster_module
from server.ray_app.consensus.node import NotLeaderError
from server.ray_app.raft_cluster import NoLeaderError, RaftCluster
from server.ray_app.raft_transport import DEFAULT_ACTOR_PREFIX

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

    def __init__(self):
        """Initialize an empty cluster state and its call counters."""
        self.nodes = {}
        self.status_calls = {}
        self.propose_calls = []
        self.propose_modes = {}
        self.read_failures = {}
        self.snapshot_calls = []
        self.sync_calls = []
        self.committed = []
        self.dedupe = {}
        self.applied_index = 0
        self.snapshot_data = copy.deepcopy(SNAPSHOT)
        self.accounts_data = {"alice": {"password_salt": "s", "password_hash": "h"}}
        self.sync_data = {
            "entries": [{"index": 1}],
            "next": 1,
            "as_of": 4,
        }

    def set_node(self, node_id, **fields):
        """Create or replace one replica status payload."""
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
        status.update(fields)
        self.nodes[node_id] = status

    def status(self, node_id):
        """Record and return one replica status."""
        self.status_calls[node_id] = self.status_calls.get(node_id, 0) + 1
        if node_id not in self.nodes:
            raise KeyError(node_id)
        return copy.deepcopy(self.nodes[node_id])

    def commit(self, command):
        """Apply one command with sender/msg deduplication."""
        key = (command.get("sender_id"), command.get("msg_id"))
        if key in self.dedupe:
            result = copy.deepcopy(self.dedupe[key])
            result["deduplicated"] = True
            return result
        self.applied_index += 1
        result = {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": {"ok": True},
        }
        self.committed.append(copy.deepcopy(command))
        self.dedupe[key] = copy.deepcopy(result)
        return result

    def promote_after_death(self, old_leader, new_leader, term):
        """Remove a dead leader and promote another replica in a new term."""
        self.nodes.pop(old_leader, None)
        existing = self.nodes.get(new_leader, {})
        existing.update(
            {
                "node_id": new_leader,
                "role": "leader",
                "term": term,
                "leader_id": new_leader,
                "quorum_confirmed": True,
            }
        )
        self.nodes[new_leader] = existing

    def read_state(self, node_id, include_log=False):
        """Record and return the leader state snapshot."""
        self.snapshot_calls.append(node_id)
        failure = self.read_failures.get(node_id, 0)
        if failure > 0:
            self.read_failures[node_id] = failure - 1
            raise RuntimeError("state read failed")
        result = copy.deepcopy(self.snapshot_data)
        if include_log:
            result["log"] = [{"index": 1}]
        return result

    def read_accounts(self, node_id):
        """Return the leader account snapshot."""
        del node_id
        return copy.deepcopy(self.accounts_data)

    def read_sync(self, node_id, since, limit, user_id, include_snapshot):
        """Record and return one synchronization page."""
        self.sync_calls.append(
            (node_id, since, limit, user_id, include_snapshot)
        )
        return copy.deepcopy(self.sync_data)


class FakeRayError(Exception):
    """Ray call failure raised by the fake object store."""


class _RemoteCall:
    """Deferred actor method call returned by ``.remote``."""

    def __init__(self, node_id, method, args):
        """Store the target replica, method and positional arguments."""
        self.node_id = node_id
        self.method = method
        self.args = args


class _RemoteMethod:
    """Actor method handle exposing a ``remote`` callable."""

    def __init__(self, actor, method):
        """Bind the method name to its actor."""
        self.actor = actor
        self.method = method

    def remote(self, *args):
        """Return a deferred call for ``FakeRay.get``."""
        return _RemoteCall(self.actor.node_id, self.method, args)


class FakeActor:
    """Actor handle exposing the replica methods used by RaftCluster."""

    def __init__(self, node_id):
        """Create remote method handles for one replica."""
        self.node_id = node_id
        for method in (
            "status",
            "propose",
            "state_snapshot",
            "accounts_snapshot",
            "sync",
        ):
            setattr(self, method, _RemoteMethod(self, method))


class FakeRay:
    """Small synchronous Ray stand-in for cluster contract tests."""

    def __init__(self, backend):
        """Bind the fake Ray runtime to its contract backend."""
        self.backend = backend
        self.exceptions = SimpleNamespace(RayError=FakeRayError)

    def get_actor(self, name, namespace=None):
        """Resolve a named actor or raise when its replica is gone."""
        del namespace
        if not name.startswith(DEFAULT_ACTOR_PREFIX):
            raise ValueError(f"unknown actor {name}")
        node_id = name[len(DEFAULT_ACTOR_PREFIX) :]
        if node_id not in self.backend.state.nodes:
            raise ValueError(f"actor {name} is gone")
        return FakeActor(node_id)

    def get(self, ref, timeout=None):
        """Resolve one fake actor call or pass through a plain value."""
        del timeout
        if isinstance(ref, _RemoteCall):
            return self.backend.resolve_call(ref)
        return ref

    def put(self, value):
        """Record an object-store put and return the value unchanged."""
        self.backend.put_calls += 1
        return value

    def wait(self, pending, num_returns=1, timeout=None):
        """Report the first pending item as ready."""
        del timeout
        self.backend.wait_calls += 1
        return pending[:num_returns], pending[num_returns:]


class FakeQueryTask:
    """Synchronous stand-in for the Ray calendar query task."""

    def __init__(self, backend):
        """Bind the task to its contract backend."""
        self.backend = backend

    def remote(self, snapshot, method, args):
        """Run the pure query immediately and return its result."""
        self.backend.query_calls += 1
        return ray_cluster_module._run_calendar_query(snapshot, method, args)


class ContractBackend:
    """Common interface exposed by the two backend-specific harnesses."""

    expected_middleware = ""

    def __init__(self, state):
        """Keep the shared state used by every contract test."""
        self.state = state
        self.propose_calls = []

    def set_node(self, node_id, **fields):
        """Set one replica status in the shared state."""
        self.state.set_node(node_id, **fields)

    def remove_node(self, node_id):
        """Remove a replica from the reachable state."""
        self.state.nodes.pop(node_id, None)

    def fail_propose_not_leader(self, node_id):
        """Make one replica reject proposals as a non-leader."""
        self.state.propose_modes[node_id] = "not_leader"

    def script_commit_then_die(self, node_id, new_leader, term):
        """Commit then fail before replying, promoting ``new_leader``."""
        self.state.propose_modes[node_id] = (
            "commit_then_die",
            new_leader,
            term,
        )

    def fail_reads(self, node_id, times):
        """Fail the next ``times`` leader state-snapshot reads."""
        self.state.read_failures[node_id] = times

    def make_cluster(self):
        """Build the backend's cluster facade over the current nodes."""
        raise NotImplementedError

    def close(self):
        """Release backend-specific resources."""


class RayContractBackend(ContractBackend):
    """Contract backend backed by the real RaftCluster over fake Ray."""

    expected_middleware = "ray"

    def __init__(self, state, monkeypatch):
        """Install the fake Ray module and query task for one test."""
        super().__init__(state)
        self.fake_ray = FakeRay(self)
        self.put_calls = 0
        self.wait_calls = 0
        self.query_calls = 0
        self._monkeypatch = monkeypatch
        monkeypatch.setattr(ray_cluster_module, "ray", self.fake_ray)
        monkeypatch.setattr(
            ray_cluster_module, "calendar_query_task", FakeQueryTask(self)
        )
        monkeypatch.setattr(
            ray_cluster_module, "_RAY_ERRORS", (FakeRayError,)
        )

    def make_cluster(self):
        """Return a RaftCluster targeting the fake named actors."""
        return RaftCluster(list(self.state.nodes))

    def resolve_call(self, call):
        """Execute one deferred actor call against the shared state."""
        if call.method == "status":
            try:
                return self.state.status(call.node_id)
            except KeyError as exc:
                raise FakeRayError("replica is down") from exc
        if call.method == "propose":
            command = call.args[0]
            self.propose_calls.append((call.node_id, copy.deepcopy(command)))
            mode = self.state.propose_modes.get(call.node_id)
            if mode == "not_leader":
                raise NotLeaderError(None)
            if isinstance(mode, tuple) and mode[0] == "commit_then_die":
                self.state.commit(command)
                self.state.promote_after_death(
                    call.node_id, mode[1], mode[2]
                )
                raise FakeRayError("leader died before responding")
            return self.state.commit(command)
        if call.method == "state_snapshot":
            try:
                return self.state.read_state(call.node_id, *call.args)
            except RuntimeError as exc:
                raise FakeRayError(str(exc)) from exc
        if call.method == "accounts_snapshot":
            return self.state.read_accounts(call.node_id)
        if call.method == "sync":
            return self.state.read_sync(call.node_id, *call.args)
        raise AssertionError(f"unexpected Ray actor method {call.method}")


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    """Threaded test server that leaves connections alive for reuse."""

    daemon_threads = True
    allow_reuse_address = True


class NativeContractBackend(ContractBackend):
    """Contract backend backed by the real NativeRaftCluster over HTTP."""

    expected_middleware = "native"

    def __init__(self, state):
        """Start one local HTTP endpoint per possible replica."""
        super().__init__(state)
        self.clusters = []
        self.servers = []
        self.threads = []
        self.urls = {}
        self.connection_count = 0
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

    def _start_server(self, node_id):
        """Create the request handler closure for one replica endpoint."""
        backend = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                """Silence per-request server logging."""
                del format, args

            def setup(self):
                """Count every accepted TCP connection."""
                backend.connection_count += 1
                super().setup()

            def _send_json(self, status, payload):
                """Send one JSON response with an explicit content length."""
                body = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _authorized(self):
                """Reject missing or incorrect internal tokens."""
                token = self.headers.get(INTERNAL_TOKEN_HEADER)
                if token is None:
                    self._send_json(
                        401, {"detail": {"reason": "internal_token_required"}}
                    )
                    return False
                if token != CLUSTER_TOKEN:
                    self._send_json(
                        403, {"detail": {"reason": "internal_token_invalid"}}
                    )
                    return False
                return True

            def _body(self):
                """Read and decode a JSON request body."""
                length = int(self.headers.get("Content-Length", "0"))
                return json.loads(self.rfile.read(length) or b"{}")

            def do_GET(self):
                """Serve status and authenticated leader read endpoints."""
                parsed = urllib.parse.urlsplit(self.path)
                query = urllib.parse.parse_qs(parsed.query)
                if parsed.path == "/status":
                    try:
                        status = backend.state.status(node_id)
                    except KeyError:
                        self._send_json(404, {"detail": "unknown replica"})
                        return
                    self._send_json(200, status)
                    return
                if parsed.path not in ("/state", "/accounts", "/sync"):
                    self._send_json(404, {"detail": "not found"})
                    return
                if not self._authorized():
                    return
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
                if parsed.path == "/accounts":
                    self._send_json(
                        200, backend.state.read_accounts(node_id)
                    )
                    return
                since = int(query.get("since", ["0"])[0])
                limit = int(query.get("limit", ["100"])[0])
                user_id = query.get("user_id", [None])[0]
                include_snapshot = query.get(
                    "include_snapshot", ["true"]
                )[0].lower() in ("1", "true", "yes")
                self._send_json(
                    200,
                    backend.state.read_sync(
                        node_id, since, limit, user_id, include_snapshot
                    ),
                )

            def do_POST(self):
                """Serve authenticated proposal requests."""
                parsed = urllib.parse.urlsplit(self.path)
                if parsed.path != "/propose":
                    self._send_json(404, {"detail": "not found"})
                    return
                if not self._authorized():
                    return
                command = self._body()
                backend.propose_calls.append(
                    (node_id, copy.deepcopy(command))
                )
                mode = backend.state.propose_modes.get(node_id)
                if mode == "not_leader":
                    self._send_json(
                        409,
                        {"detail": {"reason": "raft: not the leader"}},
                    )
                    return
                if isinstance(mode, tuple) and mode[0] == "commit_then_die":
                    backend.state.commit(command)
                    backend.state.promote_after_death(
                        node_id, mode[1], mode[2]
                    )
                    self.close_connection = True
                    self.connection.close()
                    return
                self._send_json(200, backend.state.commit(command))

        return ReusableThreadingHTTPServer(("127.0.0.1", 0), Handler)

    def make_cluster(self):
        """Return a NativeRaftCluster over the test HTTP endpoints."""
        replicas = {
            node_id: self.urls[node_id] for node_id in self.state.nodes
        }
        cluster = NativeRaftCluster(
            replicas,
            internal_token=CLUSTER_TOKEN,
            client_timeout=0.5,
        )
        self.clusters.append(cluster)
        return cluster

    def close(self):
        """Close cluster clients and stop the local HTTP servers."""
        for cluster in self.clusters:
            cluster.close()
        for server in self.servers:
            server.shutdown()
            server.server_close()
        for thread in self.threads:
            thread.join(timeout=2.0)


@pytest.fixture(params=["ray", "native"])
def backend(request, monkeypatch):
    """Run the same contract tests against both cluster backends."""
    state = FakeClusterState()
    if request.param == "ray":
        harness = RayContractBackend(state, monkeypatch)
    else:
        harness = NativeContractBackend(state)
    try:
        yield harness
    finally:
        harness.close()


def command(msg_id="m1"):
    """Build one minimal command carrying sender/msg identity."""
    return {
        "sender_id": "alice",
        "msg_id": msg_id,
        "payload": {"title": "Cita"},
    }


def test_contract_propose_uses_the_highest_term_leader(backend):
    """Verify proposal routes to the highest-term leader."""
    backend.set_node("n0", role="leader", term=1, leader_id="n0", last_applied=1)
    backend.set_node("n1", role="leader", term=3, leader_id="n1", last_applied=5)
    backend.set_node("n2", term=3, leader_id="n1", last_applied=4)
    cluster = backend.make_cluster()

    result = cluster.propose(command())

    assert result["code"] == 200
    assert result["deduplicated"] is False
    assert backend.propose_calls == [("n1", command())]
    assert backend.state.committed == [command()]


def test_contract_propose_retries_three_times_then_reports_unavailable(backend):
    """Verify proposal attempts three times before NoLeaderError."""
    backend.set_node("n0", role="leader", term=1, leader_id="n0")
    backend.fail_propose_not_leader("n0")
    cluster = backend.make_cluster()

    with pytest.raises(NoLeaderError, match="raft: leader unavailable"):
        cluster.propose(command())

    assert [node for node, _ in backend.propose_calls] == ["n0", "n0", "n0"]


def test_contract_propose_without_leader_reports_no_leader(backend):
    """Verify proposal fails immediately when no replica claims leadership."""
    backend.set_node("n0", role="follower", term=1)
    backend.set_node("n1", role="follower", term=1)
    cluster = backend.make_cluster()

    with pytest.raises(NoLeaderError, match="raft: no leader available"):
        cluster.propose(command())

    assert backend.propose_calls == []


def test_contract_commit_before_response_dedupes_on_new_leader(backend):
    """Verify a retry after an unacknowledged commit does not duplicate it."""
    backend.set_node("n0", role="leader", term=1, leader_id="n0")
    backend.set_node("n1", role="follower", term=1, leader_id="n0")
    backend.script_commit_then_die("n0", "n1", 2)
    cluster = backend.make_cluster()

    result = cluster.propose(command())

    assert result["code"] == 200
    assert result["deduplicated"] is True
    assert len(backend.state.committed) == 1
    assert [node for node, _ in backend.propose_calls] == ["n0", "n1"]


def test_contract_status_aggregates_cluster_fields(backend):
    """Verify status exposes every required field and the leader index."""
    backend.set_node(
        "n0",
        role="leader",
        term=3,
        leader_id="n0",
        last_applied=12,
        quorum_confirmed=True,
    )
    backend.set_node(
        "n1",
        role="follower",
        term=3,
        leader_id="n0",
        last_applied=11,
        quorum_confirmed=True,
    )
    cluster = backend.make_cluster()

    status = cluster.status()

    assert status["service"] == "sd-calendario"
    assert status["middleware"] == backend.expected_middleware
    assert status["leader_id"] == "n0"
    assert set(status["replicas"]) == {"n0", "n1"}
    assert status["expected_replicas"] == 2
    assert status["alive_replicas"] == 2
    assert status["quorum_size"] == 2
    assert status["quorum_available"] is True
    assert status["applied_index"] == 12


def test_contract_reads_delegate_to_the_leader(backend):
    """Verify snapshot, account and sync reads use leader endpoints."""
    backend.set_node("n0", role="leader", term=2, leader_id="n0")
    backend.set_node("n1", role="follower", term=2, leader_id="n0")
    cluster = backend.make_cluster()

    assert cluster.snapshot() == backend.state.snapshot_data
    with_log = cluster.snapshot(include_log=True)
    assert with_log["log"] == [{"index": 1}]
    assert cluster.accounts_snapshot() == backend.state.accounts_data
    assert cluster.sync(7, 25, "alice", False) == backend.state.sync_data

    assert backend.state.snapshot_calls == ["n0", "n0"]
    assert backend.state.sync_calls == [("n0", 7, 25, "alice", False)]
    with pytest.raises(ValueError, match="invalid_sync_limit"):
        cluster.sync(0, 1001)
    with pytest.raises(ValueError, match="invalid_sync_cursor"):
        cluster.sync(-1)


def test_contract_calendar_queries_use_one_leader_snapshot(backend):
    """Verify availability and conflicts each read one snapshot."""
    backend.set_node("n0", role="leader", term=2, leader_id="n0")
    backend.set_node("n1", role="follower", term=2, leader_id="n0")
    cluster = backend.make_cluster()

    availability = cluster.availability(
        ["alice"],
        "2026-11-21T09:30:00Z",
        "2026-11-21T10:30:00Z",
        None,
    )
    assert availability == {
        "users": {"alice": "busy"},
        "as_of": 4,
    }
    assert backend.state.snapshot_calls == ["n0"]

    backend.state.snapshot_calls.clear()
    conflicts = cluster.conflicts(
        "alice",
        "2026-11-21T09:30:00Z",
        "2026-11-21T10:30:00Z",
    )
    assert conflicts["user"] == "alice"
    assert conflicts["as_of"] == 4
    assert [item["uid"] for item in conflicts["conflicts"]] == [
        "alice:event-1"
    ]
    assert backend.state.snapshot_calls == ["n0"]


def test_contract_read_failures_retry_then_report_unavailable(backend):
    """Verify leader reads retry three times before NoLeaderError."""
    backend.set_node("n0", role="leader", term=2, leader_id="n0")
    backend.fail_reads("n0", 3)
    cluster = backend.make_cluster()

    with pytest.raises(NoLeaderError, match="raft: leader unavailable"):
        cluster.snapshot()

    assert backend.state.snapshot_calls == ["n0", "n0", "n0"]
