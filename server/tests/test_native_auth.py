"""Tests for shared-secret authentication on internal replica endpoints."""

import pytest
from fastapi.testclient import TestClient

from server.native.auth import (
    INTERNAL_TOKEN_HEADER,
    InternalAuth,
    resolve_internal_auth,
)
from server.native.replica import ReplicaRuntime, create_replica_app
from server.ray_app.consensus.codec import encode
from server.ray_app.consensus.messages import PreVote, PreVoteResponse

TOKEN = "internal-test-token-that-is-long-enough"


class AuthReplica:
    """Minimal replica exposing every protected endpoint's behavior."""

    def __init__(self):
        """Initialize the fake replica state."""
        self.closed = False
        self.proposals = []
        self.snapshots = 0

    def tick(self):
        """Do nothing; the auth tests do not exercise consensus."""

    def status(self):
        """Return a minimal replica status."""
        return {"node_id": "n0", "role": "leader", "term": 1}

    def handle_message(self, message):
        """Accept one Raft RPC and return a deterministic reply."""
        del message
        return PreVoteResponse(0, True)

    def propose(self, command):
        """Record and accept one proposal."""
        self.proposals.append(command)
        return {"code": 200, "applied_index": 1, "result": {}}

    def take_snapshot(self):
        """Record one snapshot request."""
        self.snapshots += 1
        return True

    def state_snapshot(self, include_log=False):
        """Return a minimal state projection."""
        return {"events": {}, "applied_index": 1}

    def accounts_snapshot(self):
        """Return an empty account map."""
        return {}

    def sync(
        self,
        since=0,
        limit=100,
        user_id=None,
        include_snapshot=True,
    ):
        """Return an empty synchronization page."""
        return {"entries": [], "next": since, "as_of": 1}

    def close(self):
        """Mark the replica closed."""
        self.closed = True


PROTECTED_REQUESTS = [
    ("GET", "/status", None),
    ("GET", "/metrics", None),
    ("POST", "/metrics/reset", None),
    ("POST", "/propose", {"msg_id": "m1"}),
    ("POST", "/snapshot", None),
    ("GET", "/state", None),
    ("GET", "/accounts", None),
    ("GET", "/keys", None),
    ("GET", "/sync", None),
]


def make_client(auth):
    """Build a test client around a runtime using the supplied auth policy."""
    replica = AuthReplica()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=60.0)
    return TestClient(create_replica_app(runtime, internal_auth=auth))


def test_internal_token_is_required_unless_explicit_dev_mode_is_enabled():
    """Verify startup refuses an unauthenticated internal surface."""
    with pytest.raises(ValueError, match="SDCAL_INTERNAL_TOKEN"):
        resolve_internal_auth(environ={})

    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_DEV_MODE": "1"})
    assert auth.dev_mode is True
    assert auth.token is None


def test_resolve_internal_auth_trims_surrounding_whitespace():
    """Verify the replica and clients agree when the env secret is padded."""
    auth = resolve_internal_auth(
        environ={"SDCAL_INTERNAL_TOKEN": f"  {TOKEN}  "}
    )
    assert auth.token == TOKEN
    with make_client(auth) as client:
        response = client.get(
            "/accounts", headers={INTERNAL_TOKEN_HEADER: TOKEN}
        )
    assert response.status_code == 200


def test_protected_endpoints_reject_missing_and_wrong_tokens():
    """Verify missing headers get 401 and incorrect secrets get 403."""
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    with make_client(auth) as client:
        for method, path, body in PROTECTED_REQUESTS:
            kwargs = {"json": body} if body is not None else {}
            missing = client.request(method, path, **kwargs)
            assert missing.status_code == 401, (method, path, missing.text)
            wrong = client.request(
                method,
                path,
                headers={INTERNAL_TOKEN_HEADER: "not-the-token"},
                **kwargs,
            )
            assert wrong.status_code == 403, (method, path, wrong.text)


def test_protected_endpoints_accept_the_configured_token():
    """Verify the configured secret authorizes every protected endpoint."""
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    headers = {INTERNAL_TOKEN_HEADER: TOKEN}
    with make_client(auth) as client:
        for method, path, body in PROTECTED_REQUESTS:
            kwargs = {"json": body} if body is not None else {}
            response = client.request(
                method, path, headers=headers, **kwargs
            )
            assert response.status_code == 200, (
                method,
                path,
                response.status_code,
                response.text,
            )


def test_explicit_dev_mode_allows_requests_without_a_token():
    """Verify an explicitly configured dev surface keeps working."""
    auth = InternalAuth.dev()
    with make_client(auth) as client:
        response = client.post("/propose", json={"msg_id": "m1"})
    assert response.status_code == 200


def test_message_endpoint_requires_the_internal_token():
    """Verify Raft RPC injection is rejected without the shared secret."""
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    payload = encode(PreVote(1, "n1", 0, 0))
    headers = {"content-type": "application/octet-stream"}
    with make_client(auth) as client:
        missing = client.post(
            "/message", content=payload, headers=headers
        )
        assert missing.status_code == 401
        wrong = client.post(
            "/message",
            content=payload,
            headers={**headers, INTERNAL_TOKEN_HEADER: "not-the-token"},
        )
        assert wrong.status_code == 403
        accepted = client.post(
            "/message",
            content=payload,
            headers={**headers, INTERNAL_TOKEN_HEADER: TOKEN},
        )
        assert accepted.status_code == 200


def test_non_ascii_internal_token_is_rejected_without_a_server_error():
    """Verify an invalid Unicode header gets a normal auth rejection, not 500."""
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    assert auth.accepts("tökén") == 403
    with make_client(auth) as client:
        response = client.get(
            "/accounts",
            headers={INTERNAL_TOKEN_HEADER: "tökén".encode("latin-1")},
        )
    assert response.status_code == 403


def test_public_health_does_not_require_the_token_but_status_does():
    """Verify only the minimal liveness probe remains unauthenticated."""
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    with make_client(auth) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/status").status_code == 401
        assert client.get(
            "/status", headers={INTERNAL_TOKEN_HEADER: TOKEN}
        ).status_code == 200
