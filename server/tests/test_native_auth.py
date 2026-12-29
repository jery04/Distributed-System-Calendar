"""Tests for shared-secret authentication on internal replica endpoints."""

import pytest  # Imports pytest for implementation support
from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

from server.native.auth import (  # Imports INTERNAL_TOKEN_HEADER, InternalAuth, resolve_internal_auth from server.native.auth for implementation support
    INTERNAL_TOKEN_HEADER,
    InternalAuth,
    resolve_internal_auth,
)
from server.native.replica import ReplicaRuntime, create_replica_app  # Imports ReplicaRuntime, create_replica_app from server.native.replica for implementation support
from server.ray_app.consensus.codec import encode  # Imports encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import PreVote, PreVoteResponse  # Imports PreVote, PreVoteResponse from server.ray_app.consensus.messages for implementation support

TOKEN = "internal-test-token-that-is-long-enough"


class AuthReplica:
    """Minimal replica exposing every protected endpoint's behavior."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize the fake replica state."""
        # 0. Update or initialize state
        self.closed = False
        # 1. Update or initialize state
        self.proposals = []
        # 2. Update or initialize state
        self.snapshots = 0

    # 1. Define a supporting implementation
    def tick(self):
        """Do nothing; the auth tests do not exercise consensus."""

    # 2. Define a supporting implementation
    def status(self):
        """Return a minimal replica status."""
        # 0. Return the prepared result
        return {"node_id": "n0", "role": "leader", "term": 1}

    # 3. Define a supporting implementation
    def handle_message(self, message):
        """Accept one Raft RPC and return a deterministic reply."""
        # 0. Remove state that is no longer needed
        del message
        # 1. Return the prepared result
        return PreVoteResponse(0, True)

    # 4. Define a supporting implementation
    def propose(self, command):
        """Record and accept one proposal."""
        # 0. Execute the operation
        self.proposals.append(command)
        # 1. Return the prepared result
        return {"code": 200, "applied_index": 1, "result": {}}

    # 5. Define a supporting implementation
    def take_snapshot(self):
        """Record one snapshot request."""
        # 0. Apply an in-place state update
        self.snapshots += 1
        # 1. Return the prepared result
        return True

    # 6. Define a supporting implementation
    def state_snapshot(self, include_log=False):
        """Return a minimal state projection."""
        # 0. Return the prepared result
        return {"events": {}, "applied_index": 1}

    # 7. Define a supporting implementation
    def accounts_snapshot(self):
        """Return an empty account map."""
        # 0. Return the prepared result
        return {}

    # 8. Define a supporting implementation
    def sync(
        self,
        since=0,
        limit=100,
        user_id=None,
        include_snapshot=True,
    ):
        """Return an empty synchronization page."""
        # 0. Return the prepared result
        return {"entries": [], "next": since, "as_of": 1}

    # 9. Define a supporting implementation
    def close(self):
        """Mark the replica closed."""
        # 0. Update or initialize state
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
    # 0. Update or initialize state
    replica = AuthReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=60.0)
    # 2. Return the prepared result
    return TestClient(create_replica_app(runtime, internal_auth=auth))


def test_internal_token_is_required_unless_explicit_dev_mode_is_enabled():
    """Verify startup refuses an unauthenticated internal surface."""
    # 0. Use resources within a scoped context
    with pytest.raises(ValueError, match="SDCAL_INTERNAL_TOKEN"):
        resolve_internal_auth(environ={})

    # 1. Update or initialize state
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_DEV_MODE": "1"})
    # 2. Validate the expected condition
    assert auth.dev_mode is True
    # 3. Validate the expected condition
    assert auth.token is None


def test_resolve_internal_auth_trims_surrounding_whitespace():
    """Verify the replica and clients agree when the env secret is padded."""
    # 0. Update or initialize state
    auth = resolve_internal_auth(
        environ={"SDCAL_INTERNAL_TOKEN": f"  {TOKEN}  "}
    )
    # 1. Validate the expected condition
    assert auth.token == TOKEN
    # 2. Use resources within a scoped context
    with make_client(auth) as client:
        response = client.get(
            "/accounts", headers={INTERNAL_TOKEN_HEADER: TOKEN}
        )
    # 3. Validate the expected condition
    assert response.status_code == 200


def test_protected_endpoints_reject_missing_and_wrong_tokens():
    """Verify missing headers get 401 and incorrect secrets get 403."""
    # 0. Update or initialize state
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    # 1. Use resources within a scoped context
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
    # 0. Update or initialize state
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    # 1. Update or initialize state
    headers = {INTERNAL_TOKEN_HEADER: TOKEN}
    # 2. Use resources within a scoped context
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
    # 0. Update or initialize state
    auth = InternalAuth.dev()
    # 1. Use resources within a scoped context
    with make_client(auth) as client:
        response = client.post("/propose", json={"msg_id": "m1"})
    # 2. Validate the expected condition
    assert response.status_code == 200


def test_message_endpoint_requires_the_internal_token():
    """Verify Raft RPC injection is rejected without the shared secret."""
    # 0. Update or initialize state
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    # 1. Update or initialize state
    payload = encode(PreVote(1, "n1", 0, 0))
    # 2. Update or initialize state
    headers = {"content-type": "application/octet-stream"}
    # 3. Use resources within a scoped context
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
    # 0. Update or initialize state
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    # 1. Validate the expected condition
    assert auth.accepts("tökén") == 403
    # 2. Use resources within a scoped context
    with make_client(auth) as client:
        response = client.get(
            "/accounts",
            headers={INTERNAL_TOKEN_HEADER: "tökén".encode("latin-1")},
        )
    # 3. Validate the expected condition
    assert response.status_code == 403


def test_public_health_does_not_require_the_token_but_status_does():
    """Verify only the minimal liveness probe remains unauthenticated."""
    # 0. Update or initialize state
    auth = resolve_internal_auth(environ={"SDCAL_INTERNAL_TOKEN": TOKEN})
    # 1. Use resources within a scoped context
    with make_client(auth) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/status").status_code == 401
        assert client.get(
            "/status", headers={INTERNAL_TOKEN_HEADER: TOKEN}
        ).status_code == 200
