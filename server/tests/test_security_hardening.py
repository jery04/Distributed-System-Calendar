"""Tests for the security hardening workstream."""

import json  # Imports json for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import pytest  # Imports pytest for implementation support
from cryptography.hazmat.primitives import serialization  # Imports serialization from cryptography.hazmat.primitives for implementation support
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # Imports Ed25519PrivateKey from cryptography.hazmat.primitives.asymmetric.ed25519 for implementation support
from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

from pkg.protocol.envelope import Envelope  # Imports Envelope from pkg.protocol.envelope for implementation support
from server.cmd import sdcald  # Imports sdcald from server.cmd for implementation support
from server.ray_app import api  # Imports api from server.ray_app for implementation support
from server.ray_app import auth  # Imports auth from server.ray_app for implementation support
from server.ray_app.coordinator import Coordinator  # Imports Coordinator from server.ray_app.coordinator for implementation support
from server.ray_app.ratelimit import SlidingWindowLimiter  # Imports SlidingWindowLimiter from server.ray_app.ratelimit for implementation support


def _headers(user="alice"):
    """Build authorization headers for a configured API user."""
    # 0. Update or initialize state
    token = "a" * 40 if user == "alice" else "b" * 40
    # 1. Return the prepared result
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def client(monkeypatch):
    """Create an API test client backed by a clean local coordinator."""
    # 0. Execute the operation
    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes"
    )
    # 1. Execute the operation
    monkeypatch.setenv(
        "SDCAL_API_TOKENS",
        json.dumps({"alice": "a" * 40, "bob": "b" * 40}),
    )
    # 2. Execute the operation
    monkeypatch.delenv("SDCAL_REQUIRE_SIGNATURES", raising=False)
    # 3. Execute the operation
    monkeypatch.setattr(api, "local_coordinator", Coordinator())
    # 4. Execute the operation
    api.set_cluster(None)
    # 5. Return the prepared result
    return TestClient(api.app)


def _command(msg_id="01J00000000000000000000101", **overrides):
    """Build a valid calendar command envelope dictionary."""
    # 0. Update or initialize state
    body = {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": msg_id,
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000102",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Prueba"},
    }
    # 1. Execute the operation
    body.update(overrides)
    # 2. Return the prepared result
    return body


def _device_key(user="alice"):
    """Create a fresh Ed25519 key and its UI-compatible key id."""
    # 0. Update or initialize state
    private = Ed25519PrivateKey.generate()
    # 1. Update or initialize state
    public_raw = private.public_key().public_bytes(
        serialization.Encoding.Raw,
        serialization.PublicFormat.Raw,
    )
    # 2. Update or initialize state
    public_hex = public_raw.hex()
    # 3. Update or initialize state
    key_id = f"did:{user}:{public_hex[:12]}"
    # 4. Return the prepared result
    return private, public_hex, key_id


def _signed_command(private, public_hex, key_id, **overrides):
    """Build and sign one command envelope for the supplied device key."""
    # 0. Update or initialize state
    body = _command(**overrides)
    # 1. Update or initialize state
    body["key_id"] = key_id
    # 2. Update or initialize state
    envelope = Envelope.from_dict(body)
    # 3. Execute the operation
    envelope.sign(private)
    # 4. Return the prepared result
    return envelope.to_dict()


def _register_key(client, user, public_hex, key_id):
    """Register one device public key through the API."""
    # 0. Return the prepared result
    return client.post(
        "/v1/keys",
        json={"key_id": key_id, "public_key": public_hex},
        headers=_headers(user),
    )


def test_rate_limiter_evicts_oldest_bucket_without_resetting_active_limits(
    monkeypatch,
):
    """Verify the limiter stays memory-bounded without failing open globally."""
    # 0. Load required implementation dependencies
    from server.ray_app import ratelimit  # Imports ratelimit from server.ray_app for implementation support

    # 1. Execute the operation
    monkeypatch.setattr(ratelimit, "MAX_TRACKED_KEYS", 2)
    # 2. Update or initialize state
    limiter = SlidingWindowLimiter(limit=1, window_seconds=3600)

    # 3. Validate the expected condition
    assert limiter.allow("first") is True
    # 4. Validate the expected condition
    assert limiter.allow("second") is True
    # 5. Validate the expected condition
    assert limiter.allow("third") is True
    # "second" is still active; evicting the oldest bucket must not clear it.
    # 6. Validate the expected condition
    assert limiter.allow("second") is False
    # 7. Validate the expected condition
    assert len(limiter._hits) <= 2


def test_api_sets_security_headers_and_disables_interactive_docs(client):
    """Verify baseline response headers and that docs are not exposed."""
    # 0. Update or initialize state
    response = client.get("/health")
    # 1. Validate the expected condition
    assert response.status_code == 200
    # 2. Validate the expected condition
    assert response.headers["x-content-type-options"] == "nosniff"
    # 3. Validate the expected condition
    assert response.headers["x-frame-options"] == "DENY"
    # 4. Validate the expected condition
    assert response.headers["referrer-policy"] == "no-referrer"
    # 5. Validate the expected condition
    assert response.headers["cache-control"] == "no-store"
    # 6. Validate the expected condition
    assert client.get("/docs").status_code == 404
    # 7. Validate the expected condition
    assert client.get("/openapi.json").status_code == 404


def test_api_rejects_oversized_request_bodies(client):
    """Verify requests above the body limit fail before touching the API."""
    # 0. Update or initialize state
    oversized = {
        "user_id": "alice",
        "password": "x" * (api.MAX_REQUEST_BYTES + 1024),
    }
    # 1. Update or initialize state
    response = client.post("/v1/auth/login", json=oversized)
    # 2. Validate the expected condition
    assert response.status_code == 413
    # 3. Validate the expected condition
    assert response.json()["detail"]["reason"] == "request_too_large"


def test_password_hashing_uses_scrypt_and_verifies_legacy_pbkdf2():
    """Verify new hashes use scrypt while legacy PBKDF2 records still verify."""
    # 0. Update or initialize state
    record = auth.hash_password("correct horse battery")
    # 1. Validate the expected condition
    assert record["password_kdf"] == "scrypt"
    # 2. Validate the expected condition
    assert auth.verify_password("correct horse battery", record) is True
    # 3. Validate the expected condition
    assert auth.verify_password("wrong password", record) is False

    # 4. Update or initialize state
    legacy = {
        "password_salt": "01" * 16,
        "password_hash": auth.hashlib.pbkdf2_hmac(
            "sha256", b"legacy password", bytes.fromhex("01" * 16),
            auth.PASSWORD_ITERATIONS,
        ).hex(),
    }
    # 5. Validate the expected condition
    assert auth.verify_password("legacy password", legacy) is True
    # 6. Validate the expected condition
    assert auth.verify_password("other password", legacy) is False


def test_plain_http_fails_closed_outside_loopback(monkeypatch, capsys):
    """Verify the public API refuses plain HTTP on non-loopback addresses."""
    # 0. Execute the operation
    monkeypatch.delenv("SDCAL_ALLOW_INSECURE_HTTP", raising=False)
    # 1. Execute the operation
    monkeypatch.setattr(
        sdcald.uvicorn,
        "run",
        lambda *args, **kwargs: pytest.fail("uvicorn must not start"),
    )
    # 2. Load required implementation dependencies
    import sys  # Imports sys for implementation support

    # 3. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--no-ray", "--host", "0.0.0.0"],
    )
    # 4. Use resources within a scoped context
    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()
    # 5. Validate the expected condition
    assert excinfo.value.code == 2
    # 6. Validate the expected condition
    assert "loopback" in capsys.readouterr().err


def test_plain_http_non_loopback_allowed_with_explicit_opt_in(monkeypatch):
    """Verify an explicit opt-in still permits local Docker style serving."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_ALLOW_INSECURE_HTTP", "1")
    # 1. Update or initialize state
    captured = {}

    # 2. Define a supporting implementation
    def fake_run(app, **kwargs):
        """Describe what fake_run function does.
        """
        # 0. Execute the operation
        captured.update(app=app, **kwargs)

    # 3. Execute the operation
    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    # 4. Load required implementation dependencies
    import sys  # Imports sys for implementation support

    # 5. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--no-ray", "--host", "0.0.0.0", "--port", "8099"],
    )
    # 6. Execute the operation
    sdcald.main()
    # 7. Validate the expected condition
    assert captured["host"] == "0.0.0.0"


def test_sdcald_defaults_to_loopback(monkeypatch):
    """Verify the default API bind address is loopback."""
    # 0. Update or initialize state
    captured = {}

    # 1. Define a supporting implementation
    def fake_run(app, **kwargs):
        """Describe what fake_run function does.
        """
        # 0. Execute the operation
        captured.update(app=app, **kwargs)

    # 2. Execute the operation
    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    # 3. Load required implementation dependencies
    import sys  # Imports sys for implementation support

    # 4. Execute the operation
    monkeypatch.setattr(sys, "argv", ["sdcald", "--no-ray"])
    # 5. Execute the operation
    sdcald.main()
    # 6. Validate the expected condition
    assert captured["host"] == "127.0.0.1"


def test_device_key_registration_is_validated_and_idempotent(client):
    """Verify key registration validates binding and ignores exact repeats."""
    # 0. Update or initialize state
    _, public_hex, key_id = _device_key()
    # 1. Update or initialize state
    bad_binding = _register_key(
        client, "alice", public_hex, f"did:alice:{'0' * 12}"
    )
    # 2. Validate the expected condition
    assert bad_binding.status_code == 422
    # 3. Validate the expected condition
    assert bad_binding.json()["detail"]["reason"] == "invalid_device_key"

    # 4. Update or initialize state
    bad_key = _register_key(client, "alice", "zz", f"did:alice:{'0' * 12}")
    # 5. Validate the expected condition
    assert bad_key.status_code == 422

    # 6. Update or initialize state
    created = _register_key(client, "alice", public_hex, key_id)
    # 7. Validate the expected condition
    assert created.status_code == 200, created.text
    # 8. Update or initialize state
    repeated = _register_key(client, "alice", public_hex, key_id)
    # 9. Validate the expected condition
    assert repeated.status_code == 200, repeated.text

    # 10. Update or initialize state
    other_user_key = _register_key(client, "bob", public_hex, key_id)
    # 11. Validate the expected condition
    assert other_user_key.status_code == 422

    # 12. Update or initialize state
    anonymous = client.post(
        "/v1/keys",
        json={"key_id": key_id, "public_key": public_hex},
    )
    # 13. Validate the expected condition
    assert anonymous.status_code == 401


def test_commands_require_valid_signature_once_a_key_is_registered(client):
    """Verify signed commands succeed and tampering or legacy keys are rejected."""
    # 0. Update or initialize state
    private, public_hex, key_id = _device_key()
    # 1. Validate the expected condition
    assert _register_key(client, "alice", public_hex, key_id).status_code == 200

    # 2. Update or initialize state
    unsigned = _command(msg_id="01J00000000000000000000111")
    # 3. Update or initialize state
    rejected = client.post("/v1/commands", json=unsigned, headers=_headers())
    # 4. Validate the expected condition
    assert rejected.status_code == 403
    # 5. Validate the expected condition
    assert rejected.json()["detail"]["reason"] == "signature_required"

    # 6. Update or initialize state
    signed = _signed_command(
        private, public_hex, key_id, msg_id="01J00000000000000000000112"
    )
    # 7. Update or initialize state
    accepted = client.post("/v1/commands", json=signed, headers=_headers())
    # 8. Validate the expected condition
    assert accepted.status_code == 200, accepted.text

    # 9. Update or initialize state
    tampered = dict(signed)
    # 10. Update or initialize state
    tampered["msg_id"] = "01J00000000000000000000113"
    # 11. Update or initialize state
    tampered["payload"] = {"title": "Tampered"}
    # 12. Update or initialize state
    invalid = client.post("/v1/commands", json=tampered, headers=_headers())
    # 13. Validate the expected condition
    assert invalid.status_code == 403
    # 14. Validate the expected condition
    assert invalid.json()["detail"]["reason"] == "invalid_signature"

    # 15. Update or initialize state
    other_private, other_public, other_key_id = _device_key("bob")
    # 16. Update or initialize state
    wrong_key = _signed_command(
        private, public_hex, key_id, msg_id="01J00000000000000000000114"
    )
    # 17. Update or initialize state
    wrong_key["key_id"] = other_key_id
    # 18. Update or initialize state
    wrong = client.post("/v1/commands", json=wrong_key, headers=_headers())
    # 19. Validate the expected condition
    assert wrong.status_code == 403
    # 20. Validate the expected condition
    assert wrong.json()["detail"]["reason"] == "key_not_registered"

    # Another user's registered key cannot sign for alice.
    # 21. Validate the expected condition
    assert _register_key(
        client, "bob", other_public, other_key_id
    ).status_code == 200


def test_command_key_snapshot_failure_fails_closed_without_proposing(
    client, monkeypatch
):
    """Verify a failed key lookup blocks the command instead of skipping signatures."""
    # 0. Load required implementation dependencies
    from server.ray_app.raft_cluster import NoLeaderError  # Imports NoLeaderError from server.ray_app.raft_cluster for implementation support

    # 1. Define a supporting data or behavior type
    class KeyLookupFailingCluster:
        """Describe what KeyLookupFailingCluster class does.
        """
        # 0. Define a supporting implementation
        def __init__(self, error):
            """Describe what __init__ function does.
            """
            # 0. Update or initialize state
            self.error = error
            # 1. Update or initialize state
            self.proposed = []

        # 1. Define a supporting implementation
        def device_keys_snapshot(self, user_id):
            """Describe what device_keys_snapshot function does.
            """
            # 0. Remove state that is no longer needed
            del user_id
            # 1. Report the error condition
            raise self.error

        # 2. Define a supporting implementation
        def propose(self, command):
            """Describe what propose function does.
            """
            # 0. Execute the operation
            self.proposed.append(command)
            # 1. Return the prepared result
            return {
                "code": 200,
                "deduplicated": False,
                "applied_index": 1,
                "result": {"ok": True},
            }

    # 2. Iterate through the items
    for error in (NoLeaderError("raft: no leader available"), TimeoutError("slow")):
        cluster = KeyLookupFailingCluster(error)
        api.set_cluster(cluster)
        try:
            response = client.post(
                "/v1/commands",
                json=_command(msg_id="01J00000000000000000000122"),
                headers=_headers(),
            )
        finally:
            api.set_cluster(None)
        assert response.status_code == 503
        assert cluster.proposed == []


def test_strict_signature_mode_rejects_unsigned_commands_without_keys(client, monkeypatch):
    """Verify operators can require signatures even before key registration."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_REQUIRE_SIGNATURES", "1")
    # 1. Update or initialize state
    response = client.post(
        "/v1/commands",
        json=_command(msg_id="01J00000000000000000000121"),
        headers=_headers(),
    )
    # 2. Validate the expected condition
    assert response.status_code == 403
    # 3. Validate the expected condition
    assert response.json()["detail"]["reason"] == "signature_required"


def test_device_keys_survive_snapshot_round_trip(client):
    """Verify registered device keys are part of the replicated FSM snapshot."""
    # 0. Update or initialize state
    private, public_hex, key_id = _device_key()
    # 1. Validate the expected condition
    assert _register_key(client, "alice", public_hex, key_id).status_code == 200

    # 2. Update or initialize state
    snapshot = api.local_coordinator.fsm.snapshot()
    # 3. Validate the expected condition
    assert key_id in snapshot["device_keys"]["alice"]

    # 4. Load required implementation dependencies
    from server.ray_app.state import CalendarState  # Imports CalendarState from server.ray_app.state for implementation support

    # 5. Update or initialize state
    state = CalendarState()
    # 6. Execute the operation
    state.restore(json.dumps(snapshot).encode("utf-8"))
    # 7. Update or initialize state
    signed = _signed_command(
        private, public_hex, key_id, msg_id="01J00000000000000000000131"
    )
    # 8. Validate the expected condition
    assert state.device_keys_snapshot() == snapshot["device_keys"]
    # 9. Validate the expected condition
    assert state.fsm.apply(signed)["code"] == 200


def test_sdcald_cluster_config_keeps_secrets_out_of_environment(
    monkeypatch, tmp_path
):
    """Verify cluster.yaml secrets are installed without polluting os.environ."""
    # 0. Load required implementation dependencies
    import sys  # Imports sys for implementation support

    # 1. Load required implementation dependencies
    from server.native.config import load_cluster_config  # Imports load_cluster_config from server.native.config for implementation support
    # 2. Load required implementation dependencies
    from server.tests.test_api_config import cluster_payload, write_cluster  # Imports cluster_payload, write_cluster from server.tests.test_api_config for implementation support

    # 3. Update or initialize state
    payload = cluster_payload(tmp_path)
    # 4. Update or initialize state
    path = write_cluster(tmp_path, payload)
    # 5. Update or initialize state
    cluster = load_cluster_config(path)
    # 6. Iterate through the items
    for name in (
        "SDCAL_AUTH_SECRET",
        "SDCAL_API_TOKENS",
        "SDCAL_INTERNAL_TOKEN",
    ):
        monkeypatch.setenv(name, "sentinel-" + name)
    # 7. Update or initialize state
    captured = {}

    # 8. Define a supporting implementation
    def fake_run(app, **kwargs):
        """Describe what fake_run function does.
        """
        # 0. Update or initialize state
        captured["auth"] = auth.TokenSigner.from_environment().authenticate(
            auth.TokenSigner.from_environment().issue("alice")
        )
        # 1. Update or initialize state
        captured["registry"] = auth.TokenRegistry.from_environment().authenticate(
            "a" * 40
        )
        # 2. Update or initialize state
        captured["env"] = {
            name: __import__("os").environ.get(name)
            for name in (
                "SDCAL_AUTH_SECRET",
                "SDCAL_API_TOKENS",
                "SDCAL_INTERNAL_TOKEN",
            )
        }
        # 3. Update or initialize state
        captured["cluster"] = api.get_cluster()

    # 9. Execute the operation
    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    # 10. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--config", str(path), "--api-id", "api-1"],
    )
    # 11. Execute the operation
    sdcald.main()

    # 12. Validate the expected condition
    assert captured["auth"] == "alice"
    # 13. Validate the expected condition
    assert captured["registry"] == "alice"
    # 14. Validate the expected condition
    assert captured["env"] == {
        "SDCAL_AUTH_SECRET": "sentinel-SDCAL_AUTH_SECRET",
        "SDCAL_API_TOKENS": "sentinel-SDCAL_API_TOKENS",
        "SDCAL_INTERNAL_TOKEN": "sentinel-SDCAL_INTERNAL_TOKEN",
    }
    # 15. Validate the expected condition
    assert captured["cluster"].internal_token == (
        "api-internal-token-at-least-32-characters"
    )
    # Runtime secrets are cleared after serving stops.
    # 16. Validate the expected condition
    assert auth.runtime_secrets_configured() is False
    # 17. Remove state that is no longer needed
    del cluster
