"""Tests for the security hardening workstream."""

import json
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi.testclient import TestClient

from pkg.protocol.envelope import Envelope
from server.cmd import sdcald
from server.ray_app import api
from server.ray_app import auth
from server.ray_app.coordinator import Coordinator
from server.ray_app.ratelimit import SlidingWindowLimiter


def _headers(user="alice"):
    """Build authorization headers for a configured API user."""
    token = "a" * 40 if user == "alice" else "b" * 40
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def client(monkeypatch):
    """Create an API test client backed by a clean local coordinator."""
    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes"
    )
    monkeypatch.setenv(
        "SDCAL_API_TOKENS",
        json.dumps({"alice": "a" * 40, "bob": "b" * 40}),
    )
    monkeypatch.delenv("SDCAL_REQUIRE_SIGNATURES", raising=False)
    monkeypatch.setattr(api, "local_coordinator", Coordinator())
    api.set_cluster(None)
    return TestClient(api.app)


def _command(msg_id="01J00000000000000000000101", **overrides):
    """Build a valid calendar command envelope dictionary."""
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
    body.update(overrides)
    return body


def _device_key(user="alice"):
    """Create a fresh Ed25519 key and its UI-compatible key id."""
    private = Ed25519PrivateKey.generate()
    public_raw = private.public_key().public_bytes(
        serialization.Encoding.Raw,
        serialization.PublicFormat.Raw,
    )
    public_hex = public_raw.hex()
    key_id = f"did:{user}:{public_hex[:12]}"
    return private, public_hex, key_id


def _signed_command(private, public_hex, key_id, **overrides):
    """Build and sign one command envelope for the supplied device key."""
    body = _command(**overrides)
    body["key_id"] = key_id
    envelope = Envelope.from_dict(body)
    envelope.sign(private)
    return envelope.to_dict()


def _register_key(client, user, public_hex, key_id):
    """Register one device public key through the API."""
    return client.post(
        "/v1/keys",
        json={"key_id": key_id, "public_key": public_hex},
        headers=_headers(user),
    )


def test_rate_limiter_evicts_oldest_bucket_without_resetting_active_limits(
    monkeypatch,
):
    """Verify the limiter stays memory-bounded without failing open globally."""
    from server.ray_app import ratelimit

    monkeypatch.setattr(ratelimit, "MAX_TRACKED_KEYS", 2)
    limiter = SlidingWindowLimiter(limit=1, window_seconds=3600)

    assert limiter.allow("first") is True
    assert limiter.allow("second") is True
    assert limiter.allow("third") is True
    # "second" is still active; evicting the oldest bucket must not clear it.
    assert limiter.allow("second") is False
    assert len(limiter._hits) <= 2


def test_api_sets_security_headers_and_disables_interactive_docs(client):
    """Verify baseline response headers and that docs are not exposed."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.headers["cache-control"] == "no-store"
    assert client.get("/docs").status_code == 404
    assert client.get("/openapi.json").status_code == 404


def test_api_rejects_oversized_request_bodies(client):
    """Verify requests above the body limit fail before touching the API."""
    oversized = {
        "user_id": "alice",
        "password": "x" * (api.MAX_REQUEST_BYTES + 1024),
    }
    response = client.post("/v1/auth/login", json=oversized)
    assert response.status_code == 413
    assert response.json()["detail"]["reason"] == "request_too_large"


def test_password_hashing_uses_scrypt_and_verifies_legacy_pbkdf2():
    """Verify new hashes use scrypt while legacy PBKDF2 records still verify."""
    record = auth.hash_password("correct horse battery")
    assert record["password_kdf"] == "scrypt"
    assert auth.verify_password("correct horse battery", record) is True
    assert auth.verify_password("wrong password", record) is False

    legacy = {
        "password_salt": "01" * 16,
        "password_hash": auth.hashlib.pbkdf2_hmac(
            "sha256", b"legacy password", bytes.fromhex("01" * 16),
            auth.PASSWORD_ITERATIONS,
        ).hex(),
    }
    assert auth.verify_password("legacy password", legacy) is True
    assert auth.verify_password("other password", legacy) is False


def test_plain_http_fails_closed_outside_loopback(monkeypatch, capsys):
    """Verify the public API refuses plain HTTP on non-loopback addresses."""
    monkeypatch.delenv("SDCAL_ALLOW_INSECURE_HTTP", raising=False)
    monkeypatch.setattr(
        sdcald.uvicorn,
        "run",
        lambda *args, **kwargs: pytest.fail("uvicorn must not start"),
    )
    import sys

    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--no-ray", "--host", "0.0.0.0"],
    )
    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()
    assert excinfo.value.code == 2
    assert "loopback" in capsys.readouterr().err


def test_plain_http_non_loopback_allowed_with_explicit_opt_in(monkeypatch):
    """Verify an explicit opt-in still permits local Docker style serving."""
    monkeypatch.setenv("SDCAL_ALLOW_INSECURE_HTTP", "1")
    captured = {}

    def fake_run(app, **kwargs):
        captured.update(app=app, **kwargs)

    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    import sys

    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--no-ray", "--host", "0.0.0.0", "--port", "8099"],
    )
    sdcald.main()
    assert captured["host"] == "0.0.0.0"


def test_sdcald_defaults_to_loopback(monkeypatch):
    """Verify the default API bind address is loopback."""
    captured = {}

    def fake_run(app, **kwargs):
        captured.update(app=app, **kwargs)

    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    import sys

    monkeypatch.setattr(sys, "argv", ["sdcald", "--no-ray"])
    sdcald.main()
    assert captured["host"] == "127.0.0.1"


def test_device_key_registration_is_validated_and_idempotent(client):
    """Verify key registration validates binding and ignores exact repeats."""
    _, public_hex, key_id = _device_key()
    bad_binding = _register_key(
        client, "alice", public_hex, f"did:alice:{'0' * 12}"
    )
    assert bad_binding.status_code == 422
    assert bad_binding.json()["detail"]["reason"] == "invalid_device_key"

    bad_key = _register_key(client, "alice", "zz", f"did:alice:{'0' * 12}")
    assert bad_key.status_code == 422

    created = _register_key(client, "alice", public_hex, key_id)
    assert created.status_code == 200, created.text
    repeated = _register_key(client, "alice", public_hex, key_id)
    assert repeated.status_code == 200, repeated.text

    other_user_key = _register_key(client, "bob", public_hex, key_id)
    assert other_user_key.status_code == 422

    anonymous = client.post(
        "/v1/keys",
        json={"key_id": key_id, "public_key": public_hex},
    )
    assert anonymous.status_code == 401


def test_commands_require_valid_signature_once_a_key_is_registered(client):
    """Verify signed commands succeed and tampering or legacy keys are rejected."""
    private, public_hex, key_id = _device_key()
    assert _register_key(client, "alice", public_hex, key_id).status_code == 200

    unsigned = _command(msg_id="01J00000000000000000000111")
    rejected = client.post("/v1/commands", json=unsigned, headers=_headers())
    assert rejected.status_code == 403
    assert rejected.json()["detail"]["reason"] == "signature_required"

    signed = _signed_command(
        private, public_hex, key_id, msg_id="01J00000000000000000000112"
    )
    accepted = client.post("/v1/commands", json=signed, headers=_headers())
    assert accepted.status_code == 200, accepted.text

    tampered = dict(signed)
    tampered["msg_id"] = "01J00000000000000000000113"
    tampered["payload"] = {"title": "Tampered"}
    invalid = client.post("/v1/commands", json=tampered, headers=_headers())
    assert invalid.status_code == 403
    assert invalid.json()["detail"]["reason"] == "invalid_signature"

    other_private, other_public, other_key_id = _device_key("bob")
    wrong_key = _signed_command(
        private, public_hex, key_id, msg_id="01J00000000000000000000114"
    )
    wrong_key["key_id"] = other_key_id
    wrong = client.post("/v1/commands", json=wrong_key, headers=_headers())
    assert wrong.status_code == 403
    assert wrong.json()["detail"]["reason"] == "key_not_registered"

    # Another user's registered key cannot sign for alice.
    assert _register_key(
        client, "bob", other_public, other_key_id
    ).status_code == 200


def test_command_key_snapshot_failure_fails_closed_without_proposing(
    client, monkeypatch
):
    """Verify a failed key lookup blocks the command instead of skipping signatures."""
    from server.ray_app.raft_cluster import NoLeaderError

    class KeyLookupFailingCluster:
        def __init__(self, error):
            self.error = error
            self.proposed = []

        def device_keys_snapshot(self, user_id):
            del user_id
            raise self.error

        def propose(self, command):
            self.proposed.append(command)
            return {
                "code": 200,
                "deduplicated": False,
                "applied_index": 1,
                "result": {"ok": True},
            }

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
    monkeypatch.setenv("SDCAL_REQUIRE_SIGNATURES", "1")
    response = client.post(
        "/v1/commands",
        json=_command(msg_id="01J00000000000000000000121"),
        headers=_headers(),
    )
    assert response.status_code == 403
    assert response.json()["detail"]["reason"] == "signature_required"


def test_device_keys_survive_snapshot_round_trip(client):
    """Verify registered device keys are part of the replicated FSM snapshot."""
    private, public_hex, key_id = _device_key()
    assert _register_key(client, "alice", public_hex, key_id).status_code == 200

    snapshot = api.local_coordinator.fsm.snapshot()
    assert key_id in snapshot["device_keys"]["alice"]

    from server.ray_app.state import CalendarState

    state = CalendarState()
    state.restore(json.dumps(snapshot).encode("utf-8"))
    signed = _signed_command(
        private, public_hex, key_id, msg_id="01J00000000000000000000131"
    )
    assert state.device_keys_snapshot() == snapshot["device_keys"]
    assert state.fsm.apply(signed)["code"] == 200


def test_sdcald_cluster_config_keeps_secrets_out_of_environment(
    monkeypatch, tmp_path
):
    """Verify cluster.yaml secrets are installed without polluting os.environ."""
    import sys

    from server.native.config import load_cluster_config
    from server.tests.test_api_config import cluster_payload, write_cluster

    payload = cluster_payload(tmp_path)
    path = write_cluster(tmp_path, payload)
    cluster = load_cluster_config(path)
    for name in (
        "SDCAL_AUTH_SECRET",
        "SDCAL_API_TOKENS",
        "SDCAL_INTERNAL_TOKEN",
    ):
        monkeypatch.setenv(name, "sentinel-" + name)
    captured = {}

    def fake_run(app, **kwargs):
        captured["auth"] = auth.TokenSigner.from_environment().authenticate(
            auth.TokenSigner.from_environment().issue("alice")
        )
        captured["registry"] = auth.TokenRegistry.from_environment().authenticate(
            "a" * 40
        )
        captured["env"] = {
            name: __import__("os").environ.get(name)
            for name in (
                "SDCAL_AUTH_SECRET",
                "SDCAL_API_TOKENS",
                "SDCAL_INTERNAL_TOKEN",
            )
        }
        captured["cluster"] = api.get_cluster()

    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--config", str(path), "--api-id", "api-1"],
    )
    sdcald.main()

    assert captured["auth"] == "alice"
    assert captured["registry"] == "alice"
    assert captured["env"] == {
        "SDCAL_AUTH_SECRET": "sentinel-SDCAL_AUTH_SECRET",
        "SDCAL_API_TOKENS": "sentinel-SDCAL_API_TOKENS",
        "SDCAL_INTERNAL_TOKEN": "sentinel-SDCAL_INTERNAL_TOKEN",
    }
    assert captured["cluster"].internal_token == (
        "api-internal-token-at-least-32-characters"
    )
    # Runtime secrets are cleared after serving stops.
    assert auth.runtime_secrets_configured() is False
    del cluster
