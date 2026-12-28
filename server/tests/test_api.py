"""Tests api behavior and its edge cases."""
import json
import threading
import time

from fastapi.testclient import TestClient
import pytest

from server.ray_app import api
from server.ray_app.api import app
from server.ray_app.coordinator import Coordinator
from server.ray_app.auth import TokenRegistry
from server.ray_app.ratelimit import SlidingWindowLimiter


def command(msg_id):
    """Build a calendar command with the required protocol fields."""
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": msg_id,
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000001",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Prueba"},
    }


def personal_command(msg_id, sender, uid, start, end):
    """Build a command for creating a personal calendar event."""
    body = command(msg_id)
    body["sender_id"] = sender
    body["uid"] = uid
    body["payload"] = {
        "kind": "personal",
        "title": "Cita",
        "start": start,
        "end": end,
    }
    return body


@pytest.fixture
def client(monkeypatch):
    """Create a test client for the calendar API."""
    monkeypatch.setenv("SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes")
    monkeypatch.setenv(
        "SDCAL_API_TOKENS",
        json.dumps({"alice": "a" * 40, "bob": "b" * 40}),
    )
    monkeypatch.setattr(api, "local_coordinator", Coordinator())
    api.set_cluster(None)
    return TestClient(app)


def headers(user="alice"):
    """Build authorization headers for an API request."""
    token = "a" * 40 if user == "alice" else "b" * 40
    return {"Authorization": f"Bearer {token}"}


def test_status_and_command(client):
    """Verify that status and command."""
    assert client.get("/health").status_code == 200
    assert client.get("/ready").status_code == 200
    response = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000002"),
        headers=headers(),
    )
    assert response.status_code == 200
    status = client.get("/v1/status", headers=headers()).json()
    assert status["middleware"] == "local"


def test_sync_rejects_limits_over_one_thousand(client):
    """Verify that sync rejects limits over one thousand."""
    response = client.get("/v1/sync?limit=1001", headers=headers())

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "invalid_sync_limit"


def test_incremental_sync_wait_wakes_after_a_committed_command(client):
    """Verify local incremental sync wakes as soon as state advances."""
    responses = []
    request_started = threading.Event()

    def wait_for_sync():
        request_started.set()
        responses.append(
            client.get(
                "/v1/sync?since=0&include_snapshot=false",
                headers=headers("bob"),
            )
        )

    thread = threading.Thread(target=wait_for_sync)
    thread.start()
    assert request_started.wait(timeout=1)
    time.sleep(0.05)

    command_response = client.post(
        "/v1/commands",
        json=personal_command(
            "01J00000000000000000000003",
            "alice",
            "alice:sync-wakeup",
            "2026-11-21T10:00:00Z",
            "2026-11-21T11:00:00Z",
        ),
        headers=headers("alice"),
    )
    thread.join(timeout=1.5)

    assert command_response.status_code == 200
    assert not thread.is_alive()
    assert responses[0].status_code == 200
    assert responses[0].json()["as_of"] > 0


def test_token_registry_reads_current_environment(monkeypatch):
    """Verify that token registry reads current environment."""
    first_token = "a" * 40
    second_token = "b" * 40
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"alice": first_token}))
    assert TokenRegistry.from_environment().authenticate(first_token) == "alice"

    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"bob": second_token}))
    assert TokenRegistry.from_environment().authenticate(second_token) == "bob"


def test_registration_login_and_calendar_data_use_the_authenticated_account(client):
    """Verify that registration login and calendar data use the authenticated account."""
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "New_User", "password": "secure password"},
    )
    assert registered.status_code == 201
    credentials = registered.json()
    assert credentials["user_id"] == "new_user"
    token_headers = {"Authorization": f"Bearer {credentials['access_token']}"}

    assert client.get("/v1/auth/me", headers=token_headers).json() == {
        "user_id": "new_user"
    }
    created = client.post(
        "/v1/commands",
        json=personal_command(
            "01J00000000000000000000021",
            "new_user",
            "new_user:01J00000000000000000000022",
            "2026-11-21T10:00:00Z",
            "2026-11-21T11:00:00Z",
        ),
        headers=token_headers,
    )
    assert created.status_code == 200
    assert client.get("/v1/kv/*", headers=token_headers).json().get("accounts") is None

    duplicate = client.post(
        "/v1/auth/register",
        json={"user_id": "NEW_USER", "password": "different password"},
    )
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["reason"] == "user_id_taken"

    assert client.post(
        "/v1/auth/login",
        json={"user_id": "new_user", "password": "wrong password"},
    ).status_code == 401
    signed_in = client.post(
        "/v1/auth/login",
        json={"user_id": "NEW_USER", "password": "secure password"},
    )
    assert signed_in.status_code == 200
    assert signed_in.json()["user_id"] == "new_user"


def test_validate_user_finds_registered_accounts(client):
    """Verify that validate user finds registered accounts."""
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "ana", "password": "secure password"},
    )
    assert registered.status_code == 201
    token_headers = {
        "Authorization": f"Bearer {registered.json()['access_token']}"
    }

    existing = client.post(
        "/v1/users/validate",
        json={"user_id": "ana"},
        headers=token_headers,
    )
    missing = client.post(
        "/v1/users/validate",
        json={"user_id": "not_registered"},
        headers=token_headers,
    )

    assert existing.status_code == 200
    assert existing.json() == {"exists": True}
    assert missing.status_code == 200
    assert missing.json() == {"exists": False}


def test_search_users_returns_registered_prefix_matches(client):
    """Verify that user search filters registered names by prefix."""
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "ana", "password": "secure password"},
    )
    token_headers = {
        "Authorization": f"Bearer {registered.json()['access_token']}"
    }
    for user_id in ("alex", "alicia", "patricia"):
        response = client.post(
            "/v1/auth/register",
            json={"user_id": user_id, "password": "secure password"},
        )
        assert response.status_code == 201

    matches_a = client.get("/v1/users/search?q=a", headers=token_headers)
    matches_ale = client.get("/v1/users/search?q=ale", headers=token_headers)

    assert matches_a.status_code == 200
    matches = matches_a.json()["users"]
    assert "alex" in matches
    assert "alicia" in matches
    assert "patricia" not in matches
    assert matches_ale.status_code == 200
    assert matches_ale.json()["users"] == ["alex"]


def test_calendar_share_rejects_unregistered_users(client):
    """Verify that calendar share rejects unregistered users."""
    body = command("01J00000000000000000000062")
    body["type"] = "SHARE_CALENDAR"
    body["payload"] = {
        "calendar": "health",
        "users": ["ana"],
        "permission": "freebusy",
    }

    response = client.post("/v1/commands", json=body, headers=headers())

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "share_user_not_registered"


def test_freebusy_shared_events_are_redacted_from_calendar_reads(client):
    event = personal_command(
        "01J00000000000000000000064",
        "alice",
        "alice:health-event",
        "2026-11-21T10:00:00Z",
        "2026-11-21T11:00:00Z",
    )
    event["payload"].update({
        "calendar_id": "health",
        "availability": "free",
        "visibility": "public",
        "title": "Cita privada",
        "description": "Detalle privado",
        "location": "Dirección privada",
        "participants": ["invitado"],
    })
    assert client.post("/v1/commands", json=event, headers=headers()).status_code == 200

    share = command("01J00000000000000000000063")
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:health"
    share["payload"] = {
        "calendar": "health",
        "users": ["bob"],
        "permission": "freebusy",
    }
    assert client.post("/v1/commands", json=share, headers=headers()).status_code == 200

    response = command("01J00000000000000000000065")
    response.update({
        "type": "RESPOND_CALENDAR_SHARE",
        "uid": "alice:calendar:health",
        "sender_id": "bob",
        "payload": {
            "owner": "alice",
            "calendar": "health",
            "response": "ACCEPTED",
        },
    })
    assert client.post("/v1/commands", json=response, headers=headers("bob")).status_code == 200

    sync_snapshot = client.get("/v1/sync", headers=headers("bob")).json()["snapshot"]
    sync_event = sync_snapshot["events"]["alice:health-event"]
    kv_event = client.get("/v1/kv/*", headers=headers("bob")).json()["events"][
        "alice:health-event"
    ]
    expected = {
        "uid": "alice:health-event",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "availability": "available",
        "owner": "alice",
        "kind": "personal",
        "calendar_id": "health",
        "masked": True,
        "permission": "freebusy",
    }
    assert sync_event == expected
    assert kv_event == expected
    assert "alice:health-event" not in sync_snapshot["attendance"]
    assert "alice:health-event" not in sync_snapshot["counters"]


def test_registration_validates_identifier_and_password(client):
    """Verify that registration validates identifier and password."""
    invalid_id = client.post(
        "/v1/auth/register",
        json={"user_id": "a!", "password": "secure password"},
    )
    assert invalid_id.status_code == 422
    assert invalid_id.json()["detail"]["reason"] == "invalid_user_id"

    weak_password = client.post(
        "/v1/auth/register",
        json={"user_id": "valid_user", "password": "short"},
    )
    assert weak_password.status_code == 422
    assert weak_password.json()["detail"]["reason"] == "weak_password"


def test_calendar_commands_cannot_submit_internal_account_operations(client):
    """Verify that calendar commands cannot submit internal account operations."""
    response = client.post(
        "/v1/commands",
        json={"internal_type": "REGISTER_ACCOUNT", "user_id": "another_user"},
        headers=headers(),
    )

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "unsupported_command"


def test_calendar_commands_cannot_submit_system_evaluation(client):
    """Verify that calendar commands cannot submit system evaluation."""
    body = command("01J00000000000000000000031")
    body["type"] = "EVALUATE"
    body["uid"] = "system:calendar"
    body["payload"] = {"now": "2030-01-01T00:00:00Z"}

    response = client.post("/v1/commands", json=body, headers=headers())

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "unsupported_command"


def test_lone_surrogate_command_is_rejected_instead_of_crashing_the_service(client):
    """Verify that lone surrogate command is rejected instead of crashing the service."""
    body = (
        '{"deployment_id":"dep1","group_id":"\\ud800",'
        '"msg_id":"01J00000000000000000000041","type":"REQUEST",'
        '"uid":"alice:01J00000000000000000000042","sender_id":"alice",'
        '"key_id":"key1","sequence":1,"seen_sequence":0,'
        '"client_sent_at":"2026-11-20T00:00:00Z","payload":{"title":"Prueba"}}'
    )

    response = client.post(
        "/v1/commands",
        content=body,
        headers={**headers(), "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    assert response.json()["detail"]["code"] == 422

    ok = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000043"),
        headers=headers(),
    )
    assert ok.status_code == 200


def test_login_rejects_lone_surrogate_password_without_crashing_the_service(client):
    """Verify invalid Unicode password attempts return 401, not 500."""
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "ana", "password": "secure password"},
    )
    assert registered.status_code == 201

    response = client.post(
        "/v1/auth/login",
        content='{"user_id":"ana","password":"\\ud800"}',
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 401
    assert response.json()["detail"]["reason"] == "invalid_credentials"


def test_reserved_system_identity_cannot_register(client):
    """Verify that reserved system identity cannot register."""
    response = client.post(
        "/v1/auth/register",
        json={"user_id": "System", "password": "secure password"},
    )

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "invalid_user_id"


def test_availability_hides_users_without_a_share(client):
    """Verify that availability hides users without a share."""
    event_uid = "bob:01J00000000000000000000061"
    body = command("01J00000000000000000000061")
    body["sender_id"] = "bob"
    body["uid"] = event_uid
    body["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    assert client.post("/v1/commands", json=body, headers=headers("bob")).status_code == 200

    window = "start=2026-11-21T10:00:00Z&end=2026-11-21T11:00:00Z"
    other = client.get(f"/v1/availability?users=bob&{window}", headers=headers())
    own = client.get(f"/v1/availability?users=bob&{window}", headers=headers("bob"))
    own_excluding_event = client.get(
        f"/v1/availability?users=bob&{window}&exclude_uid={event_uid}",
        headers=headers("bob"),
    )

    assert other.status_code == 200
    assert other.json()["users"] == {}
    assert own.json()["users"] == {"bob": "busy"}
    assert own_excluding_event.status_code == 200
    assert own_excluding_event.json()["users"] == {"bob": "available"}


def test_auth_endpoints_are_rate_limited_per_client(client, monkeypatch):
    """Verify that auth endpoints are rate limited per client."""
    monkeypatch.setattr(
        api, "auth_limiter", SlidingWindowLimiter(limit=2, window_seconds=60)
    )
    credentials = {"user_id": "alice", "password": "wrong-password"}

    assert client.post("/v1/auth/login", json=credentials).status_code == 401
    assert client.post("/v1/auth/login", json=credentials).status_code == 401
    response = client.post("/v1/auth/login", json=credentials)

    assert response.status_code == 429
    assert response.json()["detail"]["reason"] == "too_many_auth_attempts"
    assert response.headers["retry-after"] == "60"
    # Registration has its own bucket, so login throttling does not block it.
    assert client.post(
        "/v1/auth/register",
        json={"user_id": "bob", "password": "secure password"},
    ).status_code == 201


def test_local_availability_timeout_returns_503(client, monkeypatch):
    """Verify that local availability timeout returns 503."""
    def timeout(*args, **kwargs):
        """Simulate a coordinator query that exceeds its timeout."""
        raise TimeoutError("query timed out")

    monkeypatch.setattr(api.local_coordinator, "availability", timeout)

    response = client.get("/v1/availability", headers=headers())

    assert response.status_code == 503
    assert response.json()["detail"]["reason"] == "query_timeout"


def test_data_routes_require_a_bearer_token(client):
    """Verify that data routes require a bearer token."""
    response = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000003"),
    )

    assert response.status_code == 401


def test_invalid_bearer_token_is_401_when_only_the_signer_is_configured(
    client, monkeypatch
):
    """Verify that invalid bearer token is 401 when only the signer is configured."""
    monkeypatch.delenv("SDCAL_API_TOKENS")

    response = client.get(
        "/v1/status", headers={"Authorization": "Bearer not-a-token"}
    )

    assert response.status_code == 401
    assert response.json()["detail"]["reason"] == "invalid_bearer_token"


def test_signed_token_for_deleted_account_is_401(client):
    """A cryptographically valid token must not revive a deleted account."""
    from server.ray_app.auth import TokenSigner

    token = TokenSigner.from_environment().issue("deleted_user")
    response = client.get(
        "/v1/auth/me",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 401
    assert response.json()["detail"]["reason"] == "invalid_bearer_token"


def test_malformed_legacy_tokens_are_a_configuration_error(client, monkeypatch):
    """Verify that malformed legacy tokens are a configuration error."""
    monkeypatch.setenv("SDCAL_API_TOKENS", "{not json")

    response = client.get(
        "/v1/status", headers={"Authorization": f"Bearer {'a' * 40}"}
    )

    assert response.status_code == 503
    assert (
        response.json()["detail"]["reason"]
        == "authentication_configuration_invalid"
    )


def test_command_sender_must_match_authenticated_identity(client):
    """Verify that command sender must match authenticated identity."""
    body = command("01J00000000000000000000004")
    body["sender_id"] = "bob"

    response = client.post(
        "/v1/commands",
        json=body,
        headers=headers("alice"),
    )

    assert response.status_code == 403
    assert response.json()["detail"]["reason"] == "sender_identity_mismatch"


def test_overflowing_sequence_is_rejected_instead_of_crashing_the_service(client):
    """Verify that overflowing sequence is rejected instead of crashing the service."""
    body = (
        '{"deployment_id":"dep1","group_id":"team",'
        '"msg_id":"01J00000000000000000000005","type":"REQUEST",'
        '"uid":"alice:01J00000000000000000000006","sender_id":"alice",'
        '"key_id":"key1","sequence":1e999,"seen_sequence":0,'
        '"client_sent_at":"2026-11-20T00:00:00Z","payload":{"title":"Prueba"}}'
    )

    response = client.post(
        "/v1/commands",
        content=body,
        headers={**headers(), "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    assert response.json()["detail"]["code"] == 422

    # El servicio sigue admitiendo comandos válidos.
    ok = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000007"),
        headers=headers(),
    )
    assert ok.status_code == 200


def test_personal_event_of_another_user_is_not_reported_as_a_conflict(client):
    """Verify that personal event of another user is not reported as a conflict."""
    created = client.post(
        "/v1/commands",
        json=personal_command(
            "01J00000000000000000000011",
            "alice",
            "alice:01J00000000000000000000012",
            "2026-11-21T10:00:00Z",
            "2026-11-21T11:00:00Z",
        ),
        headers=headers("alice"),
    )
    assert created.status_code == 200

    conflicts = client.get(
        "/v1/conflicts?user=bob"
        "&start=2026-11-21T10:00:00Z&end=2026-11-21T11:00:00Z",
        headers=headers("bob"),
    )
    assert conflicts.status_code == 200
    assert conflicts.json()["conflicts"] == []

    # Bob puede crear su propio evento solapado.
    bob_event = client.post(
        "/v1/commands",
        json=personal_command(
            "01J00000000000000000000013",
            "bob",
            "bob:01J00000000000000000000014",
            "2026-11-21T10:30:00Z",
            "2026-11-21T11:30:00Z",
        ),
        headers=headers("bob"),
    )
    assert bob_event.status_code == 200
