"""Tests api behavior and its edge cases."""
import json  # Imports json for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support

from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support
import pytest  # Imports pytest for implementation support

from server.ray_app import api  # Imports api from server.ray_app for implementation support
from server.ray_app.api import app  # Imports app from server.ray_app.api for implementation support
from server.ray_app.coordinator import Coordinator  # Imports Coordinator from server.ray_app.coordinator for implementation support
from server.ray_app.auth import TokenRegistry  # Imports TokenRegistry from server.ray_app.auth for implementation support
from server.ray_app.ratelimit import SlidingWindowLimiter  # Imports SlidingWindowLimiter from server.ray_app.ratelimit for implementation support


def command(msg_id):
    """Build a calendar command with the required protocol fields."""
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    body = command(msg_id)
    # 1. Update or initialize state
    body["sender_id"] = sender
    # 2. Update or initialize state
    body["uid"] = uid
    # 3. Update or initialize state
    body["payload"] = {
        "kind": "personal",
        "title": "Cita",
        "start": start,
        "end": end,
    }
    # 4. Return the prepared result
    return body


@pytest.fixture
def client(monkeypatch):
    """Create a test client for the calendar API."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes")
    # 1. Execute the operation
    monkeypatch.setenv(
        "SDCAL_API_TOKENS",
        json.dumps({"alice": "a" * 40, "bob": "b" * 40}),
    )
    # 2. Execute the operation
    monkeypatch.setattr(api, "local_coordinator", Coordinator())
    # 3. Execute the operation
    api.set_cluster(None)
    # 4. Return the prepared result
    return TestClient(app)


def headers(user="alice"):
    """Build authorization headers for an API request."""
    # 0. Update or initialize state
    token = "a" * 40 if user == "alice" else "b" * 40
    # 1. Return the prepared result
    return {"Authorization": f"Bearer {token}"}


def test_status_and_command(client):
    """Verify that status and command."""
    # 0. Validate the expected condition
    assert client.get("/health").status_code == 200
    # 1. Validate the expected condition
    assert client.get("/ready").status_code == 200
    # 2. Update or initialize state
    response = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000002"),
        headers=headers(),
    )
    # 3. Validate the expected condition
    assert response.status_code == 200
    # 4. Update or initialize state
    status = client.get("/v1/status", headers=headers()).json()
    # 5. Validate the expected condition
    assert status["middleware"] == "local"


def test_sync_rejects_limits_over_one_thousand(client):
    """Verify that sync rejects limits over one thousand."""
    # 0. Update or initialize state
    response = client.get("/v1/sync?limit=1001", headers=headers())

    # 1. Validate the expected condition
    assert response.status_code == 422
    # 2. Validate the expected condition
    assert response.json()["detail"]["reason"] == "invalid_sync_limit"


def test_incremental_sync_wait_wakes_after_a_committed_command(client):
    """Verify local incremental sync wakes as soon as state advances."""
    # 0. Update or initialize state
    responses = []
    # 1. Update or initialize state
    request_started = threading.Event()

    # 2. Define a supporting implementation
    def wait_for_sync():
        """Describe what wait_for_sync function does.
        """
        # 0. Execute the operation
        request_started.set()
        # 1. Execute the operation
        responses.append(
            client.get(
                "/v1/sync?since=0&include_snapshot=false",
                headers=headers("bob"),
            )
        )

    # 3. Update or initialize state
    thread = threading.Thread(target=wait_for_sync)
    # 4. Execute the operation
    thread.start()
    # 5. Validate the expected condition
    assert request_started.wait(timeout=1)
    # 6. Execute the operation
    time.sleep(0.05)

    # 7. Update or initialize state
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
    # 8. Execute the operation
    thread.join(timeout=1.5)

    # 9. Validate the expected condition
    assert command_response.status_code == 200
    # 10. Validate the expected condition
    assert not thread.is_alive()
    # 11. Validate the expected condition
    assert responses[0].status_code == 200
    # 12. Validate the expected condition
    assert responses[0].json()["as_of"] > 0


def test_token_registry_reads_current_environment(monkeypatch):
    """Verify that token registry reads current environment."""
    # 0. Update or initialize state
    first_token = "a" * 40
    # 1. Update or initialize state
    second_token = "b" * 40
    # 2. Execute the operation
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"alice": first_token}))
    # 3. Validate the expected condition
    assert TokenRegistry.from_environment().authenticate(first_token) == "alice"

    # 4. Execute the operation
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"bob": second_token}))
    # 5. Validate the expected condition
    assert TokenRegistry.from_environment().authenticate(second_token) == "bob"


def test_registration_login_and_calendar_data_use_the_authenticated_account(client):
    """Verify that registration login and calendar data use the authenticated account."""
    # 0. Update or initialize state
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "New_User", "password": "secure password"},
    )
    # 1. Validate the expected condition
    assert registered.status_code == 201
    # 2. Update or initialize state
    credentials = registered.json()
    # 3. Validate the expected condition
    assert credentials["user_id"] == "new_user"
    # 4. Update or initialize state
    token_headers = {"Authorization": f"Bearer {credentials['access_token']}"}

    # 5. Validate the expected condition
    assert client.get("/v1/auth/me", headers=token_headers).json() == {
        "user_id": "new_user"
    }
    # 6. Update or initialize state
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
    # 7. Validate the expected condition
    assert created.status_code == 200
    # 8. Validate the expected condition
    assert client.get("/v1/kv/*", headers=token_headers).json().get("accounts") is None

    # 9. Update or initialize state
    duplicate = client.post(
        "/v1/auth/register",
        json={"user_id": "NEW_USER", "password": "different password"},
    )
    # 10. Validate the expected condition
    assert duplicate.status_code == 409
    # 11. Validate the expected condition
    assert duplicate.json()["detail"]["reason"] == "user_id_taken"

    # 12. Validate the expected condition
    assert client.post(
        "/v1/auth/login",
        json={"user_id": "new_user", "password": "wrong password"},
    ).status_code == 401
    # 13. Update or initialize state
    signed_in = client.post(
        "/v1/auth/login",
        json={"user_id": "NEW_USER", "password": "secure password"},
    )
    # 14. Validate the expected condition
    assert signed_in.status_code == 200
    # 15. Validate the expected condition
    assert signed_in.json()["user_id"] == "new_user"


def test_validate_user_finds_registered_accounts(client):
    """Verify that validate user finds registered accounts."""
    # 0. Update or initialize state
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "ana", "password": "secure password"},
    )
    # 1. Validate the expected condition
    assert registered.status_code == 201
    # 2. Update or initialize state
    token_headers = {
        "Authorization": f"Bearer {registered.json()['access_token']}"
    }

    # 3. Update or initialize state
    existing = client.post(
        "/v1/users/validate",
        json={"user_id": "ana"},
        headers=token_headers,
    )
    # 4. Update or initialize state
    missing = client.post(
        "/v1/users/validate",
        json={"user_id": "not_registered"},
        headers=token_headers,
    )

    # 5. Validate the expected condition
    assert existing.status_code == 200
    # 6. Validate the expected condition
    assert existing.json() == {"exists": True}
    # 7. Validate the expected condition
    assert missing.status_code == 200
    # 8. Validate the expected condition
    assert missing.json() == {"exists": False}


def test_search_users_returns_registered_prefix_matches(client):
    """Verify that user search filters registered names by prefix."""
    # 0. Update or initialize state
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "ana", "password": "secure password"},
    )
    # 1. Update or initialize state
    token_headers = {
        "Authorization": f"Bearer {registered.json()['access_token']}"
    }
    # 2. Iterate through the items
    for user_id in ("alex", "alicia", "patricia"):
        response = client.post(
            "/v1/auth/register",
            json={"user_id": user_id, "password": "secure password"},
        )
        assert response.status_code == 201

    # 3. Update or initialize state
    matches_a = client.get("/v1/users/search?q=a", headers=token_headers)
    # 4. Update or initialize state
    matches_ale = client.get("/v1/users/search?q=ale", headers=token_headers)

    # 5. Validate the expected condition
    assert matches_a.status_code == 200
    # 6. Update or initialize state
    matches = matches_a.json()["users"]
    # 7. Validate the expected condition
    assert "alex" in matches
    # 8. Validate the expected condition
    assert "alicia" in matches
    # 9. Validate the expected condition
    assert "patricia" not in matches
    # 10. Validate the expected condition
    assert matches_ale.status_code == 200
    # 11. Validate the expected condition
    assert matches_ale.json()["users"] == ["alex"]


def test_calendar_share_rejects_unregistered_users(client):
    """Verify that calendar share rejects unregistered users."""
    # 0. Update or initialize state
    body = command("01J00000000000000000000062")
    # 1. Update or initialize state
    body["type"] = "SHARE_CALENDAR"
    # 2. Update or initialize state
    body["payload"] = {
        "calendar": "health",
        "users": ["ana"],
        "permission": "freebusy",
    }

    # 3. Update or initialize state
    response = client.post("/v1/commands", json=body, headers=headers())

    # 4. Validate the expected condition
    assert response.status_code == 422
    # 5. Validate the expected condition
    assert response.json()["detail"]["reason"] == "share_user_not_registered"


def test_freebusy_shared_events_are_redacted_from_calendar_reads(client):
    """Describe what test_freebusy_shared_events_are_redacted_from_calendar_reads function does.
    """
    # 0. Update or initialize state
    event = personal_command(
        "01J00000000000000000000064",
        "alice",
        "alice:health-event",
        "2026-11-21T10:00:00Z",
        "2026-11-21T11:00:00Z",
    )
    # 1. Execute the operation
    event["payload"].update({
        "calendar_id": "health",
        "availability": "free",
        "visibility": "public",
        "title": "Cita privada",
        "description": "Detalle privado",
        "location": "Dirección privada",
        "participants": ["invitado"],
    })
    # 2. Validate the expected condition
    assert client.post("/v1/commands", json=event, headers=headers()).status_code == 200

    # 3. Update or initialize state
    share = command("01J00000000000000000000063")
    # 4. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 5. Update or initialize state
    share["uid"] = "alice:calendar:health"
    # 6. Update or initialize state
    share["payload"] = {
        "calendar": "health",
        "users": ["bob"],
        "permission": "freebusy",
    }
    # 7. Validate the expected condition
    assert client.post("/v1/commands", json=share, headers=headers()).status_code == 200

    # 8. Update or initialize state
    response = command("01J00000000000000000000065")
    # 9. Execute the operation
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
    # 10. Validate the expected condition
    assert client.post("/v1/commands", json=response, headers=headers("bob")).status_code == 200

    # 11. Update or initialize state
    sync_snapshot = client.get("/v1/sync", headers=headers("bob")).json()["snapshot"]
    # 12. Update or initialize state
    sync_event = sync_snapshot["events"]["alice:health-event"]
    # 13. Update or initialize state
    kv_event = client.get("/v1/kv/*", headers=headers("bob")).json()["events"][
        "alice:health-event"
    ]
    # 14. Update or initialize state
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
    # 15. Validate the expected condition
    assert sync_event == expected
    # 16. Validate the expected condition
    assert kv_event == expected
    # 17. Validate the expected condition
    assert "alice:health-event" not in sync_snapshot["attendance"]
    # 18. Validate the expected condition
    assert "alice:health-event" not in sync_snapshot["counters"]


def test_registration_validates_identifier_and_password(client):
    """Verify that registration validates identifier and password."""
    # 0. Update or initialize state
    invalid_id = client.post(
        "/v1/auth/register",
        json={"user_id": "a!", "password": "secure password"},
    )
    # 1. Validate the expected condition
    assert invalid_id.status_code == 422
    # 2. Validate the expected condition
    assert invalid_id.json()["detail"]["reason"] == "invalid_user_id"

    # 3. Update or initialize state
    weak_password = client.post(
        "/v1/auth/register",
        json={"user_id": "valid_user", "password": "short"},
    )
    # 4. Validate the expected condition
    assert weak_password.status_code == 422
    # 5. Validate the expected condition
    assert weak_password.json()["detail"]["reason"] == "weak_password"


def test_calendar_commands_cannot_submit_internal_account_operations(client):
    """Verify that calendar commands cannot submit internal account operations."""
    # 0. Update or initialize state
    response = client.post(
        "/v1/commands",
        json={"internal_type": "REGISTER_ACCOUNT", "user_id": "another_user"},
        headers=headers(),
    )

    # 1. Validate the expected condition
    assert response.status_code == 422
    # 2. Validate the expected condition
    assert response.json()["detail"]["reason"] == "unsupported_command"


def test_calendar_commands_cannot_submit_system_evaluation(client):
    """Verify that calendar commands cannot submit system evaluation."""
    # 0. Update or initialize state
    body = command("01J00000000000000000000031")
    # 1. Update or initialize state
    body["type"] = "EVALUATE"
    # 2. Update or initialize state
    body["uid"] = "system:calendar"
    # 3. Update or initialize state
    body["payload"] = {"now": "2030-01-01T00:00:00Z"}

    # 4. Update or initialize state
    response = client.post("/v1/commands", json=body, headers=headers())

    # 5. Validate the expected condition
    assert response.status_code == 422
    # 6. Validate the expected condition
    assert response.json()["detail"]["reason"] == "unsupported_command"


def test_lone_surrogate_command_is_rejected_instead_of_crashing_the_service(client):
    """Verify that lone surrogate command is rejected instead of crashing the service."""
    # 0. Update or initialize state
    body = (
        '{"deployment_id":"dep1","group_id":"\\ud800",'
        '"msg_id":"01J00000000000000000000041","type":"REQUEST",'
        '"uid":"alice:01J00000000000000000000042","sender_id":"alice",'
        '"key_id":"key1","sequence":1,"seen_sequence":0,'
        '"client_sent_at":"2026-11-20T00:00:00Z","payload":{"title":"Prueba"}}'
    )

    # 1. Update or initialize state
    response = client.post(
        "/v1/commands",
        content=body,
        headers={**headers(), "Content-Type": "application/json"},
    )

    # 2. Validate the expected condition
    assert response.status_code == 422
    # 3. Validate the expected condition
    assert response.json()["detail"]["code"] == 422

    # 4. Update or initialize state
    ok = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000043"),
        headers=headers(),
    )
    # 5. Validate the expected condition
    assert ok.status_code == 200


def test_login_rejects_lone_surrogate_password_without_crashing_the_service(client):
    """Verify invalid Unicode password attempts return 401, not 500."""
    # 0. Update or initialize state
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "ana", "password": "secure password"},
    )
    # 1. Validate the expected condition
    assert registered.status_code == 201

    # 2. Update or initialize state
    response = client.post(
        "/v1/auth/login",
        content='{"user_id":"ana","password":"\\ud800"}',
        headers={"Content-Type": "application/json"},
    )

    # 3. Validate the expected condition
    assert response.status_code == 401
    # 4. Validate the expected condition
    assert response.json()["detail"]["reason"] == "invalid_credentials"


def test_reserved_system_identity_cannot_register(client):
    """Verify that reserved system identity cannot register."""
    # 0. Update or initialize state
    response = client.post(
        "/v1/auth/register",
        json={"user_id": "System", "password": "secure password"},
    )

    # 1. Validate the expected condition
    assert response.status_code == 422
    # 2. Validate the expected condition
    assert response.json()["detail"]["reason"] == "invalid_user_id"


def test_availability_hides_users_without_a_share(client):
    """Verify that availability hides users without a share."""
    # 0. Update or initialize state
    event_uid = "bob:01J00000000000000000000061"
    # 1. Update or initialize state
    body = command("01J00000000000000000000061")
    # 2. Update or initialize state
    body["sender_id"] = "bob"
    # 3. Update or initialize state
    body["uid"] = event_uid
    # 4. Update or initialize state
    body["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    # 5. Validate the expected condition
    assert client.post("/v1/commands", json=body, headers=headers("bob")).status_code == 200

    # 6. Update or initialize state
    window = "start=2026-11-21T10:00:00Z&end=2026-11-21T11:00:00Z"
    # 7. Update or initialize state
    other = client.get(f"/v1/availability?users=bob&{window}", headers=headers())
    # 8. Update or initialize state
    own = client.get(f"/v1/availability?users=bob&{window}", headers=headers("bob"))
    # 9. Update or initialize state
    own_excluding_event = client.get(
        f"/v1/availability?users=bob&{window}&exclude_uid={event_uid}",
        headers=headers("bob"),
    )

    # 10. Validate the expected condition
    assert other.status_code == 200
    # 11. Validate the expected condition
    assert other.json()["users"] == {}
    # 12. Validate the expected condition
    assert own.json()["users"] == {"bob": "busy"}
    # 13. Validate the expected condition
    assert own_excluding_event.status_code == 200
    # 14. Validate the expected condition
    assert own_excluding_event.json()["users"] == {"bob": "available"}


def test_auth_endpoints_are_rate_limited_per_client(client, monkeypatch):
    """Verify that auth endpoints are rate limited per client."""
    # 0. Execute the operation
    monkeypatch.setattr(
        api, "auth_limiter", SlidingWindowLimiter(limit=2, window_seconds=60)
    )
    # 1. Update or initialize state
    credentials = {"user_id": "alice", "password": "wrong-password"}

    # 2. Validate the expected condition
    assert client.post("/v1/auth/login", json=credentials).status_code == 401
    # 3. Validate the expected condition
    assert client.post("/v1/auth/login", json=credentials).status_code == 401
    # 4. Update or initialize state
    response = client.post("/v1/auth/login", json=credentials)

    # 5. Validate the expected condition
    assert response.status_code == 429
    # 6. Validate the expected condition
    assert response.json()["detail"]["reason"] == "too_many_auth_attempts"
    # 7. Validate the expected condition
    assert response.headers["retry-after"] == "60"
    # Registration has its own bucket, so login throttling does not block it.
    # 8. Validate the expected condition
    assert client.post(
        "/v1/auth/register",
        json={"user_id": "bob", "password": "secure password"},
    ).status_code == 201


def test_local_availability_timeout_returns_503(client, monkeypatch):
    """Verify that local availability timeout returns 503."""
    # 0. Define a supporting implementation
    def timeout(*args, **kwargs):
        """Simulate a coordinator query that exceeds its timeout."""
        # 0. Report the error condition
        raise TimeoutError("query timed out")

    # 1. Execute the operation
    monkeypatch.setattr(api.local_coordinator, "availability", timeout)

    # 2. Update or initialize state
    response = client.get("/v1/availability", headers=headers())

    # 3. Validate the expected condition
    assert response.status_code == 503
    # 4. Validate the expected condition
    assert response.json()["detail"]["reason"] == "query_timeout"


def test_data_routes_require_a_bearer_token(client):
    """Verify that data routes require a bearer token."""
    # 0. Update or initialize state
    response = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000003"),
    )

    # 1. Validate the expected condition
    assert response.status_code == 401


def test_invalid_bearer_token_is_401_when_only_the_signer_is_configured(
    client, monkeypatch
):
    """Verify that invalid bearer token is 401 when only the signer is configured."""
    # 0. Execute the operation
    monkeypatch.delenv("SDCAL_API_TOKENS")

    # 1. Update or initialize state
    response = client.get(
        "/v1/status", headers={"Authorization": "Bearer not-a-token"}
    )

    # 2. Validate the expected condition
    assert response.status_code == 401
    # 3. Validate the expected condition
    assert response.json()["detail"]["reason"] == "invalid_bearer_token"


def test_signed_token_for_deleted_account_is_401(client):
    """A cryptographically valid token must not revive a deleted account."""
    # 0. Load required implementation dependencies
    from server.ray_app.auth import TokenSigner  # Imports TokenSigner from server.ray_app.auth for implementation support

    # 1. Update or initialize state
    token = TokenSigner.from_environment().issue("deleted_user")
    # 2. Update or initialize state
    response = client.get(
        "/v1/auth/me",
        headers={"Authorization": f"Bearer {token}"},
    )

    # 3. Validate the expected condition
    assert response.status_code == 401
    # 4. Validate the expected condition
    assert response.json()["detail"]["reason"] == "invalid_bearer_token"


def test_malformed_legacy_tokens_are_a_configuration_error(client, monkeypatch):
    """Verify that malformed legacy tokens are a configuration error."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_API_TOKENS", "{not json")

    # 1. Update or initialize state
    response = client.get(
        "/v1/status", headers={"Authorization": f"Bearer {'a' * 40}"}
    )

    # 2. Validate the expected condition
    assert response.status_code == 503
    # 3. Validate the expected condition
    assert (
        response.json()["detail"]["reason"]
        == "authentication_configuration_invalid"
    )


def test_command_sender_must_match_authenticated_identity(client):
    """Verify that command sender must match authenticated identity."""
    # 0. Update or initialize state
    body = command("01J00000000000000000000004")
    # 1. Update or initialize state
    body["sender_id"] = "bob"

    # 2. Update or initialize state
    response = client.post(
        "/v1/commands",
        json=body,
        headers=headers("alice"),
    )

    # 3. Validate the expected condition
    assert response.status_code == 403
    # 4. Validate the expected condition
    assert response.json()["detail"]["reason"] == "sender_identity_mismatch"


def test_overflowing_sequence_is_rejected_instead_of_crashing_the_service(client):
    """Verify that overflowing sequence is rejected instead of crashing the service."""
    # 0. Update or initialize state
    body = (
        '{"deployment_id":"dep1","group_id":"team",'
        '"msg_id":"01J00000000000000000000005","type":"REQUEST",'
        '"uid":"alice:01J00000000000000000000006","sender_id":"alice",'
        '"key_id":"key1","sequence":1e999,"seen_sequence":0,'
        '"client_sent_at":"2026-11-20T00:00:00Z","payload":{"title":"Prueba"}}'
    )

    # 1. Update or initialize state
    response = client.post(
        "/v1/commands",
        content=body,
        headers={**headers(), "Content-Type": "application/json"},
    )

    # 2. Validate the expected condition
    assert response.status_code == 422
    # 3. Validate the expected condition
    assert response.json()["detail"]["code"] == 422

    # El servicio sigue admitiendo comandos válidos.
    # 4. Update or initialize state
    ok = client.post(
        "/v1/commands",
        json=command("01J00000000000000000000007"),
        headers=headers(),
    )
    # 5. Validate the expected condition
    assert ok.status_code == 200


def test_personal_event_of_another_user_is_not_reported_as_a_conflict(client):
    """Verify that personal event of another user is not reported as a conflict."""
    # 0. Update or initialize state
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
    # 1. Validate the expected condition
    assert created.status_code == 200

    # 2. Update or initialize state
    conflicts = client.get(
        "/v1/conflicts?user=bob"
        "&start=2026-11-21T10:00:00Z&end=2026-11-21T11:00:00Z",
        headers=headers("bob"),
    )
    # 3. Validate the expected condition
    assert conflicts.status_code == 200
    # 4. Validate the expected condition
    assert conflicts.json()["conflicts"] == []

    # Bob puede crear su propio evento solapado.
    # 5. Update or initialize state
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
    # 6. Validate the expected condition
    assert bob_event.status_code == 200
