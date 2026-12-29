"""Tests api raft behavior and its edge cases."""
import json  # Imports json for implementation support

import pytest  # Imports pytest for implementation support
from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

from server.ray_app import api  # Imports api from server.ray_app for implementation support
from server.ray_app.raft_cluster import NoLeaderError  # Imports NoLeaderError from server.ray_app.raft_cluster for implementation support


class FakeCluster:
    """Stand-in for a cluster facade used by the API tests."""

    # 0. Define a supporting implementation
    def __init__(self, result=None, error=None):
        """Initialize the instance and its required state."""
        # 0. Update or initialize state
        self.result = result
        # 1. Update or initialize state
        self.error = error
        # 2. Update or initialize state
        self.proposed = []
        # 3. Update or initialize state
        self.accounts = {}

    # 1. Define a supporting implementation
    def propose(self, command):
        """Propose a command to the Raft leader for replication and commit."""
        # 0. Execute the operation
        self.proposed.append(command)
        # 1. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 2. Apply conditional handling
        if command.get("internal_type") == "REGISTER_ACCOUNT":
            self.accounts[command["user_id"]] = {
                "password_salt": command["password_salt"],
                "password_hash": command["password_hash"],
                **(
                    {"password_kdf": command["password_kdf"]}
                    if "password_kdf" in command
                    else {}
                ),
            }
            return {
                "code": 200,
                "applied_index": 1,
                "result": {"user_id": command["user_id"]},
            }
        # 3. Return the prepared result
        return self.result

    # 2. Define a supporting implementation
    def accounts_snapshot(self):
        """Return the registered account credential records."""
        # 0. Return the prepared result
        return self.accounts

    # 3. Define a supporting implementation
    def status(self):
        """Return the current service or replica status."""
        # 0. Return the prepared result
        return {
            "service": "sd-calendario",
            "middleware": "native",
            "leader_id": "n0",
            "replicas": {"n0": {"role": "leader", "term": 3}},
            "alive_replicas": 1,
            "quorum_size": 1,
            "quorum_available": True,
        }

    # 4. Define a supporting implementation
    def snapshot(self):
        """Serialize the current state for durable snapshot storage."""
        # 0. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 1. Return the prepared result
        return {
            "events": {
                "alice:01J00000000000000000000001": {
                    "uid": "alice:01J00000000000000000000001",
                    "state": "CONFIRMED",
                    "kind": "personal",
                    "organizer": "alice",
                    "participants": [],
                    "visibility": "private",
                    "payload": {"title": "Privado"},
                },
                "bob:01J00000000000000000000002": {
                    "uid": "bob:01J00000000000000000000002",
                    "state": "CONFIRMED",
                    "kind": "personal",
                    "organizer": "bob",
                    "participants": [],
                    "visibility": "public",
                    "payload": {
                        "title": "Público",
                        "calendar_id": "personal",
                        "description": "Detalles públicos",
                        "visibility": "public",
                        "privacy": "public",
                        "availability": "free",
                        "hide_from_freebusy": True,
                    },
                },
            },
            "calendar_shares": {
                "bob": {
                    "personal": {
                        "users": ["alice"],
                        "permission": "details",
                    }
                }
            },
            "applied_index": 1,
        }

    # 5. Define a supporting implementation
    def availability(self, users=None, start=None, end=None, viewer=None):
        """Return the requested users? busy windows for the time range."""
        # 0. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 1. Update or initialize state
        selected = users or ["alice"]
        # 2. Return the prepared result
        return {
            "users": {
                user: "busy" if user == "alice" else "available"
                for user in selected
            },
            "as_of": 1,
        }

    # 6. Define a supporting implementation
    def conflicts(self, user, start, end, exclude_uid=None):
        """Return events that overlap the requested time range."""
        # 0. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 1. Return the prepared result
        return {"user": user, "conflicts": [], "as_of": 1}

    # 7. Define a supporting implementation
    def sync(self, since=0, limit=100, user_id=None, include_snapshot=True):
        """Return synchronization data after the supplied cursor."""
        # 0. Apply conditional handling
        if self.error is not None:
            raise self.error
        # 1. Return the prepared result
        return {"entries": [], "next": since, "as_of": 1}


def command(msg_id="01J00000000000000000000002"):
    """Build a calendar command for the API request."""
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
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"title": "Prueba"},
    }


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
    api.set_cluster(None)
    # 3. Execute the operation
    yield TestClient(api.app)
    # 4. Execute the operation
    api.set_cluster(None)


def headers(user="alice"):
    """Build authorization headers for an API request."""
    # 0. Update or initialize state
    token = "a" * 40 if user == "alice" else "b" * 40
    # 1. Return the prepared result
    return {"Authorization": f"Bearer {token}"}


def test_command_is_forwarded_to_the_cluster(client):
    """Verify that command is forwarded to the cluster."""
    # 0. Update or initialize state
    cluster = FakeCluster(
        result={"code": 200, "deduplicated": False, "applied_index": 1, "result": {}}
    )
    # 1. Execute the operation
    api.set_cluster(cluster)

    # 2. Update or initialize state
    response = client.post("/v1/commands", json=command(), headers=headers())
    # 3. Validate the expected condition
    assert response.status_code == 200
    # 4. Validate the expected condition
    assert response.json()["code"] == 200
    # 5. Validate the expected condition
    assert cluster.proposed == [command()]


def test_registration_and_login_use_the_replicated_account_state(client):
    """Verify that registration and login use the replicated account state."""
    # 0. Update or initialize state
    cluster = FakeCluster()
    # 1. Execute the operation
    api.set_cluster(cluster)

    # 2. Update or initialize state
    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "cluster_user", "password": "secure password"},
    )
    # 3. Validate the expected condition
    assert registered.status_code == 201
    # 4. Validate the expected condition
    assert cluster.proposed[0]["internal_type"] == "REGISTER_ACCOUNT"
    # 5. Validate the expected condition
    assert "password" not in cluster.proposed[0]

    # 6. Update or initialize state
    signed_in = client.post(
        "/v1/auth/login",
        json={"user_id": "cluster_user", "password": "secure password"},
    )
    # 7. Validate the expected condition
    assert signed_in.status_code == 200
    # 8. Validate the expected condition
    assert signed_in.json()["user_id"] == "cluster_user"


def test_participant_validation_only_accepts_registered_users(client):
    """Verify that participant validation only accepts registered users."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())

    # 1. Update or initialize state
    registered = client.post(
        "/v1/users/validate", json={"user_id": "bob"}, headers=headers()
    )
    # 2. Update or initialize state
    unknown = client.post(
        "/v1/users/validate", json={"user_id": "not_registered"}, headers=headers()
    )

    # 3. Validate the expected condition
    assert registered.status_code == 200
    # 4. Validate the expected condition
    assert registered.json() == {"exists": True}
    # 5. Validate the expected condition
    assert unknown.status_code == 200
    # 6. Validate the expected condition
    assert unknown.json() == {"exists": False}


def test_participant_validation_accepts_registered_account(client):
    """Verify that participant validation accepts registered account."""
    # 0. Update or initialize state
    cluster = FakeCluster()
    # 1. Update or initialize state
    cluster.accounts["alvaro"] = {
        "password_salt": "a" * 32,
        "password_hash": "b" * 64,
    }
    # 2. Execute the operation
    api.set_cluster(cluster)

    # 3. Update or initialize state
    response = client.post(
        "/v1/users/validate", json={"user_id": "alvaro"}, headers=headers()
    )

    # 4. Validate the expected condition
    assert response.status_code == 200
    # 5. Validate the expected condition
    assert response.json() == {"exists": True}


def test_group_command_rejects_unregistered_participants(client):
    """Verify that group command rejects unregistered participants."""
    # 0. Update or initialize state
    cluster = FakeCluster(
        result={"code": 200, "deduplicated": False, "applied_index": 1, "result": {}}
    )
    # 1. Execute the operation
    api.set_cluster(cluster)
    # 2. Update or initialize state
    group_command = command()
    # 3. Update or initialize state
    group_command["payload"] = {
        "kind": "group",
        "participants": [{"user_id": "not_registered", "role": "REQUIRED"}],
    }

    # 4. Update or initialize state
    response = client.post("/v1/commands", json=group_command, headers=headers())

    # 5. Validate the expected condition
    assert response.status_code == 422
    # 6. Validate the expected condition
    assert response.json()["detail"]["reason"] == "participant_not_registered"
    # 7. Validate the expected condition
    assert cluster.proposed == []


def test_command_without_leader_returns_503(client):
    """Verify that command without leader returns 503."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster(error=NoLeaderError("raft: no leader available")))

    # 1. Update or initialize state
    response = client.post("/v1/commands", json=command(), headers=headers())
    # 2. Validate the expected condition
    assert response.status_code == 503
    # 3. Validate the expected condition
    assert "no leader" in response.json()["detail"]["reason"]


def test_readiness_requires_a_leader_and_quorum(client):
    """Verify that readiness requires a leader and quorum."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())
    # 1. Validate the expected condition
    assert client.get("/ready").status_code == 200

    # 2. Update or initialize state
    unavailable = FakeCluster()
    # 3. Update or initialize state
    unavailable.status = lambda: {
        "leader_id": None,
        "alive_replicas": 2,
        "quorum_size": 3,
        "quorum_available": False,
    }
    # 4. Execute the operation
    api.set_cluster(unavailable)
    # 5. Update or initialize state
    response = client.get("/ready")

    # 6. Validate the expected condition
    assert response.status_code == 503
    # 7. Validate the expected condition
    assert response.json()["detail"]["reason"] == "cluster_not_ready"


def test_command_without_quorum_returns_503(client):
    """Verify that command without quorum returns 503."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster(result=None))

    # 1. Update or initialize state
    response = client.post("/v1/commands", json=command(), headers=headers())
    # 2. Validate the expected condition
    assert response.status_code == 503
    # 3. Validate the expected condition
    assert "quorum" in response.json()["detail"]["reason"]


def test_domain_error_is_propagated(client):
    """Verify that domain error is propagated."""
    # 0. Execute the operation
    api.set_cluster(
        FakeCluster(result={"code": 409, "deduplicated": False, "result": {}})
    )

    # 1. Update or initialize state
    response = client.post("/v1/commands", json=command(), headers=headers())
    # 2. Validate the expected condition
    assert response.status_code == 409


def test_reads_are_served_by_the_cluster(client):
    """Verify that reads are served by the cluster."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())

    # 1. Update or initialize state
    status = client.get("/v1/status", headers=headers()).json()
    # 2. Validate the expected condition
    assert status["leader_id"] == "n0"
    # 3. Validate the expected condition
    assert status["replicas"]["n0"]["term"] == 3

    # 4. Update or initialize state
    snapshot = client.get("/v1/kv/*", headers=headers()).json()
    # 5. Validate the expected condition
    assert snapshot["applied_index"] == 1

    # 6. Update or initialize state
    event = client.get(
        "/v1/kv/alice:01J00000000000000000000001", headers=headers()
    ).json()
    # 7. Validate the expected condition
    assert event["found"] is True

    # 8. Update or initialize state
    missing = client.get("/v1/kv/alice:missing", headers=headers()).json()
    # 9. Validate the expected condition
    assert missing["found"] is False

    # 10. Validate the expected condition
    assert client.get("/v1/availability", headers=headers()).json()["users"] == {
        "alice": "busy"
    }
    # 11. Validate the expected condition
    assert client.get(
        "/v1/conflicts?user=alice&start=2026-11-21T09:00:00Z&end=2026-11-21T10:00:00Z",
        headers=headers(),
    ).json()["conflicts"] == []
    # 12. Validate the expected condition
    assert client.get("/v1/sync", headers=headers()).json()["next"] == 0


def test_legacy_path_serves_without_cluster(client):
    """Verify that legacy path serves without cluster."""
    # 0. Update or initialize state
    response = client.post("/v1/commands", json=command(), headers=headers())
    # 1. Validate the expected condition
    assert response.status_code == 200
    # 2. Validate the expected condition
    assert client.get("/v1/status", headers=headers()).json()["middleware"] == "local"


@pytest.mark.parametrize(
    "path",
    [
        "/v1/availability?users=alice",
        "/v1/conflicts?user=alice&start=2026-11-21T09:00:00Z&end=2026-11-21T10:00:00Z",
    ],
)
def test_calendar_query_timeouts_return_503(client, path):
    """Verify that calendar query timeouts return 503."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster(error=TimeoutError("query timed out")))

    # 1. Update or initialize state
    response = client.get(path, headers=headers())

    # 2. Validate the expected condition
    assert response.status_code == 503
    # 3. Validate the expected condition
    assert response.json()["detail"]["reason"] == "query_timeout"


@pytest.mark.parametrize(
    "path",
    [
        "/v1/kv/*",
        "/v1/sync",
        "/v1/availability?users=alice",
        "/v1/conflicts?user=alice&start=2026-11-21T09:00:00Z&end=2026-11-21T10:00:00Z",
    ],
)
def test_reads_without_a_leader_return_503(client, path):
    """Verify that reads without a leader return 503."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster(error=NoLeaderError("raft: no leader available")))

    # 1. Update or initialize state
    response = client.get(path, headers=headers())

    # 2. Validate the expected condition
    assert response.status_code == 503
    # 3. Validate the expected condition
    assert "no leader" in response.json()["detail"]["reason"]


def test_sync_rejects_limits_over_one_thousand(client):
    """Verify that sync rejects limits over one thousand."""
    # 0. Update or initialize state
    response = client.get("/v1/sync?limit=1001", headers=headers())

    # 1. Validate the expected condition
    assert response.status_code == 422
    # 2. Validate the expected condition
    assert response.json()["detail"]["reason"] == "invalid_sync_limit"


def test_private_event_details_are_hidden_from_other_users(client):
    """Verify that private event details are hidden from other users."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())

    # 1. Update or initialize state
    hidden = client.get(
        "/v1/kv/alice:01J00000000000000000000001",
        headers=headers("bob"),
    ).json()
    # 2. Update or initialize state
    public = client.get(
        "/v1/kv/bob:01J00000000000000000000002",
        headers=headers("alice"),
    ).json()

    # 3. Validate the expected condition
    assert hidden == {
        "key": "alice:01J00000000000000000000001",
        "value": None,
        "found": False,
    }
    # 4. Validate the expected condition
    assert public["found"] is True
    # 5. Validate the expected condition
    assert public["value"]["payload"]["title"] == "Público"


def test_public_snapshot_shares_description_but_hides_owner_settings(client):
    """Verify that public snapshot shares description but hides owner settings."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())

    # 1. Update or initialize state
    public = client.get(
        "/v1/kv/bob:01J00000000000000000000002",
        headers=headers("alice"),
    ).json()["value"]
    # 2. Update or initialize state
    owner = client.get(
        "/v1/kv/bob:01J00000000000000000000002",
        headers=headers("bob"),
    ).json()["value"]

    # 3. Validate the expected condition
    assert public["payload"]["description"] == "Detalles públicos"
    # 4. Validate the expected condition
    assert owner["payload"]["description"] == "Detalles públicos"
    # 5. Iterate through the items
    for field in ("visibility", "availability", "privacy", "hide_from_freebusy"):
        assert field not in public
        assert field not in public["payload"]
    # 6. Validate the expected condition
    assert owner["visibility"] == "public"
    # 7. Validate the expected condition
    assert owner["payload"]["availability"] == "free"


def test_snapshot_contains_only_private_events_the_user_can_see(client):
    """Verify that snapshot contains only private events the user can see."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())

    # 1. Update or initialize state
    response = client.get("/v1/kv/*", headers=headers("bob"))

    # 2. Validate the expected condition
    assert set(response.json()["events"]) == {
        "bob:01J00000000000000000000002"
    }


def test_snapshot_includes_events_from_a_shared_custom_calendar():
    """Verify that snapshot includes events from a shared custom calendar."""
    # 0. Update or initialize state
    shared_event = {
        "uid": "alice:custom-event",
        "organizer": "alice",
        "kind": "personal",
        "participants": [],
        "visibility": "private",
        "payload": {"title": "Capa compartida", "calendar_id": "custom-calendar-123"},
    }
    # 1. Update or initialize state
    private_event = {
        **shared_event,
        "uid": "alice:private-event",
        "payload": {"title": "Otra capa"},
    }
    # 2. Update or initialize state
    snapshot = {
        "events": {
            shared_event["uid"]: shared_event,
            private_event["uid"]: private_event,
        },
        "calendar_shares": {
            "alice": {
                "custom-calendar-123": {
                    "users": ["bob"],
                    "permission": "details",
                }
            }
        },
        "applied_index": 1,
    }

    # 3. Update or initialize state
    visible = api._visible_snapshot(snapshot, "bob")

    # 4. Validate the expected condition
    assert set(visible["events"]) == {shared_event["uid"]}


def test_conflicts_cannot_be_queried_for_another_user(client):
    """Verify that conflicts cannot be queried for another user."""
    # 0. Execute the operation
    api.set_cluster(FakeCluster())

    # 1. Update or initialize state
    response = client.get(
        "/v1/conflicts?user=alice&start=2026-11-21T09:00:00Z&end=2026-11-21T10:00:00Z",
        headers=headers("bob"),
    )

    # 2. Validate the expected condition
    assert response.status_code == 403
