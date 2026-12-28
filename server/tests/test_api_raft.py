"""Tests api raft behavior and its edge cases."""
import json

import pytest
from fastapi.testclient import TestClient

from server.ray_app import api
from server.ray_app.raft_cluster import NoLeaderError


class FakeCluster:
    """Stand-in for a cluster facade used by the API tests."""

    def __init__(self, result=None, error=None):
        """Initialize the instance and its required state."""
        self.result = result
        self.error = error
        self.proposed = []
        self.accounts = {}

    def propose(self, command):
        """Propose a command to the Raft leader for replication and commit."""
        self.proposed.append(command)
        if self.error is not None:
            raise self.error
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
        return self.result

    def accounts_snapshot(self):
        """Return the registered account credential records."""
        return self.accounts

    def status(self):
        """Return the current service or replica status."""
        return {
            "service": "sd-calendario",
            "middleware": "native",
            "leader_id": "n0",
            "replicas": {"n0": {"role": "leader", "term": 3}},
            "alive_replicas": 1,
            "quorum_size": 1,
            "quorum_available": True,
        }

    def snapshot(self):
        """Serialize the current state for durable snapshot storage."""
        if self.error is not None:
            raise self.error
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

    def availability(self, users=None, start=None, end=None, viewer=None):
        """Return the requested users? busy windows for the time range."""
        if self.error is not None:
            raise self.error
        selected = users or ["alice"]
        return {
            "users": {
                user: "busy" if user == "alice" else "available"
                for user in selected
            },
            "as_of": 1,
        }

    def conflicts(self, user, start, end, exclude_uid=None):
        """Return events that overlap the requested time range."""
        if self.error is not None:
            raise self.error
        return {"user": user, "conflicts": [], "as_of": 1}

    def sync(self, since=0, limit=100, user_id=None, include_snapshot=True):
        """Return synchronization data after the supplied cursor."""
        if self.error is not None:
            raise self.error
        return {"entries": [], "next": since, "as_of": 1}


def command(msg_id="01J00000000000000000000002"):
    """Build a calendar command for the API request."""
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
    monkeypatch.setenv("SDCAL_AUTH_SECRET", "test-signing-secret-that-is-at-least-32-bytes")
    monkeypatch.setenv(
        "SDCAL_API_TOKENS",
        json.dumps({"alice": "a" * 40, "bob": "b" * 40}),
    )
    api.set_cluster(None)
    yield TestClient(api.app)
    api.set_cluster(None)


def headers(user="alice"):
    """Build authorization headers for an API request."""
    token = "a" * 40 if user == "alice" else "b" * 40
    return {"Authorization": f"Bearer {token}"}


def test_command_is_forwarded_to_the_cluster(client):
    """Verify that command is forwarded to the cluster."""
    cluster = FakeCluster(
        result={"code": 200, "deduplicated": False, "applied_index": 1, "result": {}}
    )
    api.set_cluster(cluster)

    response = client.post("/v1/commands", json=command(), headers=headers())
    assert response.status_code == 200
    assert response.json()["code"] == 200
    assert cluster.proposed == [command()]


def test_registration_and_login_use_the_replicated_account_state(client):
    """Verify that registration and login use the replicated account state."""
    cluster = FakeCluster()
    api.set_cluster(cluster)

    registered = client.post(
        "/v1/auth/register",
        json={"user_id": "cluster_user", "password": "secure password"},
    )
    assert registered.status_code == 201
    assert cluster.proposed[0]["internal_type"] == "REGISTER_ACCOUNT"
    assert "password" not in cluster.proposed[0]

    signed_in = client.post(
        "/v1/auth/login",
        json={"user_id": "cluster_user", "password": "secure password"},
    )
    assert signed_in.status_code == 200
    assert signed_in.json()["user_id"] == "cluster_user"


def test_participant_validation_only_accepts_registered_users(client):
    """Verify that participant validation only accepts registered users."""
    api.set_cluster(FakeCluster())

    registered = client.post(
        "/v1/users/validate", json={"user_id": "bob"}, headers=headers()
    )
    unknown = client.post(
        "/v1/users/validate", json={"user_id": "not_registered"}, headers=headers()
    )

    assert registered.status_code == 200
    assert registered.json() == {"exists": True}
    assert unknown.status_code == 200
    assert unknown.json() == {"exists": False}


def test_participant_validation_accepts_registered_account(client):
    """Verify that participant validation accepts registered account."""
    cluster = FakeCluster()
    cluster.accounts["alvaro"] = {
        "password_salt": "a" * 32,
        "password_hash": "b" * 64,
    }
    api.set_cluster(cluster)

    response = client.post(
        "/v1/users/validate", json={"user_id": "alvaro"}, headers=headers()
    )

    assert response.status_code == 200
    assert response.json() == {"exists": True}


def test_group_command_rejects_unregistered_participants(client):
    """Verify that group command rejects unregistered participants."""
    cluster = FakeCluster(
        result={"code": 200, "deduplicated": False, "applied_index": 1, "result": {}}
    )
    api.set_cluster(cluster)
    group_command = command()
    group_command["payload"] = {
        "kind": "group",
        "participants": [{"user_id": "not_registered", "role": "REQUIRED"}],
    }

    response = client.post("/v1/commands", json=group_command, headers=headers())

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "participant_not_registered"
    assert cluster.proposed == []


def test_command_without_leader_returns_503(client):
    """Verify that command without leader returns 503."""
    api.set_cluster(FakeCluster(error=NoLeaderError("raft: no leader available")))

    response = client.post("/v1/commands", json=command(), headers=headers())
    assert response.status_code == 503
    assert "no leader" in response.json()["detail"]["reason"]


def test_readiness_requires_a_leader_and_quorum(client):
    """Verify that readiness requires a leader and quorum."""
    api.set_cluster(FakeCluster())
    assert client.get("/ready").status_code == 200

    unavailable = FakeCluster()
    unavailable.status = lambda: {
        "leader_id": None,
        "alive_replicas": 2,
        "quorum_size": 3,
        "quorum_available": False,
    }
    api.set_cluster(unavailable)
    response = client.get("/ready")

    assert response.status_code == 503
    assert response.json()["detail"]["reason"] == "cluster_not_ready"


def test_command_without_quorum_returns_503(client):
    """Verify that command without quorum returns 503."""
    api.set_cluster(FakeCluster(result=None))

    response = client.post("/v1/commands", json=command(), headers=headers())
    assert response.status_code == 503
    assert "quorum" in response.json()["detail"]["reason"]


def test_domain_error_is_propagated(client):
    """Verify that domain error is propagated."""
    api.set_cluster(
        FakeCluster(result={"code": 409, "deduplicated": False, "result": {}})
    )

    response = client.post("/v1/commands", json=command(), headers=headers())
    assert response.status_code == 409


def test_reads_are_served_by_the_cluster(client):
    """Verify that reads are served by the cluster."""
    api.set_cluster(FakeCluster())

    status = client.get("/v1/status", headers=headers()).json()
    assert status["leader_id"] == "n0"
    assert status["replicas"]["n0"]["term"] == 3

    snapshot = client.get("/v1/kv/*", headers=headers()).json()
    assert snapshot["applied_index"] == 1

    event = client.get(
        "/v1/kv/alice:01J00000000000000000000001", headers=headers()
    ).json()
    assert event["found"] is True

    missing = client.get("/v1/kv/alice:missing", headers=headers()).json()
    assert missing["found"] is False

    assert client.get("/v1/availability", headers=headers()).json()["users"] == {
        "alice": "busy"
    }
    assert client.get(
        "/v1/conflicts?user=alice&start=2026-11-21T09:00:00Z&end=2026-11-21T10:00:00Z",
        headers=headers(),
    ).json()["conflicts"] == []
    assert client.get("/v1/sync", headers=headers()).json()["next"] == 0


def test_legacy_path_serves_without_cluster(client):
    """Verify that legacy path serves without cluster."""
    response = client.post("/v1/commands", json=command(), headers=headers())
    assert response.status_code == 200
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
    api.set_cluster(FakeCluster(error=TimeoutError("query timed out")))

    response = client.get(path, headers=headers())

    assert response.status_code == 503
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
    api.set_cluster(FakeCluster(error=NoLeaderError("raft: no leader available")))

    response = client.get(path, headers=headers())

    assert response.status_code == 503
    assert "no leader" in response.json()["detail"]["reason"]


def test_sync_rejects_limits_over_one_thousand(client):
    """Verify that sync rejects limits over one thousand."""
    response = client.get("/v1/sync?limit=1001", headers=headers())

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "invalid_sync_limit"


def test_private_event_details_are_hidden_from_other_users(client):
    """Verify that private event details are hidden from other users."""
    api.set_cluster(FakeCluster())

    hidden = client.get(
        "/v1/kv/alice:01J00000000000000000000001",
        headers=headers("bob"),
    ).json()
    public = client.get(
        "/v1/kv/bob:01J00000000000000000000002",
        headers=headers("alice"),
    ).json()

    assert hidden == {
        "key": "alice:01J00000000000000000000001",
        "value": None,
        "found": False,
    }
    assert public["found"] is True
    assert public["value"]["payload"]["title"] == "Público"


def test_public_snapshot_shares_description_but_hides_owner_settings(client):
    """Verify that public snapshot shares description but hides owner settings."""
    api.set_cluster(FakeCluster())

    public = client.get(
        "/v1/kv/bob:01J00000000000000000000002",
        headers=headers("alice"),
    ).json()["value"]
    owner = client.get(
        "/v1/kv/bob:01J00000000000000000000002",
        headers=headers("bob"),
    ).json()["value"]

    assert public["payload"]["description"] == "Detalles públicos"
    assert owner["payload"]["description"] == "Detalles públicos"
    for field in ("visibility", "availability", "privacy", "hide_from_freebusy"):
        assert field not in public
        assert field not in public["payload"]
    assert owner["visibility"] == "public"
    assert owner["payload"]["availability"] == "free"


def test_snapshot_contains_only_private_events_the_user_can_see(client):
    """Verify that snapshot contains only private events the user can see."""
    api.set_cluster(FakeCluster())

    response = client.get("/v1/kv/*", headers=headers("bob"))

    assert set(response.json()["events"]) == {
        "bob:01J00000000000000000000002"
    }


def test_snapshot_includes_events_from_a_shared_custom_calendar():
    """Verify that snapshot includes events from a shared custom calendar."""
    shared_event = {
        "uid": "alice:custom-event",
        "organizer": "alice",
        "kind": "personal",
        "participants": [],
        "visibility": "private",
        "payload": {"title": "Capa compartida", "calendar_id": "custom-calendar-123"},
    }
    private_event = {
        **shared_event,
        "uid": "alice:private-event",
        "payload": {"title": "Otra capa"},
    }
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

    visible = api._visible_snapshot(snapshot, "bob")

    assert set(visible["events"]) == {shared_event["uid"]}


def test_conflicts_cannot_be_queried_for_another_user(client):
    """Verify that conflicts cannot be queried for another user."""
    api.set_cluster(FakeCluster())

    response = client.get(
        "/v1/conflicts?user=alice&start=2026-11-21T09:00:00Z&end=2026-11-21T10:00:00Z",
        headers=headers("bob"),
    )

    assert response.status_code == 403
