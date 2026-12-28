"""Tests fsm behavior and its edge cases."""
import copy

import pytest

from server.ray_app import fsm as fsm_module
from server.ray_app.fsm import CalendarFSM
from server.ray_app.state import CalendarState


def request(msg_id="01J00000000000000000000000", sequence=1, sender="alice", uid=None):
    """Build a calendar request command for state-machine tests."""
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": msg_id,
        "type": "REQUEST",
        "uid": uid or f"{sender}:01J00000000000000000000001",
        "sender_id": sender,
        "key_id": "key1",
        "sequence": sequence,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Diseño"},
    }


def accept_calendar_share(fsm, owner, calendar, recipient):
    """Accept an invitation in tests that exercise post-acceptance access."""
    command = request(
        msg_id=f"response:{owner}:{calendar}:{recipient}",
        sender=recipient,
        uid=f"{owner}:calendar:{calendar}",
    )
    command["type"] = "RESPOND_CALENDAR_SHARE"
    command["payload"] = {
        "owner": owner,
        "calendar": calendar,
        "response": "ACCEPTED",
    }
    assert fsm.apply(command)["code"] == 200


def test_request_and_snapshot_replay():
    """Verify that request and snapshot replay."""
    fsm = CalendarFSM()
    first = fsm.apply(request())
    assert first["code"] == 200
    snapshot = fsm.snapshot()
    replayed = CalendarFSM.from_snapshot(snapshot)
    assert replayed.snapshot() == snapshot

    second = replayed.apply(request())
    assert second["deduplicated"] is True
    assert replayed.applied_index == 1


def test_snapshot_restore_keeps_current_seen_map_with_applied_index_msg_id():
    """Verify a message named applied_index is not mistaken for legacy data."""
    fsm = CalendarFSM()
    command = request(msg_id="applied_index")
    assert fsm.apply(command)["code"] == 200

    restored = CalendarFSM.from_snapshot(fsm.snapshot())

    assert restored.seen == fsm.seen
    second = restored.apply(command)
    assert second["deduplicated"] is True
    assert restored.applied_index == 1


def test_snapshot_restore_migrates_legacy_flat_seen_map():
    """Verify legacy snapshots still restore their flat msg_id table."""
    legacy_seen = {
        "01J00000000000000000000000": {
            "applied_index": 1,
            "result": {"ok": True},
        }
    }

    restored = CalendarFSM.from_snapshot(
        {"seen": legacy_seen, "applied_index": 1}
    )

    assert restored.seen == {"*": legacy_seen}


def test_read_snapshot_omits_sync_history():
    """Verify that read snapshot omits sync history."""
    fsm = CalendarFSM()
    assert fsm.apply(request())["code"] == 200

    snapshot = fsm.read_snapshot()

    assert "events" in snapshot
    assert "log" not in snapshot
    assert "seen" not in snapshot


def test_registered_accounts_are_replicated_in_snapshots():
    """Verify that registered accounts are replicated in snapshots."""
    fsm = CalendarFSM()
    command = {
        "internal_type": "REGISTER_ACCOUNT",
        "user_id": "alice",
        "password_salt": "a" * 32,
        "password_hash": "b" * 64,
    }

    assert fsm.apply(command)["code"] == 200
    replayed = CalendarFSM.from_snapshot(fsm.snapshot())

    assert replayed.accounts == {
        "alice": {"password_salt": "a" * 32, "password_hash": "b" * 64}
    }
    assert replayed.apply({**command, "password_hash": "c" * 64})["code"] == 409
    assert replayed.applied_index == fsm.applied_index


def test_lone_surrogate_command_is_rejected_without_touching_the_log():
    """Verify that lone surrogate command is rejected without touching the log."""
    state = CalendarState()
    command = request()
    command["group_id"] = "\ud800"

    result = state.apply(command)

    assert result["code"] == 422
    assert state.fsm.applied_index == 0
    assert state.fsm.log == []


def test_system_identity_cannot_be_registered():
    """Verify that system identity cannot be registered."""
    fsm = CalendarFSM()
    command = {
        "internal_type": "REGISTER_ACCOUNT",
        "user_id": "system",
        "password_salt": "a" * 32,
        "password_hash": "b" * 64,
    }

    result = fsm.apply(command)

    assert result["code"] == 422
    assert result["result"]["reason"] == "invalid_account"
    assert "system" not in fsm.accounts
    assert fsm.applied_index == 0


def test_unordered_creation_does_not_consume_index():
    """Verify that unordered creation does not consume index."""
    fsm = CalendarFSM()
    result = fsm.apply(request(sequence=2))
    assert result["code"] == 409
    assert fsm.applied_index == 0
    assert fsm.snapshot()["events"] == {}


def _event_and_mutator(command_type):
    """Build an event and a function that updates its state."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
        "confirmation_rule": "ORGANIZER",
    }
    fsm.apply(proposal)
    if command_type == "REOPEN":
        fsm.events[proposal["uid"]]["state"] = "CONFIRMED"
    command = request(
        msg_id="01J00000000000000000000042",
        sender="bob" if command_type == "COUNTER" else "alice",
        uid=proposal["uid"],
        sequence=1,
    )
    command["type"] = command_type
    command["payload"] = (
        {
            "proposed_start": "2026-11-21T12:00:00Z",
            "proposed_end": "2026-11-21T13:00:00Z",
        }
        if command_type == "COUNTER"
        else {"reask": True}
        if command_type == "REOPEN"
        else {}
    )
    return fsm, proposal, command


@pytest.mark.parametrize("command_type", ["CANCEL", "CLOSE_POLL", "REOPEN", "COUNTER"])
def test_mutating_commands_reject_stale_sequences(command_type):
    """Verify that mutating commands reject stale sequences."""
    fsm, proposal, command = _event_and_mutator(command_type)

    result = fsm.apply(command)

    assert result["code"] == 409
    assert result["result"]["reason"] == "stale_sequence"
    assert fsm.events[proposal["uid"]]["sequence"] == 1
    assert fsm.applied_index == 1
    assert proposal["uid"] not in fsm.counters


@pytest.mark.parametrize("command_type", ["CANCEL", "CLOSE_POLL", "REOPEN", "COUNTER"])
def test_mutating_commands_advance_the_event_sequence(command_type):
    """Verify that mutating commands advance the event sequence."""
    fsm, proposal, command = _event_and_mutator(command_type)
    if command_type == "REOPEN":
        fsm.events[proposal["uid"]]["state"] = "CONFIRMED"
    command["sequence"] = 2

    result = fsm.apply(command)

    assert result["code"] == 200
    assert fsm.events[proposal["uid"]]["sequence"] == 2


def test_stale_request_update_is_an_explicit_conflict():
    """Verify that stale request update is an explicit conflict."""
    fsm = CalendarFSM()
    original = request()
    assert fsm.apply(original)["code"] == 200

    stale = request(
        msg_id="01J00000000000000000000043",
        sequence=1,
        uid=original["uid"],
    )
    result = fsm.apply(stale)

    assert result["code"] == 409
    assert result["result"]["reason"] == "stale_sequence"
    assert fsm.events[original["uid"]]["sequence"] == 1


def test_group_replies_confirm_after_all_attendees_accept():
    """Verify that group replies confirm after all attendees accept."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "title": "Planificación",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }
    assert fsm.apply(proposal)["result"]["state"] == "PROPOSED"

    for sender, msg_id in (("bob", "01J00000000000000000000005"), ("carol", "01J00000000000000000000006")):
        reply = request(msg_id=msg_id, sender=sender, uid=proposal["uid"])
        reply["type"] = "REPLY"
        reply["payload"] = {"partstat": "ACCEPTED"}
        assert fsm.apply(reply)["code"] == 200

    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"


def test_majority_confirmation_uses_the_selected_rule():
    """Verify that majority confirmation uses the selected rule."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol", "dave"],
        "confirmation_rule": "MAJORITY",
    }
    fsm.apply(proposal)

    for sender, msg_id in (
        ("bob", "01J00000000000000000000031"),
        ("carol", "01J00000000000000000000032"),
    ):
        reply = request(msg_id=msg_id, sender=sender, uid=proposal["uid"])
        reply["type"] = "REPLY"
        reply["payload"] = {"partstat": "ACCEPTED"}
        fsm.apply(reply)

    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"


def test_counter_clears_replies_to_the_previous_time():
    """Verify that counter clears replies to the previous time."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
        "confirmation_rule": "ALL",
    }
    assert fsm.apply(proposal)["code"] == 200

    reply = request(
        msg_id="01J00000000000000000000071", sender="bob", uid=proposal["uid"]
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    assert fsm.apply(reply)["code"] == 200
    assert fsm.attendance[proposal["uid"]]["bob"] == "ACCEPTED"

    counter = request(
        msg_id="01J00000000000000000000072",
        sender="carol",
        uid=proposal["uid"],
        sequence=2,
    )
    counter["type"] = "COUNTER"
    counter["payload"] = {
        "proposed_start": "2026-11-21T12:00:00Z",
        "proposed_end": "2026-11-21T13:00:00Z",
    }
    assert fsm.apply(counter)["code"] == 200

    # The old acceptance does not confirm the new time.
    assert fsm.attendance[proposal["uid"]] == {}
    assert fsm.events[proposal["uid"]]["state"] == "PROPOSED"

    stale = request(
        msg_id="01J00000000000000000000073",
        sender="bob",
        uid=proposal["uid"],
        sequence=1,
    )
    stale["type"] = "REPLY"
    stale["payload"] = {"partstat": "ACCEPTED"}
    result = fsm.apply(stale)
    assert result["code"] == 409
    assert result["result"]["reason"] == "stale_sequence"


def test_personal_privacy_controls_freebusy_without_hiding_organizer_conflicts():
    """Verify that personal privacy controls freebusy without hiding organizer conflicts."""
    fsm = CalendarFSM()
    event = request()
    event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "availability": "busy",
        "hide_from_freebusy": True,
    }
    fsm.apply(event)

    result = fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "alice"
    )
    assert result["users"] == {"alice": "busy"}
    assert fsm.availability(
        ["alice"],
        "2026-11-21T10:00:00Z",
        "2026-11-21T11:00:00Z",
        "alice",
        event["uid"],
    )["users"] == {"alice": "available"}
    # Sin un calendario compartido, otro usuario no ve ni siquiera el ocupado.
    assert fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )["users"] == {}

    share = request(msg_id="01J00000000000000000000021", sequence=2)
    share["type"] = "SHARE_CALENDAR"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "freebusy",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    external_result = fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )
    assert external_result["users"] == {"alice": "available"}
    assert fsm.conflicts(
        "alice", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]


def test_calendar_editor_can_exclude_accepted_meeting_from_availability():
    """Verify an accepted meeting does not conflict with its editor's own change."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:group"
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": "edit",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "group", "bob")

    meeting = request(
        msg_id="01J00000000000000000000023",
        uid="alice:meeting:accepted",
    )
    meeting["payload"] = {
        "kind": "group",
        "calendar_id": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    assert fsm.apply(meeting)["code"] == 200
    reply = request(
        msg_id="01J00000000000000000000022",
        sender="bob",
        uid=meeting["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    assert fsm.apply(reply)["code"] == 200

    window = ("2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z")
    assert fsm.availability(["bob"], *window, "bob")["users"] == {"bob": "busy"}
    assert fsm.availability(
        ["bob"], *window, "bob", meeting["uid"]
    )["users"] == {"bob": "available"}
    with pytest.raises(ValueError, match="invalid_excluded_event"):
        fsm.availability(["bob"], *window, "carol", meeting["uid"])


def test_organizer_can_close_and_reopen_poll_and_counters_sync():
    """Verify that organizer can close and reopen poll and counters sync."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
        "confirmation_rule": "ORGANIZER",
    }
    fsm.apply(proposal)

    counter = request(
        msg_id="01J00000000000000000000033",
        sender="bob",
        uid=proposal["uid"],
    )
    counter["type"] = "COUNTER"
    counter["payload"] = {
        "proposed_start": "2026-11-21T12:00:00Z",
        "proposed_end": "2026-11-21T13:00:00Z",
    }
    counter["sequence"] = 2
    assert fsm.apply(counter)["code"] == 200
    assert fsm.sync_for("alice")["snapshot"]["counters"][proposal["uid"]]["bob"] == counter["payload"]

    close = request(msg_id="01J00000000000000000000034", uid=proposal["uid"])
    close["type"] = "CLOSE_POLL"
    close["sequence"] = 3
    close["payload"] = {}
    assert fsm.apply(close)["result"]["state"] == "CONFIRMED"

    reopen = request(msg_id="01J00000000000000000000035", uid=proposal["uid"])
    reopen["type"] = "REOPEN"
    reopen["sequence"] = 4
    reopen["payload"] = {"reask": True}
    assert fsm.apply(reopen)["result"]["state"] == "PROPOSED"
    assert fsm.attendance[proposal["uid"]] == {}


def test_personal_event_cannot_be_reopened():
    fsm = CalendarFSM()
    event = request()
    event["payload"] = {"kind": "personal", "title": "Cita personal"}
    assert fsm.apply(event)["result"]["state"] == "CONFIRMED"

    reopen = request(
        msg_id="01J00000000000000000000036",
        sequence=2,
        uid=event["uid"],
    )
    reopen["type"] = "REOPEN"
    reopen["payload"] = {"reask": True}

    result = fsm.apply(reopen)

    assert result["result"]["reason"] == "poll_not_supported_for_personal_event"
    assert fsm.events[event["uid"]]["state"] == "CONFIRMED"
    assert fsm.events[event["uid"]]["sequence"] == 1


def test_hidden_private_event_with_details_share_remains_masked():
    """A details share does not expose a private event when availability is hidden."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(
        msg_id="01J00000000000000000000054",
        uid="alice:hidden-private",
    )
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado normal",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "private",
        "hide_from_freebusy": True,
    }
    assert fsm.apply(event)["code"] == 200

    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    assert viewer_event["masked"] is True
    assert viewer_event["is_private"] is True
    assert "title" not in viewer_event
    assert "payload" not in viewer_event
    assert "availability_hidden" not in viewer_event


def test_hidden_private_event_cannot_be_edited_by_calendar_editor():
    """A private event with hidden availability remains non-editable when shared."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "edit",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(
        msg_id="01J00000000000000000000055",
        uid="alice:hidden-private-edit",
    )
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado normal",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "private",
        "hide_from_freebusy": True,
    }
    assert fsm.apply(event)["code"] == 200

    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    assert viewer_event["masked"] is True
    assert viewer_event["is_private"] is True

    update = request(
        msg_id="01J00000000000000000000056",
        sender="bob",
        sequence=2,
        uid=event["uid"],
    )
    update["payload"] = {"kind": "personal", "title": "No autorizado"}
    assert fsm.apply(update)["code"] == 403


def test_public_hidden_availability_keeps_details_and_marks_availability_unknown():
    """Public event details remain visible without revealing availability."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(
        msg_id="01J00000000000000000000057",
        uid="alice:hidden-public",
    )
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Pasear al Perro",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "public",
        "hide_from_freebusy": True,
    }
    assert fsm.apply(event)["code"] == 200

    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    assert viewer_event["payload"]["title"] == "Pasear al Perro"
    assert viewer_event["availability_hidden"] is True
    assert "availability" not in viewer_event["payload"]
    assert "hide_from_freebusy" not in viewer_event["payload"]


@pytest.mark.parametrize("permission", ["details", "edit"])
@pytest.mark.parametrize(
    ("event_availability", "expected"),
    [("free", "available"), ("busy", "busy")],
)
def test_shared_public_details_include_event_availability(permission, event_availability, expected):
    """Public details shares include availability outside the owner-only payload."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": permission,
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(
        msg_id="01J00000000000000000000058",
        uid=f"alice:public-{permission}-{event_availability}",
    )
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Evento público",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "public",
        "availability": event_availability,
    }
    assert fsm.apply(event)["code"] == 200

    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    assert viewer_event["availability"] == expected
    assert "availability" not in viewer_event["payload"]


def test_accepted_participant_keeps_event_details_with_freebusy_share():
    """A calendar free-busy share must not mask a participant's own invitation."""
    fsm = CalendarFSM()
    event = request(
        msg_id="01J00000000000000000000180",
        uid="alice:meeting:accepted",
    )
    event["payload"] = {
        "kind": "group",
        "title": "¡CAMPEONATO FIFA!!",
        "description": "Detalles de la reunión",
        "start": "2026-12-28T06:04:00Z",
        "end": "2026-12-28T07:04:00Z",
        "visibility": "private",
        "confirmation_rule": "ALL",
        "participants": ["bob"],
    }
    assert fsm.apply(event)["code"] == 200

    reply = request(
        msg_id="01J00000000000000000000181",
        sender="bob",
        uid=event["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    assert fsm.apply(reply)["code"] == 200

    share = request(
        msg_id="01J00000000000000000000182",
        uid="alice:calendar:group",
    )
    share["type"] = "SHARE_CALENDAR"
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": "freebusy",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "group", "bob")

    sync = fsm.sync_for("bob")
    snapshot_event = sync["snapshot"]["events"][event["uid"]]
    assert snapshot_event.get("masked") is not True
    assert snapshot_event["participants"] == ["bob"]
    assert snapshot_event["payload"]["title"] == "¡CAMPEONATO FIFA!!"
    assert snapshot_event["payload"]["description"] == "Detalles de la reunión"
    assert sync["snapshot"]["attendance"][event["uid"]]["bob"] == "ACCEPTED"

    incremental_event = next(
        entry["event"]
        for entry in sync["entries"]
        if entry["command"]["uid"] == event["uid"]
    )
    assert incremental_event.get("masked") is not True
    assert incremental_event["payload"]["title"] == "¡CAMPEONATO FIFA!!"


def test_calendar_share_controls_private_visibility_and_edit_access():
    """Verify that calendar share controls private visibility and edit access."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(msg_id="01J00000000000000000000036")
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "visibility": "private",
    }
    fsm.apply(event)
    owner_snapshot = fsm.sync_for("alice")["snapshot"]
    owner_event = owner_snapshot["events"][event["uid"]]
    assert owner_event["payload"]["title"] == "Privado"
    assert owner_event["payload"]["start"] == "2026-11-21T10:00:00Z"
    assert owner_event["payload"]["end"] == "2026-11-21T11:00:00Z"
    bob_snapshot = fsm.sync_for("bob")["snapshot"]
    assert event["uid"] in bob_snapshot["events"]
    assert bob_snapshot["calendar_shares"][0]["users"] == ["bob"]
    bob_event = bob_snapshot["events"][event["uid"]]
    assert bob_event["masked"] is True
    assert bob_event["is_private"] is True
    assert "title" not in bob_event
    assert "description" not in bob_event
    assert "location" not in bob_event

    share["msg_id"] = "01J00000000000000000000037"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "edit",
    }
    fsm.apply(share)
    update = request(
        msg_id="01J00000000000000000000038",
        sender="bob",
        sequence=2,
        uid=event["uid"],
    )
    update["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Actualizado por Bob",
        "start": "2026-11-21T12:00:00Z",
        "end": "2026-11-21T13:00:00Z",
        "visibility": "private",
    }
    assert fsm.apply(update)["code"] == 200
    assert fsm.events[event["uid"]]["payload"]["title"] == "Actualizado por Bob"

    cancel = request(
        msg_id="01J00000000000000000000039",
        sender="bob",
        uid=event["uid"],
        sequence=3,
    )
    cancel["type"] = "CANCEL"
    assert fsm.apply(cancel)["code"] == 200
    assert fsm.events[event["uid"]]["state"] == "CANCELLED"


def test_calendar_share_removes_recipient_access():
    """Removing a recipient revokes their calendar access immediately."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob", "patricia"],
        "permissions": {"bob": "edit", "patricia": "details"},
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")
    accept_calendar_share(fsm, "alice", "personal", "patricia")

    share["msg_id"] = "01J00000000000000000000037"
    share["payload"] = {
        "calendar": "personal",
        "users": ["patricia"],
        "permissions": {"patricia": "details"},
    }
    assert fsm.apply(share)["code"] == 200

    bob_share = fsm.sync_for("bob")["snapshot"]["calendar_shares"]
    patricia_share = fsm.sync_for("patricia")["snapshot"]["calendar_shares"]
    assert all(share["calendar"] != "personal" for share in bob_share)
    assert any(share["calendar"] == "personal" for share in patricia_share)


def test_calendar_share_requires_recipient_acceptance():
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob", "carol"],
        "permissions": {"bob": "details", "carol": "edit"},
    }
    assert fsm.apply(share)["code"] == 200

    event = request(msg_id="01J00000000000000000000190", uid="alice:private-calendar-event")
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Evento privado",
        "start": "2026-12-24T10:00:00Z",
        "end": "2026-12-24T11:00:00Z",
        "visibility": "private",
    }
    assert fsm.apply(event)["code"] == 200

    alice_snapshot = fsm.sync_for("alice")["snapshot"]
    bob_snapshot = fsm.sync_for("bob")["snapshot"]
    assert alice_snapshot["calendar_shares"][0]["users"] == []
    assert alice_snapshot["calendar_shares"][0]["pending_users"] == ["bob", "carol"]
    assert bob_snapshot["calendar_shares"] == []
    assert event["uid"] not in bob_snapshot["events"]
    assert bob_snapshot["calendar_invitations"] == [
        {"owner": "alice", "calendar": "personal", "permission": "details"}
    ]

    unauthorized = request(
        msg_id="response:alice:personal:mallory",
        sender="mallory",
        uid="alice:calendar:personal",
    )
    unauthorized["type"] = "RESPOND_CALENDAR_SHARE"
    unauthorized["payload"] = {
        "owner": "alice",
        "calendar": "personal",
        "response": "ACCEPTED",
    }
    assert fsm.apply(unauthorized)["code"] == 409

    accept_calendar_share(fsm, "alice", "personal", "bob")
    bob_snapshot = fsm.sync_for("bob")["snapshot"]
    assert bob_snapshot["calendar_invitations"] == []
    assert bob_snapshot["calendar_shares"][0]["users"] == ["bob"]
    assert event["uid"] in bob_snapshot["events"]
    assert fsm.sync_for("alice")["snapshot"]["calendar_shares"][0]["users"] == ["bob"]
    assert fsm.sync_for("alice")["snapshot"]["calendar_shares"][0]["pending_users"] == ["carol"]

    decline = request(
        msg_id="response:alice:personal:carol",
        sender="carol",
        uid="alice:calendar:personal",
    )
    decline["type"] = "RESPOND_CALENDAR_SHARE"
    decline["payload"] = {
        "owner": "alice",
        "calendar": "personal",
        "response": "DECLINED",
    }
    assert fsm.apply(decline)["code"] == 200
    assert fsm.sync_for("carol")["snapshot"]["calendar_invitations"] == []
    assert fsm.sync_for("alice")["snapshot"]["calendar_shares"][0].get("pending_users", []) == []


def test_calendar_share_supports_per_user_permissions():
    """Each recipient can have a different calendar permission."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob", "patricia"],
        "permissions": {
            "bob": "edit",
            "patricia": "details",
        },
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")
    accept_calendar_share(fsm, "alice", "personal", "patricia")

    event = request(msg_id="01J00000000000000000000036")
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "visibility": "private",
    }
    fsm.apply(event)

    bob_update = request(
        msg_id="01J00000000000000000000037",
        sender="bob",
        sequence=2,
        uid=event["uid"],
    )
    bob_update["payload"] = {
        "kind": "personal",
        "title": "Editado por Bob",
        "start": "2026-11-21T12:00:00Z",
        "end": "2026-11-21T13:00:00Z",
        "visibility": "private",
    }
    assert fsm.apply(bob_update)["code"] == 200

    patricia_update = request(
        msg_id="01J00000000000000000000038",
        sender="patricia",
        sequence=2,
        uid=event["uid"],
    )
    patricia_update["payload"] = {
        "kind": "personal",
        "title": "Intento de Patricia",
        "start": "2026-11-21T14:00:00Z",
        "end": "2026-11-21T15:00:00Z",
        "visibility": "private",
    }
    assert fsm.apply(patricia_update)["code"] == 403


def test_custom_calendar_share_controls_event_visibility_and_edit_access():
    """Verify that custom calendar share controls event visibility and edit access."""
    fsm = CalendarFSM()
    custom_calendar_id = "custom-calendar-123"
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = f"alice:calendar:{custom_calendar_id}"
    share["payload"] = {
        "calendar": custom_calendar_id,
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", custom_calendar_id, "bob")

    shared_event = request(
        msg_id="01J00000000000000000000040",
        uid="alice:custom-event",
    )
    shared_event["payload"] = {
        "kind": "personal",
        "title": "Capa compartida",
        "calendar_id": custom_calendar_id,
    }
    assert fsm.apply(shared_event)["code"] == 200

    private_event = request(
        msg_id="01J00000000000000000000041",
        uid="alice:private-event",
    )
    private_event["payload"] = {"kind": "personal", "title": "Otra capa"}
    assert fsm.apply(private_event)["code"] == 200
    assert set(fsm.sync_for("bob")["snapshot"]["events"]) == {shared_event["uid"]}

    view_only_update = request(
        msg_id="01J00000000000000000000042",
        sender="bob",
        sequence=2,
        uid=shared_event["uid"],
    )
    view_only_update["payload"] = {
        "kind": "personal",
        "title": "No autorizado",
        "calendar_id": custom_calendar_id,
    }
    assert fsm.apply(view_only_update)["code"] == 403

    share["msg_id"] = "01J00000000000000000000043"
    share["payload"]["permission"] = "edit"
    assert fsm.apply(share)["code"] == 200

    edit = request(
        msg_id="01J00000000000000000000044",
        sender="bob",
        sequence=2,
        uid=shared_event["uid"],
    )
    edit["payload"] = {
        "kind": "personal",
        "title": "Editado en capa compartida",
        "calendar_id": custom_calendar_id,
    }
    assert fsm.apply(edit)["code"] == 200

    private_edit = request(
        msg_id="01J00000000000000000000045",
        sender="bob",
        sequence=2,
        uid=private_event["uid"],
    )
    private_edit["payload"] = {"kind": "personal", "title": "No autorizado"}
    assert fsm.apply(private_edit)["code"] == 403


def test_calendar_share_does_not_include_events_from_another_calendar():
    """A share grants access only to events assigned to that calendar."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    personal_event = request(
        msg_id="01J00000000000000000000045",
        uid="alice:personal-event",
    )
    personal_event["payload"] = {
        "kind": "personal",
        "title": "Calendario personal",
        "calendar_id": "personal",
    }
    assert fsm.apply(personal_event)["code"] == 200

    custom_event = request(
        msg_id="01J00000000000000000000046",
        uid="alice:custom-event",
    )
    custom_event["payload"] = {
        "kind": "personal",
        "title": "Otra capa",
        "calendar_id": "custom-calendar",
    }
    assert fsm.apply(custom_event)["code"] == 200

    assert set(fsm.sync_for("bob")["snapshot"]["events"]) == {
        personal_event["uid"]
    }


def test_group_calendar_share_includes_legacy_group_event_without_calendar_id():
    """Legacy group events belong to the shared default group calendar."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:group"
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "group", "bob")

    group_event = request(
        msg_id="01J00000000000000000000047",
        uid="alice:legacy-group-event",
    )
    group_event["payload"] = {
        "kind": "group",
        "title": "Reunión heredada",
        "start": "2026-12-24T10:00:00Z",
        "end": "2026-12-24T11:00:00Z",
        "participants": ["carol"],
    }
    assert fsm.apply(group_event)["code"] == 200

    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert bob_events[group_event["uid"]]["payload"]["title"] == "Reunión heredada"


def test_personal_calendar_share_includes_legacy_event_without_calendar_id():
    """Legacy personal events belong to the shared default personal calendar."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    personal_event = request(
        msg_id="01J00000000000000000000048",
        uid="alice:legacy-personal-event",
    )
    personal_event["payload"] = {
        "kind": "personal",
        "title": "Evento personal heredado",
    }
    assert fsm.apply(personal_event)["code"] == 200

    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert bob_events[personal_event["uid"]]["payload"]["title"] == "Evento personal heredado"


def test_group_calendar_share_from_participant_applies_to_event():
    """A participant's group-calendar share also grants access to the event."""
    fsm = CalendarFSM()
    group_event = request(
        msg_id="01J00000000000000000000048",
        uid="alice:participant-shared-event",
    )
    group_event["payload"] = {
        "kind": "group",
        "calendar_id": "group",
        "participants": ["bob", "carol", "dave"],
        "title": "Reunión compartida por participante",
        "start": "2027-01-24T10:00:00Z",
        "end": "2027-01-24T11:00:00Z",
    }
    assert fsm.apply(group_event)["code"] == 200
    fsm.attendance[group_event["uid"]] = {
        "bob": "ACCEPTED",
        "carol": "ACCEPTED",
        "dave": "DECLINED",
    }

    share = request(
        msg_id="01J00000000000000000000049",
        sender="bob",
        uid="bob:calendar:group",
    )
    share["type"] = "SHARE_CALENDAR"
    share["payload"] = {
        "calendar": "group",
        "users": ["dave"],
        "permission": "edit",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "bob", "group", "dave")

    matching_shares = fsm_module.event_calendar_shares(
        fsm.events[group_event["uid"]],
        fsm.calendar_shares,
    )
    assert len(matching_shares) == 1
    assert fsm_module.share_permission_for_user(matching_shares[0], "dave") == "edit"
    assert fsm._can_edit_event(fsm.events[group_event["uid"]], "dave")

    custom_group_event = copy.deepcopy(fsm.events[group_event["uid"]])
    custom_group_event["payload"]["calendar_id"] = "custom-calendar"
    assert fsm_module.event_calendar_shares(custom_group_event, fsm.calendar_shares) == []


def test_default_calendar_share_excludes_events_placed_in_custom_calendar():
    """Default calendar shares exclude events assigned to custom layers."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    custom_event = request(
        msg_id="01J00000000000000000000046",
        uid="alice:custom-event",
    )
    custom_event["payload"] = {
        "kind": "personal",
        "title": "Solo otra capa",
        "calendar_id": "health",
        "visibility": "private",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
    }
    assert fsm.apply(custom_event)["code"] == 200

    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert custom_event["uid"] not in bob_events

    public_custom_event = request(
        msg_id="01J00000000000000000000051",
        uid="alice:public-custom-event",
    )
    public_custom_event["payload"] = {
        "kind": "personal",
        "title": "Evento público en Hobbies",
        "calendar_id": "health",
        "visibility": "public",
        "start": "2026-12-24T16:00:00Z",
        "end": "2026-12-24T17:00:00Z",
    }
    assert fsm.apply(public_custom_event)["code"] == 200

    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert public_custom_event["uid"] not in bob_events


def test_freebusy_share_only_counts_events_in_the_shared_calendar():
    """Verify that freebusy share only counts events in the shared calendar."""
    fsm = CalendarFSM()
    share = request(sender="bob")
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "bob:calendar:health"
    share["payload"] = {
        "calendar": "health",
        "users": ["alice"],
        "permission": "freebusy",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "bob", "health", "alice")

    for msg_id, uid, calendar_id, start, end, availability in (
        (
            "01J00000000000000000000047",
            "bob:health-event",
            "health",
            "2026-11-21T10:00:00Z",
            "2026-11-21T11:00:00Z",
            "busy",
        ),
        (
            "01J00000000000000000000048",
            "bob:work-event",
            "work",
            "2026-11-21T12:00:00Z",
            "2026-11-21T13:00:00Z",
            "busy",
        ),
        (
            "01J00000000000000000000049",
            "bob:free-event",
            "health",
            "2026-11-21T14:00:00Z",
            "2026-11-21T15:00:00Z",
            "free",
        ),
    ):
        event = request(msg_id=msg_id, sender="bob", uid=uid)
        event["payload"] = {
            "kind": "personal",
            "calendar_id": calendar_id,
            "start": start,
            "end": end,
            "availability": availability,
        }
        assert fsm.apply(event)["code"] == 200

    def availability_at(hour: int) -> str:
        """Calculate availability for the requested users and time range."""
        result = fsm.availability(
            ["bob"],
            f"2026-11-21T{hour:02}:00:00Z",
            f"2026-11-21T{hour + 1:02}:00:00Z",
            "alice",
        )
        return result["users"]["bob"]

    assert availability_at(10) == "busy"
    assert availability_at(12) == "available"
    assert availability_at(14) == "available"
    assert fsm.availability(["bob"], None, None, "alice")["users"] == {
        "bob": "busy"
    }


def test_cancelled_event_is_omitted_from_freebusy_calendar_views():
    fsm = CalendarFSM()
    fsm.calendar_shares["bob"] = {
        "health": {
            "users": ["alice"],
            "pending_users": [],
            "permission": "freebusy",
            "permissions": {"alice": "freebusy"},
        }
    }

    event = request(sender="bob", uid="bob:health-event")
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "health",
        "start": "2026-11-21T16:00:00Z",
        "end": "2026-11-21T17:00:00Z",
        "availability": "busy",
    }
    assert fsm.apply(event)["code"] == 200

    cancel = request(
        msg_id="01J00000000000000000000211",
        sequence=2,
        sender="bob",
        uid=event["uid"],
    )
    cancel["type"] = "CANCEL"
    assert fsm.apply(cancel)["code"] == 200

    assert fsm.availability(
        ["bob"], "2026-11-21T16:00:00Z", "2026-11-21T17:00:00Z", "alice"
    )["users"] == {"bob": "available"}
    assert event["uid"] not in fsm.sync_for("alice")["snapshot"]["events"]


def test_freebusy_custom_calendar_share_exposes_manual_busy_windows():
    """Verify manual busy windows respect shares from any calendar."""
    fsm = CalendarFSM()
    share = request(sender="bob")
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "bob:calendar:health"
    share["payload"] = {
        "calendar": "health",
        "users": ["alice"],
        "permission": "freebusy",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "bob", "health", "alice")

    update = request(msg_id="01J00000000000000000000099", sender="bob")
    update["type"] = "BUSY_UPDATE"
    update["payload"] = {
        "pub_seq": 1,
        "windows": [
            {
                "start": "2026-11-21T10:00:00Z",
                "end": "2026-11-21T11:00:00Z",
                "availability": "busy",
            }
        ],
    }
    assert fsm.apply(update)["code"] == 200

    assert fsm.availability(
        ["bob"], "2026-11-21T10:15:00Z", "2026-11-21T10:45:00Z", "alice"
    )["users"] == {"bob": "busy"}
    assert fsm.availability(["bob"], None, None, "alice")["users"] == {
        "bob": "busy"
    }
    assert fsm.availability(["bob"], None, None, "carol")["users"] == {}
    assert fsm.availability(
        ["bob"], "2026-11-21T11:00:00Z", "2026-11-21T12:00:00Z", "alice"
    )["users"] == {"bob": "available"}


def test_availability_only_reports_users_who_shared_their_calendar():
    """Verify that availability only reports users who shared their calendar."""
    fsm = CalendarFSM()
    for sender, msg_id in (("bob", "01J00000000000000000000051"), ("carol", "01J00000000000000000000052")):
        event = request(msg_id=msg_id, sender=sender)
        event["payload"] = {
            "kind": "personal",
            "calendar_id": "work",
            "start": "2026-11-21T10:00:00Z",
            "end": "2026-11-21T11:00:00Z",
        }
        assert fsm.apply(event)["code"] == 200

    share = request(msg_id="01J00000000000000000000053", sequence=2, sender="carol")
    share["type"] = "SHARE_CALENDAR"
    share["payload"] = {
        "calendar": "work",
        "users": ["alice"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "carol", "work", "alice")

    result = fsm.availability(["alice", "bob", "carol"], None, None, "alice")

    assert result["users"] == {"alice": "available", "carol": "busy"}
    # Sin ``users`` explícitos tampoco se enumeran los usuarios sin compartir.
    assert fsm.availability(None, None, None, "alice")["users"] == {
        "carol": "busy",
    }


def test_personal_event_of_another_user_does_not_block_or_leak():
    """Verify that personal event of another user does not block or leak."""
    fsm = CalendarFSM()
    alice_event = request()
    alice_event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "availability": "busy",
        "hide_from_freebusy": False,
    }
    assert fsm.apply(alice_event)["code"] == 200

    # Sin calendario compartido, Bob no ve la disponibilidad de Alice.
    assert fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )["users"] == {}
    # Alice sí se ve ocupada a sí misma.
    assert fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "alice"
    )["users"] == {"alice": "busy"}

    # ...y el evento personal de Alice no ocupa el calendario de Bob.
    assert fsm.availability(
        ["bob"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )["users"] == {"bob": "available"}

    # ...y su calendario personal no se filtra en los conflictos de Bob.
    assert fsm.conflicts(
        "bob", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"] == []

    # Bob puede crear su propio evento solapado.
    bob_event = request(msg_id="01J00000000000000000000041", sender="bob")
    bob_event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:30:00Z",
        "end": "2026-11-21T11:30:00Z",
    }
    assert fsm.apply(bob_event)["code"] == 200

    # Cada usuario solo ve los conflictos de su propio calendario.
    bob_conflicts = fsm.conflicts(
        "bob", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]
    assert [item["uid"] for item in bob_conflicts] == [bob_event["uid"]]
    alice_conflicts = fsm.conflicts(
        "alice", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]
    assert [item["uid"] for item in alice_conflicts] == [alice_event["uid"]]


def test_shared_meeting_still_conflicts_for_its_participants():
    """Verify that shared meeting still conflicts for its participants."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    assert fsm.apply(proposal)["code"] == 200

    reply = request(
        msg_id="01J00000000000000000000051", sender="bob", uid=proposal["uid"]
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    assert fsm.apply(reply)["code"] == 200
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    # El evento compartido cuenta como conflicto para Bob...
    conflicts = fsm.conflicts(
        "bob", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]
    assert [item["uid"] for item in conflicts] == [proposal["uid"]]

    # ...y Bob no puede solaparlo con un evento propio.
    bob_event = request(msg_id="01J00000000000000000000052", sender="bob")
    bob_event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:30:00Z",
        "end": "2026-11-21T11:30:00Z",
    }
    result = fsm.apply(bob_event)

    assert result["code"] == 409
    assert result["result"]["reason"] == "organizer_schedule_conflict"


def test_conflicting_personal_event_is_rejected():
    """Verify that conflicting personal event is rejected."""
    fsm = CalendarFSM()
    first = request()
    first["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    assert fsm.apply(first)["code"] == 200

    second = request(msg_id="01J00000000000000000000007", uid="alice:01J00000000000000000000008")
    second["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:30:00Z",
        "end": "2026-11-21T11:30:00Z",
    }
    assert fsm.apply(second)["result"]["reason"] == "organizer_schedule_conflict"


def test_sync_and_availability_are_cursor_based_and_private():
    """Verify that sync and availability are cursor based and private."""
    fsm = CalendarFSM()
    update = request()
    update["type"] = "BUSY_UPDATE"
    update["payload"] = {
        "pub_seq": 1,
        "windows": [
            {
                "start": "2026-11-21T10:00:00Z",
                "end": "2026-11-21T11:00:00Z",
                "availability": "busy",
            }
        ],
    }
    assert fsm.apply(update)["code"] == 200

    availability = fsm.availability(["alice"], "2026-11-21T09:00:00Z", "2026-11-21T12:00:00Z")
    assert availability["users"] == {"alice": "busy"}
    page = fsm.sync(0)
    assert page["entries"] == []
    assert page["next"] == 1


def test_sync_redacts_busy_updates_but_advances_past_their_log_indexes():
    """Verify that sync redacts busy updates but advances past their log indexes."""
    fsm = CalendarFSM()
    update = request()
    update["type"] = "BUSY_UPDATE"
    update["payload"] = {
        "pub_seq": 1,
        "windows": [
            {
                "start": "2026-11-21T09:00:00Z",
                "end": "2026-11-21T10:00:00Z",
                "availability": "busy",
            }
        ],
    }
    fsm.apply(update)

    event = request(msg_id="01J00000000000000000000009")
    fsm.apply(event)

    page = fsm.sync(0, limit=1)
    assert page == {"entries": [], "next": 1, "as_of": 2}
    page = fsm.sync(page["next"], limit=1)
    assert [entry["index"] for entry in page["entries"]] == [2]


def test_history_and_seen_are_bounded(monkeypatch):
    """Verify that history and seen are bounded."""
    monkeypatch.setattr(fsm_module, "MAX_HISTORY_ENTRIES", 3)
    monkeypatch.setattr(fsm_module, "MAX_SEEN_PER_SENDER", 2)
    fsm = CalendarFSM()
    for n in range(5):
        event = request(
            msg_id=f"01J0000000000000000000000{n}",
            uid=f"alice:01J0000000000000000000010{n}",
        )
        assert fsm.apply(event)["code"] == 200

    assert [entry["index"] for entry in fsm.log] == [3, 4, 5]
    assert list(fsm.seen["alice"]) == [
        "01J00000000000000000000003",
        "01J00000000000000000000004",
    ]
    snapshot = fsm.snapshot()
    assert "log" not in snapshot
    assert CalendarFSM.from_snapshot(snapshot).log == []


def test_sync_for_forces_a_snapshot_when_the_cursor_fell_out_of_history(monkeypatch):
    """Verify that sync for forces a snapshot when the cursor fell out of history."""
    monkeypatch.setattr(fsm_module, "MAX_HISTORY_ENTRIES", 2)
    fsm = CalendarFSM()
    for n in range(4):
        event = request(
            msg_id=f"01J0000000000000000000001{n}",
            uid=f"alice:01J0000000000000000000020{n}",
        )
        assert fsm.apply(event)["code"] == 200

    page = fsm.sync_for("alice", 0, 100, include_snapshot=False)
    assert [entry["index"] for entry in page["entries"]] == [3, 4]
    assert page["next"] == 4
    assert "snapshot" in page

    page = fsm.sync_for("alice", 2, 100, include_snapshot=False)
    assert "snapshot" not in page


def test_sync_for_forces_a_snapshot_when_history_was_restored_empty():
    """Verify that sync for forces a snapshot when history was restored empty."""
    fsm = CalendarFSM()
    for n in range(3):
        event = request(
            msg_id=f"01J0000000000000000000003{n}",
            uid=f"alice:01J0000000000000000000040{n}",
        )
        assert fsm.apply(event)["code"] == 200

    # A snapshot does not carry the sync history, so a replica that restarts
    # (or installs a leader snapshot) has an applied index but no log.
    restored = CalendarFSM.from_snapshot(fsm.snapshot())
    assert restored.log == []
    assert restored.applied_index == 3

    # A stale cursor cannot be advanced incrementally: the client must receive
    # the snapshot even when it asked to omit it.
    page = restored.sync_for("alice", 1, 100, include_snapshot=False)
    assert "snapshot" in page
    assert page["snapshot"]["applied_index"] == 3

    # A cursor already at the applied index needs nothing.
    page = restored.sync_for("alice", 3, 100, include_snapshot=False)
    assert "snapshot" not in page


def test_sync_for_includes_a_snapshot_when_an_evaluation_expires_a_visible_event():
    """Verify that sync for includes a snapshot when an evaluation expires a visible event."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    assert fsm.apply(proposal)["code"] == 200

    evaluation = request(msg_id="01J00000000000000000000031", sender="system")
    evaluation["type"] = "EVALUATE"
    evaluation["payload"] = {"now": "2026-11-21T12:00:00Z"}
    result = fsm.apply(evaluation)
    assert result["result"]["expired"] == [proposal["uid"]]

    page = fsm.sync_for("alice", 0, 100, include_snapshot=False)
    assert "snapshot" in page
    assert page["snapshot"]["events"][proposal["uid"]]["state"] == "EXPIRED"

    # An evaluation that only touches other users' events does not force a
    # snapshot for this client.
    page = fsm.sync_for("carol", 0, 100, include_snapshot=False)
    assert "snapshot" not in page


def test_equal_busy_publication_sequence_is_ignored():
    """Verify that equal busy publication sequence is ignored."""
    fsm = CalendarFSM()
    first = request()
    first["type"] = "BUSY_UPDATE"
    first["payload"] = {"pub_seq": 1, "windows": []}
    fsm.apply(first)

    duplicate_sequence = request(msg_id="01J00000000000000000000010")
    duplicate_sequence["type"] = "BUSY_UPDATE"
    duplicate_sequence["payload"] = {
        "pub_seq": 1,
        "windows": [
            {
                "start": "2026-11-21T09:00:00Z",
                "end": "2026-11-21T10:00:00Z",
                "availability": "busy",
            }
        ],
    }
    result = fsm.apply(duplicate_sequence)

    assert result["result"]["stale"] is True
    assert fsm.busy["alice"]["windows"] == []


def test_cancelled_event_does_not_block_a_new_event():
    """Verify that cancelled event does not block a new event."""
    fsm = CalendarFSM()
    first = request()
    first["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    fsm.apply(first)

    cancelled = request(msg_id="01J00000000000000000000011")
    cancelled["type"] = "CANCEL"
    cancelled["uid"] = first["uid"]
    cancelled["sequence"] = 2
    assert fsm.apply(cancelled)["code"] == 200

    second = request(msg_id="01J00000000000000000000012")
    second["uid"] = "alice:01J00000000000000000000013"
    second["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    assert fsm.apply(second)["code"] == 200


def test_unsupported_commands_are_not_reported_as_success():
    """Verify that unsupported commands are not reported as success."""
    fsm = CalendarFSM()
    command = request()
    command["type"] = "INVALID_COMMAND"

    with pytest.raises(ValueError, match="unknown type"):
        fsm.apply(command)
    assert fsm.applied_index == 0


def test_busy_and_available_windows_have_only_two_statuses_and_busy_wins():
    """Verify that busy and available windows have only two statuses and busy wins."""
    fsm = CalendarFSM()
    update = request()
    update["type"] = "BUSY_UPDATE"
    update["payload"] = {
        "pub_seq": 1,
        "windows": [
            {
                "start": "2026-11-21T09:00:00-05:00",
                "end": "2026-11-21T10:00:00-05:00",
                "availability": "available",
            },
            {
                "start": "2026-11-21T14:30:00Z",
                "end": "2026-11-21T15:00:00Z",
                "availability": "busy",
            },
        ],
    }

    assert fsm.apply(update)["code"] == 200
    assert fsm.availability(
        ["alice"], "2026-11-21T14:45:00Z", "2026-11-21T15:30:00Z"
    )["users"]["alice"] == "busy"
    assert fsm.availability(
        ["alice"], "2026-11-21T15:00:00Z", "2026-11-21T15:30:00Z"
    )["users"]["alice"] == "available"


@pytest.mark.parametrize(
    "window",
    [
        {
            "start": "2026-11-21T10:00:00",
            "end": "2026-11-21T11:00:00Z",
            "availability": "busy",
        },
        {
            "start": "2026-11-21T10:00:00Z",
            "end": "2026-11-21T11:00:00Z",
            "availability": "tentative",
        },
        {
            "start": "2026-11-21T11:00:00Z",
            "end": "2026-11-21T10:00:00Z",
            "availability": "busy",
        },
    ],
)
def test_invalid_availability_window_is_rejected_without_consuming_log(window):
    """Verify that invalid availability window is rejected without consuming log."""
    fsm = CalendarFSM()
    update = request()
    update["type"] = "BUSY_UPDATE"
    update["payload"] = {"pub_seq": 1, "windows": [window]}

    result = fsm.apply(update)

    assert result["code"] == 422
    assert result["result"]["reason"] == "invalid_window"
    assert fsm.applied_index == 0


def test_declined_participant_still_sees_shared_confirmed_meeting():
    """A declined vote does not remove a participant's meeting block."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "jery:calendar:hobbies"
    share["payload"] = {
        "calendar": "hobbies",
        "users": ["carlos"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200

    proposal = request(
        msg_id="01J00000000000000000000171",
        uid="jery:meeting",
        sender="jery",
    )
    proposal["payload"] = {
        "kind": "group",
        "title": "Campeonato",
        "start": "2026-12-27T16:00:00Z",
        "end": "2026-12-27T19:00:00Z",
        "calendar_id": "hobbies",
        "participants": ["alex", "carlos", "patricia"],
        "visibility": "private",
    }
    assert fsm.apply(proposal)["code"] == 200

    reply = request(
        msg_id="01J00000000000000000000172",
        sender="carlos",
        sequence=1,
        uid=proposal["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "DECLINED"}
    assert fsm.apply(reply)["code"] == 200

    carlos_sync = fsm.sync_for("carlos")
    assert proposal["uid"] in carlos_sync["snapshot"]["events"]


def test_private_group_is_visible_only_to_organizer_and_attendees_in_sync():
    """Verify that private group is visible only to organizer and attendees in sync."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "title": "Privado",
        "description": "Notas privadas",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
        "visibility": "private",
    }
    fsm.apply(proposal)

    assert fsm.sync_for("alice")["entries"]
    assert fsm.sync_for("bob")["entries"]
    assert fsm.sync_for("bob")["snapshot"]["events"][proposal["uid"]]["payload"]["description"] == "Notas privadas"
    assert fsm.sync_for("carol")["entries"] == []
    assert fsm.sync_for("carol")["next"] == 1
    assert fsm.sync_for("carol")["snapshot"]["events"] == {}


def test_public_event_is_visible_to_other_users_in_sync():
    """Verify that public event is visible to other users in sync."""
    fsm = CalendarFSM()
    share = request(msg_id="01J00000000000000000000017")
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")
    event = request(msg_id="01J00000000000000000000018")
    event["payload"] = {
        "title": "Public",
        "calendar_id": "personal",
        "visibility": "public",
    }

    assert fsm.apply(event)["code"] == 200

    viewer = fsm.sync_for("bob")
    assert viewer["entries"][0]["command"]["uid"] == event["uid"]
    assert viewer["snapshot"]["events"][event["uid"]]["payload"]["title"] == "Public"


def test_public_event_description_is_shared_but_owner_settings_are_redacted():
    """Verify that public event description is shared but owner settings are redacted."""
    fsm = CalendarFSM()
    share = request(msg_id="01J00000000000000000000052")
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(msg_id="01J00000000000000000000053")
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Public",
        "description": "Detalles del evento",
        "visibility": "public",
        "privacy": "public",
        "availability": "free",
        "hide_from_freebusy": True,
    }

    assert fsm.apply(event)["code"] == 200
    owner = fsm.sync_for("alice")
    viewer = fsm.sync_for("bob")
    owner_event = owner["snapshot"]["events"][event["uid"]]
    viewer_event = viewer["snapshot"]["events"][event["uid"]]

    assert owner_event["payload"]["description"] == "Detalles del evento"
    assert owner_event["payload"]["visibility"] == "public"
    assert owner_event["payload"]["availability"] == "free"
    assert owner_event["payload"]["hide_from_freebusy"] is True
    assert viewer_event["payload"]["description"] == "Detalles del evento"
    assert viewer_event["availability_hidden"] is True
    for field in ("visibility", "availability", "privacy", "hide_from_freebusy"):
        assert field not in viewer_event
        assert field not in viewer_event["payload"]
        assert field not in viewer["entries"][0]["command"]["payload"]
        assert field not in viewer["entries"][0]["event"]["payload"]


def test_shared_editor_cannot_change_owner_only_event_settings():
    """Verify that shared editor cannot change owner only event settings."""
    fsm = CalendarFSM()
    share = request()
    share["type"] = "SHARE_CALENDAR"
    share["uid"] = "alice:calendar:personal"
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "edit",
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "personal", "bob")

    event = request(msg_id="01J00000000000000000000037")
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Public",
        "description": "Original description",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "visibility": "public",
        "privacy": "public",
        "availability": "free",
        "hide_from_freebusy": True,
    }
    assert fsm.apply(event)["code"] == 200

    update = request(
        msg_id="01J00000000000000000000038",
        sequence=2,
        sender="bob",
        uid=event["uid"],
    )
    update["payload"] = {
        **event["payload"],
        "title": "Edited by shared user",
        "description": "Updated description",
        "visibility": "private",
        "privacy": "private",
        "availability": "busy",
        "hide_from_freebusy": False,
    }
    assert fsm.apply(update)["code"] == 200

    stored = fsm.events[event["uid"]]
    assert stored["visibility"] == "public"
    assert stored["payload"]["visibility"] == "public"
    assert stored["payload"]["privacy"] == "public"
    assert stored["payload"]["availability"] == "free"
    assert stored["payload"]["hide_from_freebusy"] is True
    assert stored["payload"]["description"] == "Updated description"


def test_event_description_must_be_text():
    """Verify that event description must be text."""
    fsm = CalendarFSM()
    event = request()
    event["payload"]["description"] = {"text": "not a string"}

    result = fsm.apply(event)

    assert result["code"] == 422
    assert result["result"]["reason"] == "invalid_event_description"


def test_sync_limits_are_capped_and_snapshot_can_be_omitted_from_pages():
    """Verify that sync limits are capped and snapshot can be omitted from pages."""
    fsm = CalendarFSM()
    assert fsm.apply(request())["code"] == 200

    page = fsm.sync_for("alice", limit=1, include_snapshot=False)

    assert "snapshot" not in page
    with pytest.raises(ValueError, match="invalid_sync_limit"):
        fsm.sync(0, 1001)


def test_msg_id_deduplication_is_scoped_to_sender():
    """Verify that msg id deduplication is scoped to sender."""
    fsm = CalendarFSM()
    shared_msg_id = "01J00000000000000000000081"
    alice = request(msg_id=shared_msg_id)
    assert fsm.apply(alice)["code"] == 200

    bob = request(
        msg_id=shared_msg_id,
        sender="bob",
        uid="bob:01J00000000000000000000082",
    )
    assert fsm.apply(bob)["code"] == 200

    repeated_bob = request(
        msg_id=shared_msg_id,
        sender="bob",
        uid="bob:01J00000000000000000000083",
    )
    assert fsm.apply(repeated_bob)["deduplicated"] is True
    assert len(fsm.events) == 2
    assert fsm.applied_index == 2


def test_reanchor_applies_a_counter_and_clears_stale_counters():
    """Verify that reanchor applies a counter and clears stale counters."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    assert fsm.apply(proposal)["code"] == 200
    counter = request(
        msg_id="01J00000000000000000000084",
        sender="bob",
        uid=proposal["uid"],
        sequence=2,
    )
    counter["type"] = "COUNTER"
    counter["payload"] = {
        "proposed_start": "2026-11-21T12:00:00Z",
        "proposed_end": "2026-11-21T13:00:00Z",
    }
    assert fsm.apply(counter)["code"] == 200

    reanchor = request(
        msg_id="01J00000000000000000000085",
        uid=proposal["uid"],
        sequence=3,
    )
    reanchor["type"] = "REANCHOR"
    reanchor["payload"] = {"counter_user": "bob"}
    result = fsm.apply(reanchor)

    event = fsm.events[proposal["uid"]]
    assert result["code"] == 200
    assert event["sequence"] == 3
    assert event["state"] == "PROPOSED"
    assert event["payload"]["start"] == counter["payload"]["proposed_start"]
    assert fsm.counters.get(proposal["uid"]) is None
    assert fsm.attendance[proposal["uid"]] == {}


def test_decline_counter_removes_only_the_selected_proposal():
    """Verify that decline counter removes only the selected proposal."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }
    fsm.apply(proposal)
    for sequence, sender, msg_id in (
        (2, "bob", "01J00000000000000000000086"),
        (3, "carol", "01J00000000000000000000087"),
    ):
        counter = request(msg_id=msg_id, sender=sender, uid=proposal["uid"], sequence=sequence)
        counter["type"] = "COUNTER"
        counter["payload"] = {
            "proposed_start": "2026-11-21T12:00:00Z",
            "proposed_end": "2026-11-21T13:00:00Z",
        }
        assert fsm.apply(counter)["code"] == 200

    decline = request(
        msg_id="01J00000000000000000000088",
        uid=proposal["uid"],
        sequence=4,
    )
    decline["type"] = "DECLINECOUNTER"
    decline["payload"] = {"counter_user": "bob"}

    assert fsm.apply(decline)["code"] == 200
    assert set(fsm.counters[proposal["uid"]]) == {"carol"}
    assert fsm.events[proposal["uid"]]["sequence"] == 4


def test_editing_event_clears_old_counters():
    """Verify that editing event clears old counters."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    fsm.apply(proposal)
    fsm.counters[proposal["uid"]] = {"bob": {"proposed_start": "old"}}
    update = request(
        msg_id="01J00000000000000000000089",
        uid=proposal["uid"],
        sequence=2,
    )
    update["payload"] = {
        **proposal["payload"],
        "start": "2026-11-21T14:00:00Z",
        "end": "2026-11-21T15:00:00Z",
    }

    assert fsm.apply(update)["code"] == 200
    assert proposal["uid"] not in fsm.counters


def test_evaluate_expires_proposals_with_valid_system_time():
    """Verify that evaluate expires proposals with valid system time."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "deadline_utc": "2026-11-20T10:00:00Z",
        "participants": ["bob"],
    }
    assert fsm.apply(proposal)["code"] == 200
    fsm.counters[proposal["uid"]] = {"bob": {"proposed_start": "stale"}}
    evaluation = request(
        msg_id="01J00000000000000000000090",
        sender="system",
        uid="system:calendar",
        sequence=0,
    )
    evaluation["type"] = "EVALUATE"
    evaluation["key_id"] = ""
    evaluation["payload"] = {"now": "2026-11-21T00:00:00Z"}

    result = fsm.apply(evaluation)

    assert result["code"] == 200
    assert result["result"]["expired"] == [proposal["uid"]]
    assert fsm.events[proposal["uid"]]["state"] == "EXPIRED"
    assert fsm.events[proposal["uid"]]["sequence"] == 2
    assert proposal["uid"] not in fsm.counters


@pytest.mark.parametrize(
    "sender,payload,expected_reason",
    [
        ("alice", {"now": "2026-11-21T00:00:00Z"}, "system_command_only"),
        ("system", {"now": "not-a-date"}, "invalid_evaluation_time"),
    ],
)
def test_evaluate_rejects_non_system_or_invalid_time(sender, payload, expected_reason):
    """Verify that evaluate rejects non system or invalid time."""
    fsm = CalendarFSM()
    evaluation = request(
        msg_id="01J00000000000000000000091",
        sender=sender,
        uid="system:calendar",
        sequence=0,
    )
    evaluation["type"] = "EVALUATE"
    evaluation["key_id"] = ""
    evaluation["payload"] = payload

    result = fsm.apply(evaluation)

    assert result["code"] in (403, 422)
    assert result["result"]["reason"] == expected_reason
    assert fsm.applied_index == 0


def test_event_visibility_matrix_for_owner_details_edit_and_freebusy():
    """Cover owner, details, edit, and freebusy visibility branches."""
    private = {
        "uid": "alice:private",
        "organizer": "alice",
        "kind": "personal",
        "participants": [],
        "visibility": "private",
        "payload": {
            "calendar_id": "personal",
            "title": "Secret",
            "description": "Hidden",
            "location": "Hidden",
            "start": "2026-11-21T10:00:00Z",
            "end": "2026-11-21T11:00:00Z",
            "visibility": "private",
        },
    }
    public = {
        **private,
        "uid": "alice:public",
        "visibility": "public",
        "payload": {
            **private["payload"],
            "visibility": "public",
            "title": "Public",
        },
    }
    shares = {
        "alice": {
            "personal": {
                "users": ["bob", "carol", "dave"],
                "permissions": {
                    "bob": "details",
                    "carol": "edit",
                    "dave": "freebusy",
                },
            }
        }
    }

    owner_view = fsm_module.event_view_for_user(private, "alice", shares)
    assert owner_view["payload"]["title"] == "Secret"
    for recipient in ("bob", "carol"):
        masked = fsm_module.masked_event_view_for_user(private, recipient, shares)
        assert masked["is_private"] is True
        assert not {"title", "description", "location"} & set(masked)
    private_free = {
        **private,
        "payload": {
            **private["payload"],
            "availability": "free",
        },
    }
    for recipient in ("bob", "carol"):
        masked = fsm_module.masked_event_view_for_user(private_free, recipient, shares)
        assert masked["availability"] == "available"
        assert masked["is_private"] is True
        assert masked["permission"] in ("details", "edit")
    freebusy = fsm_module.freebusy_event_view_for_user(private, "dave", shares)
    assert freebusy["masked"] is True
    assert freebusy["permission"] == "freebusy"
    assert "title" not in freebusy

    bob_public = fsm_module.event_view_for_user(public, "bob", shares)
    assert bob_public["payload"]["title"] == "Public"
    dave_public = fsm_module.freebusy_event_view_for_user(public, "dave", shares)
    assert dave_public["masked"] is True


@pytest.mark.parametrize(
    "payload",
    [
        {"visibility": "restricted"},
        {"start": "2026-11-21T10:00:00", "end": "2026-11-21T11:00:00Z"},
        {"start": "2026-11-21T11:00:00Z", "end": "2026-11-21T10:00:00Z"},
        {"start": "2026-11-21T10:00:00Z"},
    ],
)
def test_invalid_event_visibility_or_time_window_is_rejected(payload):
    """Verify that invalid event visibility or time window is rejected."""
    fsm = CalendarFSM()
    event = request()
    event["payload"] = payload

    result = fsm.apply(event)

    assert result["code"] == 422
    assert fsm.applied_index == 0
    assert fsm.events == {}


def test_decline_rejects_group_and_stops_counting_it_as_busy():
    """Verify that decline rejects group and stops counting it as busy."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }
    fsm.apply(proposal)

    reply = request(
        msg_id="01J00000000000000000000020",
        sender="bob",
        uid=proposal["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "DECLINED"}
    result = fsm.apply(reply)

    assert result["code"] == 200
    assert result["result"]["partstat"] == "DECLINED"
    assert fsm.events[proposal["uid"]]["state"] == "NOT_CONFIRMED"
    assert fsm.availability(
        ["bob"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["users"]["bob"] == "available"


def test_attendee_cannot_accept_when_they_have_a_busy_window():
    """Verify that attendee cannot accept when they have a busy window."""
    fsm = CalendarFSM()
    busy = request(sender="bob")
    busy["type"] = "BUSY_UPDATE"
    busy["payload"] = {
        "pub_seq": 1,
        "windows": [
            {
                "start": "2026-11-21T10:00:00Z",
                "end": "2026-11-21T11:00:00Z",
                "availability": "busy",
            }
        ],
    }
    fsm.apply(busy)

    proposal = request(
        msg_id="01J00000000000000000000021",
        uid="alice:01J00000000000000000000022",
    )
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    fsm.apply(proposal)
    reply = request(
        msg_id="01J00000000000000000000023",
        sender="bob",
        uid=proposal["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}

    result = fsm.apply(reply)

    assert result["code"] == 409
    assert result["result"]["reason"] == "attendee_schedule_conflict"
    assert fsm.attendance[proposal["uid"]] == {}


def test_event_update_reopens_group_and_resets_previous_acceptances():
    """Verify that event update reopens group and resets previous acceptances."""
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    fsm.apply(proposal)

    reply = request(
        msg_id="01J00000000000000000000024",
        sender="bob",
        uid=proposal["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    fsm.apply(reply)
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    update = request(
        msg_id="01J00000000000000000000025",
        sequence=2,
        uid=proposal["uid"],
    )
    update["payload"] = {
        "start": "2026-11-21T12:00:00Z",
        "end": "2026-11-21T13:00:00Z",
        "participants": ["bob"],
        "visibility": "public",
    }

    result = fsm.apply(update)

    assert result["code"] == 200
    event = fsm.events[proposal["uid"]]
    assert event["state"] == "PROPOSED"
    assert event["visibility"] == "public"
    assert fsm.attendance[proposal["uid"]] == {}


def test_non_time_event_updates_preserve_group_confirmation():
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "title": "Planificación",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    fsm.apply(proposal)

    reply = request(
        msg_id="01J00000000000000000000026",
        sender="bob",
        uid=proposal["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    fsm.apply(reply)
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    update = request(
        msg_id="01J00000000000000000000027",
        sequence=2,
        uid=proposal["uid"],
    )
    update["payload"] = {
        "kind": "group",
        "title": "Planificación actualizada",
        "description": "Agenda revisada",
        "location": "Sala Atlas",
        "calendar_id": "work",
        "start": "2026-11-21T10:00:00.000Z",
        "end": "2026-11-21T11:00:00.000Z",
        "participants": ["bob"],
    }

    result = fsm.apply(update)

    assert result["code"] == 200
    assert result["result"]["state"] == "CONFIRMED"
    assert fsm.attendance[proposal["uid"]] == {"bob": "ACCEPTED"}


def test_adding_participant_reopens_confirmed_group():
    fsm = CalendarFSM()
    proposal = request()
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    fsm.apply(proposal)

    reply = request(
        msg_id="01J00000000000000000000028",
        sender="bob",
        uid=proposal["uid"],
    )
    reply["type"] = "REPLY"
    reply["payload"] = {"partstat": "ACCEPTED"}
    fsm.apply(reply)
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    update = request(
        msg_id="01J00000000000000000000029",
        sequence=2,
        uid=proposal["uid"],
    )
    update["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }

    result = fsm.apply(update)

    assert result["code"] == 200
    assert result["result"]["state"] == "PROPOSED"
    assert fsm.attendance[proposal["uid"]] == {}
