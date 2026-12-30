"""Tests fsm behavior and its edge cases."""
import copy  # Imports copy for implementation support

import pytest  # Imports pytest for implementation support

from server.ray_app import fsm as fsm_module  # Imports fsm from server.ray_app for implementation support
from server.ray_app.fsm import CalendarFSM  # Imports CalendarFSM from server.ray_app.fsm for implementation support
from server.ray_app.state import CalendarState  # Imports CalendarState from server.ray_app.state for implementation support


def request(msg_id="01J00000000000000000000000", sequence=1, sender="alice", uid=None):
    """Build a calendar request command for state-machine tests."""
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    command = request(
        msg_id=f"response:{owner}:{calendar}:{recipient}",
        sender=recipient,
        uid=f"{owner}:calendar:{calendar}",
    )
    # 1. Update or initialize state
    command["type"] = "RESPOND_CALENDAR_SHARE"
    # 2. Update or initialize state
    command["payload"] = {
        "owner": owner,
        "calendar": calendar,
        "response": "ACCEPTED",
    }
    # 3. Validate the expected condition
    assert fsm.apply(command)["code"] == 200


def test_request_and_snapshot_replay():
    """Verify that request and snapshot replay."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    first = fsm.apply(request())
    # 2. Validate the expected condition
    assert first["code"] == 200
    # 3. Update or initialize state
    snapshot = fsm.snapshot()
    # 4. Update or initialize state
    replayed = CalendarFSM.from_snapshot(snapshot)
    # 5. Validate the expected condition
    assert replayed.snapshot() == snapshot

    # 6. Update or initialize state
    second = replayed.apply(request())
    # 7. Validate the expected condition
    assert second["deduplicated"] is True
    # 8. Validate the expected condition
    assert replayed.applied_index == 1


def test_snapshot_restore_keeps_current_seen_map_with_applied_index_msg_id():
    """Verify a message named applied_index is not mistaken for legacy data."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    command = request(msg_id="applied_index")
    # 2. Validate the expected condition
    assert fsm.apply(command)["code"] == 200

    # 3. Update or initialize state
    restored = CalendarFSM.from_snapshot(fsm.snapshot())

    # 4. Validate the expected condition
    assert restored.seen == fsm.seen
    # 5. Update or initialize state
    second = restored.apply(command)
    # 6. Validate the expected condition
    assert second["deduplicated"] is True
    # 7. Validate the expected condition
    assert restored.applied_index == 1


def test_snapshot_restore_migrates_legacy_flat_seen_map():
    """Verify legacy snapshots still restore their flat msg_id table."""
    # 0. Update or initialize state
    legacy_seen = {
        "01J00000000000000000000000": {
            "applied_index": 1,
            "result": {"ok": True},
        }
    }

    # 1. Update or initialize state
    restored = CalendarFSM.from_snapshot(
        {"seen": legacy_seen, "applied_index": 1}
    )

    # 2. Validate the expected condition
    assert restored.seen == {"*": legacy_seen}


def test_read_snapshot_omits_sync_history():
    """Verify that read snapshot omits sync history."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Validate the expected condition
    assert fsm.apply(request())["code"] == 200

    # 2. Update or initialize state
    snapshot = fsm.read_snapshot()

    # 3. Validate the expected condition
    assert "events" in snapshot
    # 4. Validate the expected condition
    assert "log" not in snapshot
    # 5. Validate the expected condition
    assert "seen" not in snapshot


def test_registered_accounts_are_replicated_in_snapshots():
    """Verify that registered accounts are replicated in snapshots."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    command = {
        "internal_type": "REGISTER_ACCOUNT",
        "user_id": "alice",
        "password_salt": "a" * 32,
        "password_hash": "b" * 64,
    }

    # 2. Validate the expected condition
    assert fsm.apply(command)["code"] == 200
    # 3. Update or initialize state
    replayed = CalendarFSM.from_snapshot(fsm.snapshot())

    # 4. Validate the expected condition
    assert replayed.accounts == {
        "alice": {"password_salt": "a" * 32, "password_hash": "b" * 64}
    }
    # 5. Validate the expected condition
    assert replayed.apply({**command, "password_hash": "c" * 64})["code"] == 409
    # 6. Validate the expected condition
    assert replayed.applied_index == fsm.applied_index


def test_lone_surrogate_command_is_rejected_without_touching_the_log():
    """Verify that lone surrogate command is rejected without touching the log."""
    # 0. Update or initialize state
    state = CalendarState()
    # 1. Update or initialize state
    command = request()
    # 2. Update or initialize state
    command["group_id"] = "\ud800"

    # 3. Update or initialize state
    result = state.apply(command)

    # 4. Validate the expected condition
    assert result["code"] == 422
    # 5. Validate the expected condition
    assert state.fsm.applied_index == 0
    # 6. Validate the expected condition
    assert state.fsm.log == []


def test_system_identity_cannot_be_registered():
    """Verify that system identity cannot be registered."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    command = {
        "internal_type": "REGISTER_ACCOUNT",
        "user_id": "system",
        "password_salt": "a" * 32,
        "password_hash": "b" * 64,
    }

    # 2. Update or initialize state
    result = fsm.apply(command)

    # 3. Validate the expected condition
    assert result["code"] == 422
    # 4. Validate the expected condition
    assert result["result"]["reason"] == "invalid_account"
    # 5. Validate the expected condition
    assert "system" not in fsm.accounts
    # 6. Validate the expected condition
    assert fsm.applied_index == 0


def test_unordered_creation_does_not_consume_index():
    """Verify that unordered creation does not consume index."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    result = fsm.apply(request(sequence=2))
    # 2. Validate the expected condition
    assert result["code"] == 409
    # 3. Validate the expected condition
    assert fsm.applied_index == 0
    # 4. Validate the expected condition
    assert fsm.snapshot()["events"] == {}


def _event_and_mutator(command_type):
    """Build an event and a function that updates its state."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
        "confirmation_rule": "ORGANIZER",
    }
    # 3. Execute the operation
    fsm.apply(proposal)
    # 4. Apply conditional handling
    if command_type == "REOPEN":
        fsm.events[proposal["uid"]]["state"] = "CONFIRMED"
    # 5. Update or initialize state
    command = request(
        msg_id="01J00000000000000000000042",
        sender="bob" if command_type == "COUNTER" else "alice",
        uid=proposal["uid"],
        sequence=1,
    )
    # 6. Update or initialize state
    command["type"] = command_type
    # 7. Update or initialize state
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
    # 8. Return the prepared result
    return fsm, proposal, command


@pytest.mark.parametrize("command_type", ["CANCEL", "CLOSE_POLL", "REOPEN", "COUNTER"])
def test_mutating_commands_reject_stale_sequences(command_type):
    """Verify that mutating commands reject stale sequences."""
    # 0. Update or initialize state
    fsm, proposal, command = _event_and_mutator(command_type)

    # 1. Update or initialize state
    result = fsm.apply(command)

    # 2. Validate the expected condition
    assert result["code"] == 409
    # 3. Validate the expected condition
    assert result["result"]["reason"] == "stale_sequence"
    # 4. Validate the expected condition
    assert fsm.events[proposal["uid"]]["sequence"] == 1
    # 5. Validate the expected condition
    assert fsm.applied_index == 1
    # 6. Validate the expected condition
    assert proposal["uid"] not in fsm.counters


@pytest.mark.parametrize("command_type", ["CANCEL", "CLOSE_POLL", "REOPEN", "COUNTER"])
def test_mutating_commands_advance_the_event_sequence(command_type):
    """Verify that mutating commands advance the event sequence."""
    # 0. Update or initialize state
    fsm, proposal, command = _event_and_mutator(command_type)
    # 1. Apply conditional handling
    if command_type == "REOPEN":
        fsm.events[proposal["uid"]]["state"] = "CONFIRMED"
    # 2. Update or initialize state
    command["sequence"] = 2

    # 3. Update or initialize state
    result = fsm.apply(command)

    # 4. Validate the expected condition
    assert result["code"] == 200
    # 5. Validate the expected condition
    assert fsm.events[proposal["uid"]]["sequence"] == 2


def test_stale_request_update_is_an_explicit_conflict():
    """Verify that stale request update is an explicit conflict."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    original = request()
    # 2. Validate the expected condition
    assert fsm.apply(original)["code"] == 200

    # 3. Update or initialize state
    stale = request(
        msg_id="01J00000000000000000000043",
        sequence=1,
        uid=original["uid"],
    )
    # 4. Update or initialize state
    result = fsm.apply(stale)

    # 5. Validate the expected condition
    assert result["code"] == 409
    # 6. Validate the expected condition
    assert result["result"]["reason"] == "stale_sequence"
    # 7. Validate the expected condition
    assert fsm.events[original["uid"]]["sequence"] == 1


def test_group_replies_confirm_after_all_attendees_accept():
    """Verify that group replies confirm after all attendees accept."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "title": "Planificación",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }
    # 3. Validate the expected condition
    assert fsm.apply(proposal)["result"]["state"] == "PROPOSED"

    # 4. Iterate through the items
    for sender, msg_id in (("bob", "01J00000000000000000000005"), ("carol", "01J00000000000000000000006")):
        reply = request(msg_id=msg_id, sender=sender, uid=proposal["uid"])
        reply["type"] = "REPLY"
        reply["payload"] = {"partstat": "ACCEPTED"}
        assert fsm.apply(reply)["code"] == 200

    # 5. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"


def test_majority_confirmation_uses_the_selected_rule():
    """Verify that majority confirmation uses the selected rule."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol", "dave"],
        "confirmation_rule": "MAJORITY",
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Iterate through the items
    for sender, msg_id in (
        ("bob", "01J00000000000000000000031"),
        ("carol", "01J00000000000000000000032"),
    ):
        reply = request(msg_id=msg_id, sender=sender, uid=proposal["uid"])
        reply["type"] = "REPLY"
        reply["payload"] = {"partstat": "ACCEPTED"}
        fsm.apply(reply)

    # 5. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"


def test_counter_clears_replies_to_the_previous_time():
    """Verify that counter clears replies to the previous time."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
        "confirmation_rule": "ALL",
    }
    # 3. Validate the expected condition
    assert fsm.apply(proposal)["code"] == 200

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000071", sender="bob", uid=proposal["uid"]
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 7. Validate the expected condition
    assert fsm.apply(reply)["code"] == 200
    # 8. Validate the expected condition
    assert fsm.attendance[proposal["uid"]]["bob"] == "ACCEPTED"

    # 9. Update or initialize state
    counter = request(
        msg_id="01J00000000000000000000072",
        sender="carol",
        uid=proposal["uid"],
        sequence=2,
    )
    # 10. Update or initialize state
    counter["type"] = "COUNTER"
    # 11. Update or initialize state
    counter["payload"] = {
        "proposed_start": "2026-11-21T12:00:00Z",
        "proposed_end": "2026-11-21T13:00:00Z",
    }
    # 12. Validate the expected condition
    assert fsm.apply(counter)["code"] == 200

    # The old acceptance does not confirm the new time.
    # 13. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {}
    # 14. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "PROPOSED"

    # 15. Update or initialize state
    stale = request(
        msg_id="01J00000000000000000000073",
        sender="bob",
        uid=proposal["uid"],
        sequence=1,
    )
    # 16. Update or initialize state
    stale["type"] = "REPLY"
    # 17. Update or initialize state
    stale["payload"] = {"partstat": "ACCEPTED"}
    # 18. Update or initialize state
    result = fsm.apply(stale)
    # 19. Validate the expected condition
    assert result["code"] == 409
    # 20. Validate the expected condition
    assert result["result"]["reason"] == "stale_sequence"


def test_personal_privacy_controls_freebusy_without_hiding_organizer_conflicts():
    """Verify that personal privacy controls freebusy without hiding organizer conflicts."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    event = request()
    # 2. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "availability": "busy",
        "hide_from_freebusy": True,
    }
    # 3. Execute the operation
    fsm.apply(event)

    # 4. Update or initialize state
    result = fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "alice"
    )
    # 5. Validate the expected condition
    assert result["users"] == {"alice": "busy"}
    # 6. Validate the expected condition
    assert fsm.availability(
        ["alice"],
        "2026-11-21T10:00:00Z",
        "2026-11-21T11:00:00Z",
        "alice",
        event["uid"],
    )["users"] == {"alice": "available"}
    # Sin un calendario compartido, otro usuario no ve ni siquiera el ocupado.
    # 7. Validate the expected condition
    assert fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )["users"] == {}

    # 8. Update or initialize state
    share = request(msg_id="01J00000000000000000000021", sequence=2)
    # 9. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 10. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "freebusy",
    }
    # 11. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 12. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 13. Update or initialize state
    external_result = fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )
    # 14. Validate the expected condition
    assert external_result["users"] == {"alice": "available"}
    # 15. Validate the expected condition
    assert fsm.conflicts(
        "alice", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]


def test_calendar_editor_can_exclude_accepted_meeting_from_availability():
    """Verify an accepted meeting does not conflict with its editor's own change."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:group"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": "edit",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "group", "bob")

    # 7. Update or initialize state
    meeting = request(
        msg_id="01J00000000000000000000023",
        uid="alice:meeting:accepted",
    )
    # 8. Update or initialize state
    meeting["payload"] = {
        "kind": "group",
        "calendar_id": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 9. Validate the expected condition
    assert fsm.apply(meeting)["code"] == 200
    # 10. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000022",
        sender="bob",
        uid=meeting["uid"],
    )
    # 11. Update or initialize state
    reply["type"] = "REPLY"
    # 12. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 13. Validate the expected condition
    assert fsm.apply(reply)["code"] == 200

    # 14. Update or initialize state
    window = ("2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z")
    # 15. Validate the expected condition
    assert fsm.availability(["bob"], *window, "bob")["users"] == {"bob": "busy"}
    # 16. Validate the expected condition
    assert fsm.availability(
        ["bob"], *window, "bob", meeting["uid"]
    )["users"] == {"bob": "available"}
    # 17. Use resources within a scoped context
    with pytest.raises(ValueError, match="invalid_excluded_event"):
        fsm.availability(["bob"], *window, "carol", meeting["uid"])


def test_organizer_can_close_and_reopen_poll_and_counters_sync():
    """Verify that organizer can close and reopen poll and counters sync."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
        "confirmation_rule": "ORGANIZER",
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Update or initialize state
    counter = request(
        msg_id="01J00000000000000000000033",
        sender="bob",
        uid=proposal["uid"],
    )
    # 5. Update or initialize state
    counter["type"] = "COUNTER"
    # 6. Update or initialize state
    counter["payload"] = {
        "proposed_start": "2026-11-21T12:00:00Z",
        "proposed_end": "2026-11-21T13:00:00Z",
    }
    # 7. Update or initialize state
    counter["sequence"] = 2
    # 8. Validate the expected condition
    assert fsm.apply(counter)["code"] == 200
    # 9. Validate the expected condition
    assert fsm.sync_for("alice")["snapshot"]["counters"][proposal["uid"]]["bob"] == counter["payload"]

    # 10. Update or initialize state
    close = request(msg_id="01J00000000000000000000034", uid=proposal["uid"])
    # 11. Update or initialize state
    close["type"] = "CLOSE_POLL"
    # 12. Update or initialize state
    close["sequence"] = 3
    # 13. Update or initialize state
    close["payload"] = {}
    # 14. Validate the expected condition
    assert fsm.apply(close)["result"]["state"] == "CONFIRMED"

    # 15. Update or initialize state
    reopen = request(msg_id="01J00000000000000000000035", uid=proposal["uid"])
    # 16. Update or initialize state
    reopen["type"] = "REOPEN"
    # 17. Update or initialize state
    reopen["sequence"] = 4
    # 18. Update or initialize state
    reopen["payload"] = {"reask": True}
    # 19. Validate the expected condition
    assert fsm.apply(reopen)["result"]["state"] == "PROPOSED"
    # 20. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {}


def test_personal_event_cannot_be_reopened():
    """Describe what test_personal_event_cannot_be_reopened function does.
    """
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    event = request()
    # 2. Update or initialize state
    event["payload"] = {"kind": "personal", "title": "Cita personal"}
    # 3. Validate the expected condition
    assert fsm.apply(event)["result"]["state"] == "CONFIRMED"

    # 4. Update or initialize state
    reopen = request(
        msg_id="01J00000000000000000000036",
        sequence=2,
        uid=event["uid"],
    )
    # 5. Update or initialize state
    reopen["type"] = "REOPEN"
    # 6. Update or initialize state
    reopen["payload"] = {"reask": True}

    # 7. Update or initialize state
    result = fsm.apply(reopen)

    # 8. Validate the expected condition
    assert result["result"]["reason"] == "poll_not_supported_for_personal_event"
    # 9. Validate the expected condition
    assert fsm.events[event["uid"]]["state"] == "CONFIRMED"
    # 10. Validate the expected condition
    assert fsm.events[event["uid"]]["sequence"] == 1


def test_hidden_private_event_with_details_share_remains_masked():
    """A details share does not expose a private event when availability is hidden."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(
        msg_id="01J00000000000000000000054",
        uid="alice:hidden-private",
    )
    # 8. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado normal",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "private",
        "hide_from_freebusy": True,
    }
    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 10. Update or initialize state
    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    # 11. Validate the expected condition
    assert viewer_event["masked"] is True
    # 12. Validate the expected condition
    assert viewer_event["is_private"] is True
    # 13. Validate the expected condition
    assert "title" not in viewer_event
    # 14. Validate the expected condition
    assert "payload" not in viewer_event
    # 15. Validate the expected condition
    assert "availability_hidden" not in viewer_event


def test_hidden_private_event_cannot_be_edited_by_calendar_editor():
    """A private event with hidden availability remains non-editable when shared."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "edit",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(
        msg_id="01J00000000000000000000057",
        uid="alice:hidden-private-edit",
    )
    # 8. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado normal",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "private",
        "hide_from_freebusy": True,
    }
    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 10. Update or initialize state
    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    # 11. Validate the expected condition
    assert viewer_event["masked"] is True
    # 12. Validate the expected condition
    assert viewer_event["is_private"] is True

    # 13. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000056",
        sender="bob",
        sequence=2,
        uid=event["uid"],
    )
    # 14. Update or initialize state
    update["payload"] = {"kind": "personal", "title": "No autorizado"}
    # 15. Validate the expected condition
    assert fsm.apply(update)["code"] == 403


def test_public_hidden_availability_keeps_details_and_marks_availability_unknown():
    """Public event details remain visible without revealing availability."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(
        msg_id="01J00000000000000000000057",
        uid="alice:hidden-public",
    )
    # 8. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Pasear al Perro",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "public",
        "hide_from_freebusy": True,
    }
    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 10. Update or initialize state
    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    # 11. Validate the expected condition
    assert viewer_event["payload"]["title"] == "Pasear al Perro"
    # 12. Validate the expected condition
    assert viewer_event["availability_hidden"] is True
    # 13. Validate the expected condition
    assert "availability" not in viewer_event["payload"]
    # 14. Validate the expected condition
    assert "hide_from_freebusy" not in viewer_event["payload"]


@pytest.mark.parametrize("permission", ["details", "edit"])
@pytest.mark.parametrize(
    ("event_availability", "expected"),
    [("free", "available"), ("busy", "busy")],
)
def test_shared_public_details_include_event_availability(permission, event_availability, expected):
    """Public details shares include availability outside the owner-only payload."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": permission,
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(
        msg_id="01J00000000000000000000058",
        uid=f"alice:public-{permission}-{event_availability}",
    )
    # 8. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Evento público",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
        "visibility": "public",
        "availability": event_availability,
    }
    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 10. Update or initialize state
    viewer_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    # 11. Validate the expected condition
    assert viewer_event["availability"] == expected
    # 12. Validate the expected condition
    assert "availability" not in viewer_event["payload"]


def test_accepted_participant_keeps_event_details_with_freebusy_share():
    """A calendar free-busy share must not mask a participant's own invitation."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    event = request(
        msg_id="01J00000000000000000000180",
        uid="alice:meeting:accepted",
    )
    # 2. Update or initialize state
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
    # 3. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000181",
        sender="bob",
        uid=event["uid"],
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 7. Validate the expected condition
    assert fsm.apply(reply)["code"] == 200

    # 8. Update or initialize state
    share = request(
        msg_id="01J00000000000000000000182",
        uid="alice:calendar:group",
    )
    # 9. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 10. Update or initialize state
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": "freebusy",
    }
    # 11. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 12. Execute the operation
    accept_calendar_share(fsm, "alice", "group", "bob")

    # 13. Update or initialize state
    sync = fsm.sync_for("bob")
    # 14. Update or initialize state
    snapshot_event = sync["snapshot"]["events"][event["uid"]]
    # 15. Validate the expected condition
    assert snapshot_event.get("masked") is not True
    # 16. Validate the expected condition
    assert snapshot_event["participants"] == ["bob"]
    # 17. Validate the expected condition
    assert snapshot_event["payload"]["title"] == "¡CAMPEONATO FIFA!!"
    # 18. Validate the expected condition
    assert snapshot_event["payload"]["description"] == "Detalles de la reunión"
    # 19. Validate the expected condition
    assert sync["snapshot"]["attendance"][event["uid"]]["bob"] == "ACCEPTED"

    # 20. Update or initialize state
    incremental_event = next(
        entry["event"]
        for entry in sync["entries"]
        if entry["command"]["uid"] == event["uid"]
    )
    # 21. Validate the expected condition
    assert incremental_event.get("masked") is not True
    # 22. Validate the expected condition
    assert incremental_event["payload"]["title"] == "¡CAMPEONATO FIFA!!"


def test_calendar_share_controls_private_visibility_and_edit_access():
    """Verify that calendar share controls private visibility and edit access."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(msg_id="01J00000000000000000000036")
    # 8. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "visibility": "private",
    }
    # 9. Execute the operation
    fsm.apply(event)
    # 10. Update or initialize state
    owner_snapshot = fsm.sync_for("alice")["snapshot"]
    # 11. Update or initialize state
    owner_event = owner_snapshot["events"][event["uid"]]
    # 12. Validate the expected condition
    assert owner_event["payload"]["title"] == "Privado"
    # 13. Validate the expected condition
    assert owner_event["payload"]["start"] == "2026-11-21T10:00:00Z"
    # 14. Validate the expected condition
    assert owner_event["payload"]["end"] == "2026-11-21T11:00:00Z"
    # 15. Update or initialize state
    bob_snapshot = fsm.sync_for("bob")["snapshot"]
    # 16. Validate the expected condition
    assert event["uid"] in bob_snapshot["events"]
    # 17. Validate the expected condition
    assert bob_snapshot["calendar_shares"][0]["users"] == ["bob"]
    # 18. Update or initialize state
    bob_event = bob_snapshot["events"][event["uid"]]
    # 19. Validate the expected condition
    assert bob_event["masked"] is True
    # 20. Validate the expected condition
    assert bob_event["is_private"] is True
    # 21. Validate the expected condition
    assert "title" not in bob_event
    # 22. Validate the expected condition
    assert "description" not in bob_event
    # 23. Validate the expected condition
    assert "location" not in bob_event

    # 24. Update or initialize state
    share["msg_id"] = "01J00000000000000000000037"
    # 25. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "edit",
    }
    # 26. Execute the operation
    fsm.apply(share)
    # 27. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000038",
        sender="bob",
        sequence=2,
        uid=event["uid"],
    )
    # 28. Update or initialize state
    update["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Actualizado por Bob",
        "start": "2026-11-21T12:00:00Z",
        "end": "2026-11-21T13:00:00Z",
        "visibility": "private",
    }
    # 29. Validate the expected condition
    assert fsm.apply(update)["code"] == 200
    # 30. Validate the expected condition
    assert fsm.events[event["uid"]]["payload"]["title"] == "Actualizado por Bob"

    # 31. Update or initialize state
    cancel = request(
        msg_id="01J00000000000000000000039",
        sender="bob",
        uid=event["uid"],
        sequence=3,
    )
    # 32. Update or initialize state
    cancel["type"] = "CANCEL"
    # 33. Validate the expected condition
    assert fsm.apply(cancel)["code"] == 200
    # 34. Validate the expected condition
    assert fsm.events[event["uid"]]["state"] == "CANCELLED"


def test_calendar_share_removes_recipient_access():
    """Removing a recipient revokes their calendar access immediately."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob", "patricia"],
        "permissions": {"bob": "edit", "patricia": "details"},
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")
    # 7. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "patricia")

    # 8. Update or initialize state
    share["msg_id"] = "01J00000000000000000000037"
    # 9. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["patricia"],
        "permissions": {"patricia": "details"},
    }
    # 10. Validate the expected condition
    assert fsm.apply(share)["code"] == 200

    # 11. Update or initialize state
    bob_share = fsm.sync_for("bob")["snapshot"]["calendar_shares"]
    # 12. Update or initialize state
    patricia_share = fsm.sync_for("patricia")["snapshot"]["calendar_shares"]
    # 13. Validate the expected condition
    assert all(share["calendar"] != "personal" for share in bob_share)
    # 14. Validate the expected condition
    assert any(share["calendar"] == "personal" for share in patricia_share)


def test_calendar_share_requires_recipient_acceptance():
    """Describe what test_calendar_share_requires_recipient_acceptance function does.
    """
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob", "carol"],
        "permissions": {"bob": "details", "carol": "edit"},
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200

    # 6. Update or initialize state
    event = request(msg_id="01J00000000000000000000190", uid="alice:private-calendar-event")
    # 7. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Evento privado",
        "start": "2026-12-24T10:00:00Z",
        "end": "2026-12-24T11:00:00Z",
        "visibility": "private",
    }
    # 8. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 9. Update or initialize state
    alice_snapshot = fsm.sync_for("alice")["snapshot"]
    # 10. Update or initialize state
    bob_snapshot = fsm.sync_for("bob")["snapshot"]
    # 11. Validate the expected condition
    assert alice_snapshot["calendar_shares"][0]["users"] == []
    # 12. Validate the expected condition
    assert alice_snapshot["calendar_shares"][0]["pending_users"] == ["bob", "carol"]
    # 13. Validate the expected condition
    assert bob_snapshot["calendar_shares"] == []
    # 14. Validate the expected condition
    assert event["uid"] not in bob_snapshot["events"]
    # 15. Validate the expected condition
    assert bob_snapshot["calendar_invitations"] == [
        {"owner": "alice", "calendar": "personal", "permission": "details"}
    ]

    # 16. Update or initialize state
    unauthorized = request(
        msg_id="response:alice:personal:mallory",
        sender="mallory",
        uid="alice:calendar:personal",
    )
    # 17. Update or initialize state
    unauthorized["type"] = "RESPOND_CALENDAR_SHARE"
    # 18. Update or initialize state
    unauthorized["payload"] = {
        "owner": "alice",
        "calendar": "personal",
        "response": "ACCEPTED",
    }
    # 19. Validate the expected condition
    assert fsm.apply(unauthorized)["code"] == 409

    # 20. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")
    # 21. Update or initialize state
    bob_snapshot = fsm.sync_for("bob")["snapshot"]
    # 22. Validate the expected condition
    assert bob_snapshot["calendar_invitations"] == []
    # 23. Validate the expected condition
    assert bob_snapshot["calendar_shares"][0]["users"] == ["bob"]
    # 24. Validate the expected condition
    assert event["uid"] in bob_snapshot["events"]
    # 25. Validate the expected condition
    assert fsm.sync_for("alice")["snapshot"]["calendar_shares"][0]["users"] == ["bob"]
    # 26. Validate the expected condition
    assert fsm.sync_for("alice")["snapshot"]["calendar_shares"][0]["pending_users"] == ["carol"]

    # 27. Update or initialize state
    decline = request(
        msg_id="response:alice:personal:carol",
        sender="carol",
        uid="alice:calendar:personal",
    )
    # 28. Update or initialize state
    decline["type"] = "RESPOND_CALENDAR_SHARE"
    # 29. Update or initialize state
    decline["payload"] = {
        "owner": "alice",
        "calendar": "personal",
        "response": "DECLINED",
    }
    # 30. Validate the expected condition
    assert fsm.apply(decline)["code"] == 200
    # 31. Validate the expected condition
    assert fsm.sync_for("carol")["snapshot"]["calendar_invitations"] == []
    # 32. Validate the expected condition
    assert fsm.sync_for("alice")["snapshot"]["calendar_shares"][0].get("pending_users", []) == []


def test_calendar_share_supports_per_user_permissions():
    """Each recipient can have a different calendar permission."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob", "patricia"],
        "permissions": {
            "bob": "edit",
            "patricia": "details",
        },
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")
    # 7. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "patricia")

    # 8. Update or initialize state
    event = request(msg_id="01J00000000000000000000036")
    # 9. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "personal",
        "title": "Privado",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "visibility": "private",
    }
    # 10. Execute the operation
    fsm.apply(event)

    # 11. Update or initialize state
    bob_update = request(
        msg_id="01J00000000000000000000037",
        sender="bob",
        sequence=2,
        uid=event["uid"],
    )
    # 12. Update or initialize state
    bob_update["payload"] = {
        "kind": "personal",
        "title": "Editado por Bob",
        "start": "2026-11-21T12:00:00Z",
        "end": "2026-11-21T13:00:00Z",
        "visibility": "private",
    }
    # 13. Validate the expected condition
    assert fsm.apply(bob_update)["code"] == 200

    # 14. Update or initialize state
    patricia_update = request(
        msg_id="01J00000000000000000000038",
        sender="patricia",
        sequence=2,
        uid=event["uid"],
    )
    # 15. Update or initialize state
    patricia_update["payload"] = {
        "kind": "personal",
        "title": "Intento de Patricia",
        "start": "2026-11-21T14:00:00Z",
        "end": "2026-11-21T15:00:00Z",
        "visibility": "private",
    }
    # 16. Validate the expected condition
    assert fsm.apply(patricia_update)["code"] == 403


def test_custom_calendar_share_controls_event_visibility_and_edit_access():
    """Verify that custom calendar share controls event visibility and edit access."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    custom_calendar_id = "custom-calendar-123"
    # 2. Update or initialize state
    share = request()
    # 3. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 4. Update or initialize state
    share["uid"] = f"alice:calendar:{custom_calendar_id}"
    # 5. Update or initialize state
    share["payload"] = {
        "calendar": custom_calendar_id,
        "users": ["bob"],
        "permission": "details",
    }
    # 6. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 7. Execute the operation
    accept_calendar_share(fsm, "alice", custom_calendar_id, "bob")

    # 8. Update or initialize state
    shared_event = request(
        msg_id="01J00000000000000000000040",
        uid="alice:custom-event",
    )
    # 9. Update or initialize state
    shared_event["payload"] = {
        "kind": "personal",
        "title": "Capa compartida",
        "calendar_id": custom_calendar_id,
    }
    # 10. Validate the expected condition
    assert fsm.apply(shared_event)["code"] == 200

    # 11. Update or initialize state
    private_event = request(
        msg_id="01J00000000000000000000041",
        uid="alice:private-event",
    )
    # 12. Update or initialize state
    private_event["payload"] = {"kind": "personal", "title": "Otra capa"}
    # 13. Validate the expected condition
    assert fsm.apply(private_event)["code"] == 200
    # 14. Validate the expected condition
    assert set(fsm.sync_for("bob")["snapshot"]["events"]) == {shared_event["uid"]}

    # 15. Update or initialize state
    view_only_update = request(
        msg_id="01J00000000000000000000042",
        sender="bob",
        sequence=2,
        uid=shared_event["uid"],
    )
    # 16. Update or initialize state
    view_only_update["payload"] = {
        "kind": "personal",
        "title": "No autorizado",
        "calendar_id": custom_calendar_id,
    }
    # 17. Validate the expected condition
    assert fsm.apply(view_only_update)["code"] == 403

    # 18. Update or initialize state
    share["msg_id"] = "01J00000000000000000000043"
    # 19. Update or initialize state
    share["payload"]["permission"] = "edit"
    # 20. Validate the expected condition
    assert fsm.apply(share)["code"] == 200

    # 21. Update or initialize state
    edit = request(
        msg_id="01J00000000000000000000044",
        sender="bob",
        sequence=2,
        uid=shared_event["uid"],
    )
    # 22. Update or initialize state
    edit["payload"] = {
        "kind": "personal",
        "title": "Editado en capa compartida",
        "calendar_id": custom_calendar_id,
    }
    # 23. Validate the expected condition
    assert fsm.apply(edit)["code"] == 200

    # 24. Update or initialize state
    private_edit = request(
        msg_id="01J00000000000000000000045",
        sender="bob",
        sequence=2,
        uid=private_event["uid"],
    )
    # 25. Update or initialize state
    private_edit["payload"] = {"kind": "personal", "title": "No autorizado"}
    # 26. Validate the expected condition
    assert fsm.apply(private_edit)["code"] == 403


def test_personal_calendar_share_includes_events_from_custom_calendars():
    """Personal calendar shares include personal events assigned to custom layers."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    personal_event = request(
        msg_id="01J00000000000000000000045",
        uid="alice:personal-event",
    )
    # 8. Update or initialize state
    personal_event["payload"] = {
        "kind": "personal",
        "title": "Calendario personal",
        "calendar_id": "personal",
    }
    # 9. Validate the expected condition
    assert fsm.apply(personal_event)["code"] == 200

    # 10. Update or initialize state
    custom_event = request(
        msg_id="01J00000000000000000000046",
        uid="alice:custom-event",
    )
    # 11. Update or initialize state
    custom_event["payload"] = {
        "kind": "personal",
        "title": "Otra capa",
        "calendar_id": "custom-calendar",
    }
    # 12. Validate the expected condition
    assert fsm.apply(custom_event)["code"] == 200

    # 13. Validate the expected condition
    assert set(fsm.sync_for("bob")["snapshot"]["events"]) == {
        personal_event["uid"],
        custom_event["uid"],
    }


def test_group_calendar_share_includes_legacy_group_event_without_calendar_id():
    """Legacy group events belong to the shared default group calendar."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:group"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "group", "bob")

    # 7. Update or initialize state
    group_event = request(
        msg_id="01J00000000000000000000047",
        uid="alice:legacy-group-event",
    )
    # 8. Update or initialize state
    group_event["payload"] = {
        "kind": "group",
        "title": "Reunión heredada",
        "start": "2026-12-24T10:00:00Z",
        "end": "2026-12-24T11:00:00Z",
        "participants": ["carol"],
    }
    # 9. Validate the expected condition
    assert fsm.apply(group_event)["code"] == 200
    fsm.events[group_event["uid"]]["state"] = "CONFIRMED"

    # 10. Update or initialize state
    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    # 11. Validate the expected condition
    assert bob_events[group_event["uid"]]["payload"]["title"] == "Reunión heredada"


def test_personal_calendar_share_includes_legacy_event_without_calendar_id():
    """Legacy personal events belong to the shared default personal calendar."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    personal_event = request(
        msg_id="01J00000000000000000000048",
        uid="alice:legacy-personal-event",
    )
    # 8. Update or initialize state
    personal_event["payload"] = {
        "kind": "personal",
        "title": "Evento personal heredado",
    }
    # 9. Validate the expected condition
    assert fsm.apply(personal_event)["code"] == 200

    # 10. Update or initialize state
    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    # 11. Validate the expected condition
    assert bob_events[personal_event["uid"]]["payload"]["title"] == "Evento personal heredado"


def test_legacy_personal_event_uses_payload_kind_for_default_calendar_share():
    """A legacy event without a top-level kind still uses the default calendar."""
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
        msg_id="01J00000000000000000000049",
        uid="alice:legacy-payload-kind-event",
    )
    event["payload"] = {
        "kind": "personal",
        "title": "Evento personal heredado",
    }
    assert fsm.apply(event)["code"] == 200
    fsm.events[event["uid"]].pop("kind")

    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert bob_events[event["uid"]]["payload"]["title"] == "Evento personal heredado"


@pytest.mark.parametrize(
    ("share_owner", "expected_permission"),
    [("bob", "details"), ("alice", "edit")],
)
def test_group_calendar_share_edit_requires_event_organizer(
    share_owner, expected_permission
):
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    group_event = request(
        msg_id="01J00000000000000000000048",
        uid="alice:participant-shared-event",
    )
    # 2. Update or initialize state
    group_event["payload"] = {
        "kind": "group",
        "calendar_id": "group",
        "participants": ["bob", "carol", "dave"],
        "title": "Reunión compartida por participante",
        "start": "2027-01-24T10:00:00Z",
        "end": "2027-01-24T11:00:00Z",
    }
    # 3. Validate the expected condition
    assert fsm.apply(group_event)["code"] == 200
    fsm.events[group_event["uid"]]["state"] = "CONFIRMED"
    # 4. Update or initialize state
    fsm.attendance[group_event["uid"]] = {
        "bob": "ACCEPTED",
        "carol": "ACCEPTED",
        "dave": "DECLINED",
    }

    # 5. Update or initialize state
    share = request(
        msg_id="01J00000000000000000000049",
        sender=share_owner,
        uid=f"{share_owner}:calendar:group",
    )
    # 6. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 7. Update or initialize state
    share["payload"] = {
        "calendar": "group",
        "users": ["erin"],
        "permission": "edit",
    }
    # 8. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 9. Execute the operation
    accept_calendar_share(fsm, share_owner, "group", "erin")

    # 10. Update or initialize state
    matching_shares = fsm_module.event_calendar_shares(
        fsm.events[group_event["uid"]],
        fsm.calendar_shares,
    )
    # 11. Validate the expected condition
    assert len(matching_shares) == 1
    # 12. Validate the expected condition
    assert fsm_module.share_permission_for_user(matching_shares[0], "erin") == "edit"
    assert fsm_module.effective_event_share_permission(
        fsm.events[group_event["uid"]], "erin", fsm.calendar_shares
    ) == expected_permission
    assert fsm._can_edit_event(fsm.events[group_event["uid"]], "erin") is (
        expected_permission == "edit"
    )

    # 14. Update or initialize state
    custom_group_event = copy.deepcopy(fsm.events[group_event["uid"]])
    # 15. Update or initialize state
    custom_group_event["payload"]["calendar_id"] = "custom-calendar"
    # 16. Validate the expected condition
    custom_group_shares = fsm_module.event_calendar_shares(
        custom_group_event, fsm.calendar_shares
    )
    assert len(custom_group_shares) == 1
    assert custom_group_shares[0]["_owner"] == share_owner


@pytest.mark.parametrize(
    ("custom_permission", "group_permission", "expected_permission"),
    [
        ("details", "edit", "details"),
        ("edit", "freebusy", "edit"),
        ("freebusy", "edit", "freebusy"),
    ],
)
def test_group_custom_calendar_permission_overrides_default_group_share(
    custom_permission, group_permission, expected_permission
):
    fsm = CalendarFSM()
    event = request(
        msg_id="01J00000000000000000000055",
        uid="alice:custom-group-event",
    )
    event["payload"] = {
        "kind": "group",
        "calendar_id": "health",
        "participants": ["bob"],
        "title": "Reunión en Salud",
        "start": "2027-01-24T14:00:00Z",
        "end": "2027-01-24T15:00:00Z",
    }
    assert fsm.apply(event)["code"] == 200
    fsm.events[event["uid"]]["state"] = "CONFIRMED"

    for index, (owner, calendar, permission) in enumerate(
        (
            ("alice", "health", custom_permission),
            ("bob", "group", group_permission),
        )
    ):
        share = request(
            msg_id=f"01J0000000000000000000005{index + 8}",
            sender=owner,
            uid=f"{owner}:calendar:{calendar}",
        )
        share["type"] = "SHARE_CALENDAR"
        share["payload"] = {
            "calendar": calendar,
            "users": ["carol"],
            "permission": permission,
        }
        assert fsm.apply(share)["code"] == 200
        accept_calendar_share(fsm, owner, calendar, "carol")

    assert fsm_module.effective_event_share_permission(
        fsm.events[event["uid"]], "carol", fsm.calendar_shares
    ) == expected_permission
    assert fsm._can_edit_event(fsm.events[event["uid"]], "carol") is (
        expected_permission == "edit"
    )


@pytest.mark.parametrize("permission", ["freebusy", "details", "edit"])
def test_pending_group_event_is_not_shared(permission):
    fsm = CalendarFSM()
    event = request(
        msg_id="01J00000000000000000000053",
        uid="alice:pending-group-event",
    )
    event["payload"] = {
        "kind": "group",
        "calendar_id": "group",
        "participants": ["carol"],
        "title": "Propuesta pendiente",
        "start": "2027-01-24T12:00:00Z",
        "end": "2027-01-24T13:00:00Z",
    }
    assert fsm.apply(event)["code"] == 200
    assert fsm.events[event["uid"]]["state"] == "PROPOSED"

    share = request(
        msg_id="01J00000000000000000000054",
        uid="alice:calendar:group",
    )
    share["type"] = "SHARE_CALENDAR"
    share["payload"] = {
        "calendar": "group",
        "users": ["bob"],
        "permission": permission,
    }
    assert fsm.apply(share)["code"] == 200
    accept_calendar_share(fsm, "alice", "group", "bob")

    assert event["uid"] not in fsm.sync_for("bob")["snapshot"]["events"]
    assert event["uid"] in fsm.sync_for("carol")["snapshot"]["events"]


def test_default_calendar_share_includes_events_placed_in_custom_calendar():
    """Default personal calendar shares include events assigned to custom layers."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    custom_event = request(
        msg_id="01J00000000000000000000046",
        uid="alice:custom-event",
    )
    # 8. Update or initialize state
    custom_event["payload"] = {
        "kind": "personal",
        "title": "Solo otra capa",
        "calendar_id": "health",
        "visibility": "private",
        "start": "2026-12-24T14:00:00Z",
        "end": "2026-12-24T15:00:00Z",
    }
    # 9. Validate the expected condition
    assert fsm.apply(custom_event)["code"] == 200

    # 10. Update or initialize state
    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert bob_events[custom_event["uid"]]["is_private"] is True

    # 12. Update or initialize state
    public_custom_event = request(
        msg_id="01J00000000000000000000051",
        uid="alice:public-custom-event",
    )
    # 13. Update or initialize state
    public_custom_event["payload"] = {
        "kind": "personal",
        "title": "Evento público en Hobbies",
        "calendar_id": "health",
        "visibility": "public",
        "start": "2026-12-24T16:00:00Z",
        "end": "2026-12-24T17:00:00Z",
    }
    # 14. Validate the expected condition
    assert fsm.apply(public_custom_event)["code"] == 200

    # 15. Update or initialize state
    bob_events = fsm.sync_for("bob")["snapshot"]["events"]
    assert bob_events[public_custom_event["uid"]]["payload"]["title"] == (
        "Evento público en Hobbies"
    )


@pytest.mark.parametrize(
    ("health_permission", "personal_permission"),
    [
        ("freebusy", "edit"),
        ("details", "edit"),
        ("edit", "freebusy"),
    ],
)
def test_personal_calendar_share_uses_assigned_calendar_permission(
    health_permission, personal_permission
):
    fsm = CalendarFSM()
    for index, (calendar, permission) in enumerate((
        ("health", health_permission),
        ("personal", personal_permission),
    )):
        share = request(
            msg_id=f"01J0000000000000000000005{index}",
            uid=f"alice:calendar:{calendar}",
        )
        share["type"] = "SHARE_CALENDAR"
        share["payload"] = {
            "calendar": calendar,
            "users": ["bob"],
            "permission": permission,
        }
        assert fsm.apply(share)["code"] == 200
        accept_calendar_share(fsm, "alice", calendar, "bob")

    event = request(
        msg_id="01J00000000000000000000052",
        uid="alice:overlapping-shares-event",
    )
    event["payload"] = {
        "kind": "personal",
        "title": "Evento con permisos combinados",
        "calendar_id": "health",
        "start": "2026-12-24T18:00:00Z",
        "end": "2026-12-24T19:00:00Z",
        "visibility": "public",
    }
    assert fsm.apply(event)["code"] == 200

    shared_event = fsm.sync_for("bob")["snapshot"]["events"][event["uid"]]
    if health_permission == "freebusy":
        assert shared_event["masked"] is True
        assert shared_event["permission"] == "freebusy"
    else:
        assert shared_event["payload"]["title"] == "Evento con permisos combinados"
    assert fsm._can_edit_event(fsm.events[event["uid"]], "bob") is (
        health_permission == "edit"
    )


def test_freebusy_share_only_counts_events_in_the_shared_calendar():
    """Verify that freebusy share only counts events in the shared calendar."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request(sender="bob")
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "bob:calendar:health"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "health",
        "users": ["alice"],
        "permission": "freebusy",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "bob", "health", "alice")

    # 7. Iterate through the items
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

    # 8. Define a supporting implementation
    def availability_at(hour: int) -> str:
        """Calculate availability for the requested users and time range."""
        # 0. Update or initialize state
        result = fsm.availability(
            ["bob"],
            f"2026-11-21T{hour:02}:00:00Z",
            f"2026-11-21T{hour + 1:02}:00:00Z",
            "alice",
        )
        # 1. Return the prepared result
        return result["users"]["bob"]

    # 9. Validate the expected condition
    assert availability_at(10) == "busy"
    # 10. Validate the expected condition
    assert availability_at(12) == "available"
    # 11. Validate the expected condition
    assert availability_at(14) == "available"
    # 12. Validate the expected condition
    assert fsm.availability(["bob"], None, None, "alice")["users"] == {
        "bob": "busy"
    }


def test_cancelled_event_is_omitted_from_freebusy_calendar_views():
    """Describe what test_cancelled_event_is_omitted_from_freebusy_calendar_views function does.
    """
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    fsm.calendar_shares["bob"] = {
        "health": {
            "users": ["alice"],
            "pending_users": [],
            "permission": "freebusy",
            "permissions": {"alice": "freebusy"},
        }
    }

    # 2. Update or initialize state
    event = request(sender="bob", uid="bob:health-event")
    # 3. Update or initialize state
    event["payload"] = {
        "kind": "personal",
        "calendar_id": "health",
        "start": "2026-11-21T16:00:00Z",
        "end": "2026-11-21T17:00:00Z",
        "availability": "busy",
    }
    # 4. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 5. Update or initialize state
    cancel = request(
        msg_id="01J00000000000000000000211",
        sequence=2,
        sender="bob",
        uid=event["uid"],
    )
    # 6. Update or initialize state
    cancel["type"] = "CANCEL"
    # 7. Validate the expected condition
    assert fsm.apply(cancel)["code"] == 200

    # 8. Validate the expected condition
    assert fsm.availability(
        ["bob"], "2026-11-21T16:00:00Z", "2026-11-21T17:00:00Z", "alice"
    )["users"] == {"bob": "available"}
    # 9. Validate the expected condition
    assert event["uid"] not in fsm.sync_for("alice")["snapshot"]["events"]


def test_freebusy_custom_calendar_share_exposes_manual_busy_windows():
    """Verify manual busy windows respect shares from any calendar."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request(sender="bob")
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "bob:calendar:health"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "health",
        "users": ["alice"],
        "permission": "freebusy",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "bob", "health", "alice")

    # 7. Update or initialize state
    update = request(msg_id="01J00000000000000000000099", sender="bob")
    # 8. Update or initialize state
    update["type"] = "BUSY_UPDATE"
    # 9. Update or initialize state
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
    # 10. Validate the expected condition
    assert fsm.apply(update)["code"] == 200

    # 11. Validate the expected condition
    assert fsm.availability(
        ["bob"], "2026-11-21T10:15:00Z", "2026-11-21T10:45:00Z", "alice"
    )["users"] == {"bob": "busy"}
    # 12. Validate the expected condition
    assert fsm.availability(["bob"], None, None, "alice")["users"] == {
        "bob": "busy"
    }
    # 13. Validate the expected condition
    assert fsm.availability(["bob"], None, None, "carol")["users"] == {}
    # 14. Validate the expected condition
    assert fsm.availability(
        ["bob"], "2026-11-21T11:00:00Z", "2026-11-21T12:00:00Z", "alice"
    )["users"] == {"bob": "available"}


def test_availability_only_reports_users_who_shared_their_calendar():
    """Verify that availability only reports users who shared their calendar."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Iterate through the items
    for sender, msg_id in (("bob", "01J00000000000000000000051"), ("carol", "01J00000000000000000000052")):
        event = request(msg_id=msg_id, sender=sender)
        event["payload"] = {
            "kind": "personal",
            "calendar_id": "work",
            "start": "2026-11-21T10:00:00Z",
            "end": "2026-11-21T11:00:00Z",
        }
        assert fsm.apply(event)["code"] == 200

    # 2. Update or initialize state
    share = request(msg_id="01J00000000000000000000053", sequence=2, sender="carol")
    # 3. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "work",
        "users": ["alice"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "carol", "work", "alice")

    # 7. Update or initialize state
    result = fsm.availability(["alice", "bob", "carol"], None, None, "alice")

    # 8. Validate the expected condition
    assert result["users"] == {"alice": "available", "carol": "busy"}
    # Sin ``users`` explícitos tampoco se enumeran los usuarios sin compartir.
    # 9. Validate the expected condition
    assert fsm.availability(None, None, None, "alice")["users"] == {
        "carol": "busy",
    }


def test_personal_event_of_another_user_does_not_block_or_leak():
    """Verify that personal event of another user does not block or leak."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    alice_event = request()
    # 2. Update or initialize state
    alice_event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "availability": "busy",
        "hide_from_freebusy": False,
    }
    # 3. Validate the expected condition
    assert fsm.apply(alice_event)["code"] == 200

    # Sin calendario compartido, Bob no ve la disponibilidad de Alice.
    # 4. Validate the expected condition
    assert fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )["users"] == {}
    # Alice sí se ve ocupada a sí misma.
    # 5. Validate the expected condition
    assert fsm.availability(
        ["alice"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "alice"
    )["users"] == {"alice": "busy"}

    # ...y el evento personal de Alice no ocupa el calendario de Bob.
    # 6. Validate the expected condition
    assert fsm.availability(
        ["bob"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z", "bob"
    )["users"] == {"bob": "available"}

    # ...y su calendario personal no se filtra en los conflictos de Bob.
    # 7. Validate the expected condition
    assert fsm.conflicts(
        "bob", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"] == []

    # Bob puede crear su propio evento solapado.
    # 8. Update or initialize state
    bob_event = request(msg_id="01J00000000000000000000041", sender="bob")
    # 9. Update or initialize state
    bob_event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:30:00Z",
        "end": "2026-11-21T11:30:00Z",
    }
    # 10. Validate the expected condition
    assert fsm.apply(bob_event)["code"] == 200

    # Cada usuario solo ve los conflictos de su propio calendario.
    # 11. Update or initialize state
    bob_conflicts = fsm.conflicts(
        "bob", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]
    # 12. Validate the expected condition
    assert [item["uid"] for item in bob_conflicts] == [bob_event["uid"]]
    # 13. Update or initialize state
    alice_conflicts = fsm.conflicts(
        "alice", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]
    # 14. Validate the expected condition
    assert [item["uid"] for item in alice_conflicts] == [alice_event["uid"]]


def test_shared_meeting_still_conflicts_for_its_participants():
    """Verify that shared meeting still conflicts for its participants."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Validate the expected condition
    assert fsm.apply(proposal)["code"] == 200

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000051", sender="bob", uid=proposal["uid"]
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 7. Validate the expected condition
    assert fsm.apply(reply)["code"] == 200
    # 8. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    # El evento compartido cuenta como conflicto para Bob...
    # 9. Update or initialize state
    conflicts = fsm.conflicts(
        "bob", "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["conflicts"]
    # 10. Validate the expected condition
    assert [item["uid"] for item in conflicts] == [proposal["uid"]]

    # ...y Bob no puede solaparlo con un evento propio.
    # 11. Update or initialize state
    bob_event = request(msg_id="01J00000000000000000000052", sender="bob")
    # 12. Update or initialize state
    bob_event["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:30:00Z",
        "end": "2026-11-21T11:30:00Z",
    }
    # 13. Update or initialize state
    result = fsm.apply(bob_event)

    # 14. Validate the expected condition
    assert result["code"] == 409
    # 15. Validate the expected condition
    assert result["result"]["reason"] == "organizer_schedule_conflict"


def test_conflicting_personal_event_is_rejected():
    """Verify that conflicting personal event is rejected."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    first = request()
    # 2. Update or initialize state
    first["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    # 3. Validate the expected condition
    assert fsm.apply(first)["code"] == 200

    # 4. Update or initialize state
    second = request(msg_id="01J00000000000000000000007", uid="alice:01J00000000000000000000008")
    # 5. Update or initialize state
    second["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:30:00Z",
        "end": "2026-11-21T11:30:00Z",
    }
    # 6. Validate the expected condition
    assert fsm.apply(second)["result"]["reason"] == "organizer_schedule_conflict"


def test_sync_and_availability_are_cursor_based_and_private():
    """Verify that sync and availability are cursor based and private."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    update = request()
    # 2. Update or initialize state
    update["type"] = "BUSY_UPDATE"
    # 3. Update or initialize state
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
    # 4. Validate the expected condition
    assert fsm.apply(update)["code"] == 200

    # 5. Update or initialize state
    availability = fsm.availability(["alice"], "2026-11-21T09:00:00Z", "2026-11-21T12:00:00Z")
    # 6. Validate the expected condition
    assert availability["users"] == {"alice": "busy"}
    # 7. Update or initialize state
    page = fsm.sync(0)
    # 8. Validate the expected condition
    assert page["entries"] == []
    # 9. Validate the expected condition
    assert page["next"] == 1


def test_sync_redacts_busy_updates_but_advances_past_their_log_indexes():
    """Verify that sync redacts busy updates but advances past their log indexes."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    update = request()
    # 2. Update or initialize state
    update["type"] = "BUSY_UPDATE"
    # 3. Update or initialize state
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
    # 4. Execute the operation
    fsm.apply(update)

    # 5. Update or initialize state
    event = request(msg_id="01J00000000000000000000009")
    # 6. Execute the operation
    fsm.apply(event)

    # 7. Update or initialize state
    page = fsm.sync(0, limit=1)
    # 8. Validate the expected condition
    assert page == {"entries": [], "next": 1, "as_of": 2}
    # 9. Update or initialize state
    page = fsm.sync(page["next"], limit=1)
    # 10. Validate the expected condition
    assert [entry["index"] for entry in page["entries"]] == [2]


def test_history_and_seen_are_bounded(monkeypatch):
    """Verify that history and seen are bounded."""
    # 0. Execute the operation
    monkeypatch.setattr(fsm_module, "MAX_HISTORY_ENTRIES", 3)
    # 1. Execute the operation
    monkeypatch.setattr(fsm_module, "MAX_SEEN_PER_SENDER", 2)
    # 2. Update or initialize state
    fsm = CalendarFSM()
    # 3. Iterate through the items
    for n in range(5):
        event = request(
            msg_id=f"01J0000000000000000000000{n}",
            uid=f"alice:01J0000000000000000000010{n}",
        )
        assert fsm.apply(event)["code"] == 200

    # 4. Validate the expected condition
    assert [entry["index"] for entry in fsm.log] == [3, 4, 5]
    # 5. Validate the expected condition
    assert list(fsm.seen["alice"]) == [
        "01J00000000000000000000003",
        "01J00000000000000000000004",
    ]
    # 6. Update or initialize state
    snapshot = fsm.snapshot()
    # 7. Validate the expected condition
    assert "log" not in snapshot
    # 8. Validate the expected condition
    assert CalendarFSM.from_snapshot(snapshot).log == []


def test_sync_for_forces_a_snapshot_when_the_cursor_fell_out_of_history(monkeypatch):
    """Verify that sync for forces a snapshot when the cursor fell out of history."""
    # 0. Execute the operation
    monkeypatch.setattr(fsm_module, "MAX_HISTORY_ENTRIES", 2)
    # 1. Update or initialize state
    fsm = CalendarFSM()
    # 2. Iterate through the items
    for n in range(4):
        event = request(
            msg_id=f"01J0000000000000000000001{n}",
            uid=f"alice:01J0000000000000000000020{n}",
        )
        assert fsm.apply(event)["code"] == 200

    # 3. Update or initialize state
    page = fsm.sync_for("alice", 0, 100, include_snapshot=False)
    # 4. Validate the expected condition
    assert [entry["index"] for entry in page["entries"]] == [3, 4]
    # 5. Validate the expected condition
    assert page["next"] == 4
    # 6. Validate the expected condition
    assert "snapshot" in page

    # 7. Update or initialize state
    page = fsm.sync_for("alice", 2, 100, include_snapshot=False)
    # 8. Validate the expected condition
    assert "snapshot" not in page


def test_sync_for_forces_a_snapshot_when_history_was_restored_empty():
    """Verify that sync for forces a snapshot when history was restored empty."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Iterate through the items
    for n in range(3):
        event = request(
            msg_id=f"01J0000000000000000000003{n}",
            uid=f"alice:01J0000000000000000000040{n}",
        )
        assert fsm.apply(event)["code"] == 200

    # A snapshot does not carry the sync history, so a replica that restarts
    # (or installs a leader snapshot) has an applied index but no log.
    # 2. Update or initialize state
    restored = CalendarFSM.from_snapshot(fsm.snapshot())
    # 3. Validate the expected condition
    assert restored.log == []
    # 4. Validate the expected condition
    assert restored.applied_index == 3

    # A stale cursor cannot be advanced incrementally: the client must receive
    # the snapshot even when it asked to omit it.
    # 5. Update or initialize state
    page = restored.sync_for("alice", 1, 100, include_snapshot=False)
    # 6. Validate the expected condition
    assert "snapshot" in page
    # 7. Validate the expected condition
    assert page["snapshot"]["applied_index"] == 3

    # A cursor already at the applied index needs nothing.
    # 8. Update or initialize state
    page = restored.sync_for("alice", 3, 100, include_snapshot=False)
    # 9. Validate the expected condition
    assert "snapshot" not in page


def test_sync_for_includes_a_snapshot_when_an_evaluation_expires_a_visible_event():
    """Verify that sync for includes a snapshot when an evaluation expires a visible event."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Validate the expected condition
    assert fsm.apply(proposal)["code"] == 200

    # 4. Update or initialize state
    evaluation = request(msg_id="01J00000000000000000000031", sender="system")
    # 5. Update or initialize state
    evaluation["type"] = "EVALUATE"
    # 6. Update or initialize state
    evaluation["payload"] = {"now": "2026-11-21T12:00:00Z"}
    # 7. Update or initialize state
    result = fsm.apply(evaluation)
    # 8. Validate the expected condition
    assert result["result"]["expired"] == [proposal["uid"]]

    # 9. Update or initialize state
    page = fsm.sync_for("alice", 0, 100, include_snapshot=False)
    # 10. Validate the expected condition
    assert "snapshot" in page
    # 11. Validate the expected condition
    assert page["snapshot"]["events"][proposal["uid"]]["state"] == "EXPIRED"

    # An evaluation that only touches other users' events does not force a
    # snapshot for this client.
    # 12. Update or initialize state
    page = fsm.sync_for("carol", 0, 100, include_snapshot=False)
    # 13. Validate the expected condition
    assert "snapshot" not in page


def test_equal_busy_publication_sequence_is_ignored():
    """Verify that equal busy publication sequence is ignored."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    first = request()
    # 2. Update or initialize state
    first["type"] = "BUSY_UPDATE"
    # 3. Update or initialize state
    first["payload"] = {"pub_seq": 1, "windows": []}
    # 4. Execute the operation
    fsm.apply(first)

    # 5. Update or initialize state
    duplicate_sequence = request(msg_id="01J00000000000000000000010")
    # 6. Update or initialize state
    duplicate_sequence["type"] = "BUSY_UPDATE"
    # 7. Update or initialize state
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
    # 8. Update or initialize state
    result = fsm.apply(duplicate_sequence)

    # 9. Validate the expected condition
    assert result["result"]["stale"] is True
    # 10. Validate the expected condition
    assert fsm.busy["alice"]["windows"] == []


def test_cancelled_event_does_not_block_a_new_event():
    """Verify that cancelled event does not block a new event."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    first = request()
    # 2. Update or initialize state
    first["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    # 3. Execute the operation
    fsm.apply(first)

    # 4. Update or initialize state
    cancelled = request(msg_id="01J00000000000000000000011")
    # 5. Update or initialize state
    cancelled["type"] = "CANCEL"
    # 6. Update or initialize state
    cancelled["uid"] = first["uid"]
    # 7. Update or initialize state
    cancelled["sequence"] = 2
    # 8. Validate the expected condition
    assert fsm.apply(cancelled)["code"] == 200

    # 9. Update or initialize state
    second = request(msg_id="01J00000000000000000000012")
    # 10. Update or initialize state
    second["uid"] = "alice:01J00000000000000000000013"
    # 11. Update or initialize state
    second["payload"] = {
        "kind": "personal",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
    }
    # 12. Validate the expected condition
    assert fsm.apply(second)["code"] == 200


def test_unsupported_commands_are_not_reported_as_success():
    """Verify that unsupported commands are not reported as success."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    command = request()
    # 2. Update or initialize state
    command["type"] = "INVALID_COMMAND"

    # 3. Use resources within a scoped context
    with pytest.raises(ValueError, match="unknown type"):
        fsm.apply(command)
    # 4. Validate the expected condition
    assert fsm.applied_index == 0


def test_busy_and_available_windows_have_only_two_statuses_and_busy_wins():
    """Verify that busy and available windows have only two statuses and busy wins."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    update = request()
    # 2. Update or initialize state
    update["type"] = "BUSY_UPDATE"
    # 3. Update or initialize state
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

    # 4. Validate the expected condition
    assert fsm.apply(update)["code"] == 200
    # 5. Validate the expected condition
    assert fsm.availability(
        ["alice"], "2026-11-21T14:45:00Z", "2026-11-21T15:30:00Z"
    )["users"]["alice"] == "busy"
    # 6. Validate the expected condition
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
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    update = request()
    # 2. Update or initialize state
    update["type"] = "BUSY_UPDATE"
    # 3. Update or initialize state
    update["payload"] = {"pub_seq": 1, "windows": [window]}

    # 4. Update or initialize state
    result = fsm.apply(update)

    # 5. Validate the expected condition
    assert result["code"] == 422
    # 6. Validate the expected condition
    assert result["result"]["reason"] == "invalid_window"
    # 7. Validate the expected condition
    assert fsm.applied_index == 0


def test_declined_participant_still_sees_shared_confirmed_meeting():
    """A declined vote does not remove a participant's meeting block."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "jery:calendar:hobbies"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "hobbies",
        "users": ["carlos"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200

    # 6. Update or initialize state
    proposal = request(
        msg_id="01J00000000000000000000171",
        uid="jery:meeting",
        sender="jery",
    )
    # 7. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "title": "Campeonato",
        "start": "2026-12-27T16:00:00Z",
        "end": "2026-12-27T19:00:00Z",
        "calendar_id": "hobbies",
        "participants": ["alex", "carlos", "patricia"],
        "visibility": "private",
    }
    # 8. Validate the expected condition
    assert fsm.apply(proposal)["code"] == 200

    # 9. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000172",
        sender="carlos",
        sequence=1,
        uid=proposal["uid"],
    )
    # 10. Update or initialize state
    reply["type"] = "REPLY"
    # 11. Update or initialize state
    reply["payload"] = {"partstat": "DECLINED"}
    # 12. Validate the expected condition
    assert fsm.apply(reply)["code"] == 200

    # 13. Update or initialize state
    carlos_sync = fsm.sync_for("carlos")
    # 14. Validate the expected condition
    assert proposal["uid"] in carlos_sync["snapshot"]["events"]


def test_private_group_is_visible_only_to_organizer_and_attendees_in_sync():
    """Verify that private group is visible only to organizer and attendees in sync."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "title": "Privado",
        "description": "Notas privadas",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
        "visibility": "private",
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Validate the expected condition
    assert fsm.sync_for("alice")["entries"]
    # 5. Validate the expected condition
    assert fsm.sync_for("bob")["entries"]
    # 6. Validate the expected condition
    assert fsm.sync_for("bob")["snapshot"]["events"][proposal["uid"]]["payload"]["description"] == "Notas privadas"
    # 7. Validate the expected condition
    assert fsm.sync_for("carol")["entries"] == []
    # 8. Validate the expected condition
    assert fsm.sync_for("carol")["next"] == 1
    # 9. Validate the expected condition
    assert fsm.sync_for("carol")["snapshot"]["events"] == {}


def test_public_event_is_visible_to_other_users_in_sync():
    """Verify that public event is visible to other users in sync."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request(msg_id="01J00000000000000000000017")
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")
    # 7. Update or initialize state
    event = request(msg_id="01J00000000000000000000018")
    # 8. Update or initialize state
    event["payload"] = {
        "title": "Public",
        "calendar_id": "personal",
        "visibility": "public",
    }

    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 10. Update or initialize state
    viewer = fsm.sync_for("bob")
    # 11. Validate the expected condition
    assert viewer["entries"][0]["command"]["uid"] == event["uid"]
    # 12. Validate the expected condition
    assert viewer["snapshot"]["events"][event["uid"]]["payload"]["title"] == "Public"


def test_public_event_description_is_shared_but_owner_settings_are_redacted():
    """Verify that public event description is shared but owner settings are redacted."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request(msg_id="01J00000000000000000000052")
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "details",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(msg_id="01J00000000000000000000053")
    # 8. Update or initialize state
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

    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200
    # 10. Update or initialize state
    owner = fsm.sync_for("alice")
    # 11. Update or initialize state
    viewer = fsm.sync_for("bob")
    # 12. Update or initialize state
    owner_event = owner["snapshot"]["events"][event["uid"]]
    # 13. Update or initialize state
    viewer_event = viewer["snapshot"]["events"][event["uid"]]

    # 14. Validate the expected condition
    assert owner_event["payload"]["description"] == "Detalles del evento"
    # 15. Validate the expected condition
    assert owner_event["payload"]["visibility"] == "public"
    # 16. Validate the expected condition
    assert owner_event["payload"]["availability"] == "free"
    # 17. Validate the expected condition
    assert owner_event["payload"]["hide_from_freebusy"] is True
    # 18. Validate the expected condition
    assert viewer_event["payload"]["description"] == "Detalles del evento"
    # 19. Validate the expected condition
    assert viewer_event["availability_hidden"] is True
    # 20. Iterate through the items
    for field in ("visibility", "availability", "privacy", "hide_from_freebusy"):
        assert field not in viewer_event
        assert field not in viewer_event["payload"]
        assert field not in viewer["entries"][0]["command"]["payload"]
        assert field not in viewer["entries"][0]["event"]["payload"]


def test_shared_editor_cannot_change_owner_only_event_settings():
    """Verify that shared editor cannot change owner only event settings."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    share = request()
    # 2. Update or initialize state
    share["type"] = "SHARE_CALENDAR"
    # 3. Update or initialize state
    share["uid"] = "alice:calendar:personal"
    # 4. Update or initialize state
    share["payload"] = {
        "calendar": "personal",
        "users": ["bob"],
        "permission": "edit",
    }
    # 5. Validate the expected condition
    assert fsm.apply(share)["code"] == 200
    # 6. Execute the operation
    accept_calendar_share(fsm, "alice", "personal", "bob")

    # 7. Update or initialize state
    event = request(msg_id="01J00000000000000000000037")
    # 8. Update or initialize state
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
    # 9. Validate the expected condition
    assert fsm.apply(event)["code"] == 200

    # 10. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000038",
        sequence=2,
        sender="bob",
        uid=event["uid"],
    )
    # 11. Update or initialize state
    update["payload"] = {
        **event["payload"],
        "title": "Edited by shared user",
        "description": "Updated description",
        "visibility": "private",
        "privacy": "private",
        "availability": "busy",
        "hide_from_freebusy": False,
    }
    # 12. Validate the expected condition
    assert fsm.apply(update)["code"] == 200

    # 13. Update or initialize state
    stored = fsm.events[event["uid"]]
    # 14. Validate the expected condition
    assert stored["visibility"] == "public"
    # 15. Validate the expected condition
    assert stored["payload"]["visibility"] == "public"
    # 16. Validate the expected condition
    assert stored["payload"]["privacy"] == "public"
    # 17. Validate the expected condition
    assert stored["payload"]["availability"] == "free"
    # 18. Validate the expected condition
    assert stored["payload"]["hide_from_freebusy"] is True
    # 19. Validate the expected condition
    assert stored["payload"]["description"] == "Updated description"


def test_event_description_must_be_text():
    """Verify that event description must be text."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    event = request()
    # 2. Update or initialize state
    event["payload"]["description"] = {"text": "not a string"}

    # 3. Update or initialize state
    result = fsm.apply(event)

    # 4. Validate the expected condition
    assert result["code"] == 422
    # 5. Validate the expected condition
    assert result["result"]["reason"] == "invalid_event_description"


def test_sync_limits_are_capped_and_snapshot_can_be_omitted_from_pages():
    """Verify that sync limits are capped and snapshot can be omitted from pages."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Validate the expected condition
    assert fsm.apply(request())["code"] == 200

    # 2. Update or initialize state
    page = fsm.sync_for("alice", limit=1, include_snapshot=False)

    # 3. Validate the expected condition
    assert "snapshot" not in page
    # 4. Use resources within a scoped context
    with pytest.raises(ValueError, match="invalid_sync_limit"):
        fsm.sync(0, 1001)


def test_msg_id_deduplication_is_scoped_to_sender():
    """Verify that msg id deduplication is scoped to sender."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    shared_msg_id = "01J00000000000000000000081"
    # 2. Update or initialize state
    alice = request(msg_id=shared_msg_id)
    # 3. Validate the expected condition
    assert fsm.apply(alice)["code"] == 200

    # 4. Update or initialize state
    bob = request(
        msg_id=shared_msg_id,
        sender="bob",
        uid="bob:01J00000000000000000000082",
    )
    # 5. Validate the expected condition
    assert fsm.apply(bob)["code"] == 200

    # 6. Update or initialize state
    repeated_bob = request(
        msg_id=shared_msg_id,
        sender="bob",
        uid="bob:01J00000000000000000000083",
    )
    # 7. Validate the expected condition
    assert fsm.apply(repeated_bob)["deduplicated"] is True
    # 8. Validate the expected condition
    assert len(fsm.events) == 2
    # 9. Validate the expected condition
    assert fsm.applied_index == 2


def test_reanchor_applies_a_counter_and_clears_stale_counters():
    """Verify that reanchor applies a counter and clears stale counters."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Validate the expected condition
    assert fsm.apply(proposal)["code"] == 200
    # 4. Update or initialize state
    counter = request(
        msg_id="01J00000000000000000000084",
        sender="bob",
        uid=proposal["uid"],
        sequence=2,
    )
    # 5. Update or initialize state
    counter["type"] = "COUNTER"
    # 6. Update or initialize state
    counter["payload"] = {
        "proposed_start": "2026-11-21T12:00:00Z",
        "proposed_end": "2026-11-21T13:00:00Z",
    }
    # 7. Validate the expected condition
    assert fsm.apply(counter)["code"] == 200

    # 8. Update or initialize state
    reanchor = request(
        msg_id="01J00000000000000000000085",
        uid=proposal["uid"],
        sequence=3,
    )
    # 9. Update or initialize state
    reanchor["type"] = "REANCHOR"
    # 10. Update or initialize state
    reanchor["payload"] = {"counter_user": "bob"}
    # 11. Update or initialize state
    result = fsm.apply(reanchor)

    # 12. Update or initialize state
    event = fsm.events[proposal["uid"]]
    # 13. Validate the expected condition
    assert result["code"] == 200
    # 14. Validate the expected condition
    assert event["sequence"] == 3
    # 15. Validate the expected condition
    assert event["state"] == "PROPOSED"
    # 16. Validate the expected condition
    assert event["payload"]["start"] == counter["payload"]["proposed_start"]
    # 17. Validate the expected condition
    assert fsm.counters.get(proposal["uid"]) is None
    # 18. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {}


def test_decline_counter_removes_only_the_selected_proposal():
    """Verify that decline counter removes only the selected proposal."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }
    # 3. Execute the operation
    fsm.apply(proposal)
    # 4. Iterate through the items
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

    # 5. Update or initialize state
    decline = request(
        msg_id="01J00000000000000000000088",
        uid=proposal["uid"],
        sequence=4,
    )
    # 6. Update or initialize state
    decline["type"] = "DECLINECOUNTER"
    # 7. Update or initialize state
    decline["payload"] = {"counter_user": "bob"}

    # 8. Validate the expected condition
    assert fsm.apply(decline)["code"] == 200
    # 9. Validate the expected condition
    assert set(fsm.counters[proposal["uid"]]) == {"carol"}
    # 10. Validate the expected condition
    assert fsm.events[proposal["uid"]]["sequence"] == 4


def test_editing_event_clears_old_counters():
    """Verify that editing event clears old counters."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Execute the operation
    fsm.apply(proposal)
    # 4. Update or initialize state
    fsm.counters[proposal["uid"]] = {"bob": {"proposed_start": "old"}}
    # 5. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000089",
        uid=proposal["uid"],
        sequence=2,
    )
    # 6. Update or initialize state
    update["payload"] = {
        **proposal["payload"],
        "start": "2026-11-21T14:00:00Z",
        "end": "2026-11-21T15:00:00Z",
    }

    # 7. Validate the expected condition
    assert fsm.apply(update)["code"] == 200
    # 8. Validate the expected condition
    assert proposal["uid"] not in fsm.counters


def test_evaluate_expires_proposals_with_valid_system_time():
    """Verify that evaluate expires proposals with valid system time."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "deadline_utc": "2026-11-20T10:00:00Z",
        "participants": ["bob"],
    }
    # 3. Validate the expected condition
    assert fsm.apply(proposal)["code"] == 200
    # 4. Update or initialize state
    fsm.counters[proposal["uid"]] = {"bob": {"proposed_start": "stale"}}
    # 5. Update or initialize state
    evaluation = request(
        msg_id="01J00000000000000000000090",
        sender="system",
        uid="system:calendar",
        sequence=0,
    )
    # 6. Update or initialize state
    evaluation["type"] = "EVALUATE"
    # 7. Update or initialize state
    evaluation["key_id"] = ""
    # 8. Update or initialize state
    evaluation["payload"] = {"now": "2026-11-21T00:00:00Z"}

    # 9. Update or initialize state
    result = fsm.apply(evaluation)

    # 10. Validate the expected condition
    assert result["code"] == 200
    # 11. Validate the expected condition
    assert result["result"]["expired"] == [proposal["uid"]]
    # 12. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "EXPIRED"
    # 13. Validate the expected condition
    assert fsm.events[proposal["uid"]]["sequence"] == 2
    # 14. Validate the expected condition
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
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    evaluation = request(
        msg_id="01J00000000000000000000091",
        sender=sender,
        uid="system:calendar",
        sequence=0,
    )
    # 2. Update or initialize state
    evaluation["type"] = "EVALUATE"
    # 3. Update or initialize state
    evaluation["key_id"] = ""
    # 4. Update or initialize state
    evaluation["payload"] = payload

    # 5. Update or initialize state
    result = fsm.apply(evaluation)

    # 6. Validate the expected condition
    assert result["code"] in (403, 422)
    # 7. Validate the expected condition
    assert result["result"]["reason"] == expected_reason
    # 8. Validate the expected condition
    assert fsm.applied_index == 0


def test_event_visibility_matrix_for_owner_details_edit_and_freebusy():
    """Cover owner, details, edit, and freebusy visibility branches."""
    # 0. Update or initialize state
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
    # 1. Update or initialize state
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
    # 2. Update or initialize state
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

    # 3. Update or initialize state
    owner_view = fsm_module.event_view_for_user(private, "alice", shares)
    # 4. Validate the expected condition
    assert owner_view["payload"]["title"] == "Secret"
    # 5. Iterate through the items
    for recipient in ("bob", "carol"):
        masked = fsm_module.masked_event_view_for_user(private, recipient, shares)
        assert masked["is_private"] is True
        assert not {"title", "description", "location"} & set(masked)
    # 6. Update or initialize state
    private_free = {
        **private,
        "payload": {
            **private["payload"],
            "availability": "free",
        },
    }
    # 7. Iterate through the items
    for recipient in ("bob", "carol"):
        masked = fsm_module.masked_event_view_for_user(private_free, recipient, shares)
        assert masked["availability"] == "available"
        assert masked["is_private"] is True
        assert masked["permission"] in ("details", "edit")
    # 8. Update or initialize state
    freebusy = fsm_module.freebusy_event_view_for_user(private, "dave", shares)
    # 9. Validate the expected condition
    assert freebusy["masked"] is True
    # 10. Validate the expected condition
    assert freebusy["permission"] == "freebusy"
    # 11. Validate the expected condition
    assert "title" not in freebusy

    # 12. Update or initialize state
    bob_public = fsm_module.event_view_for_user(public, "bob", shares)
    # 13. Validate the expected condition
    assert bob_public["payload"]["title"] == "Public"
    # 14. Update or initialize state
    dave_public = fsm_module.freebusy_event_view_for_user(public, "dave", shares)
    # 15. Validate the expected condition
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
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    event = request()
    # 2. Update or initialize state
    event["payload"] = payload

    # 3. Update or initialize state
    result = fsm.apply(event)

    # 4. Validate the expected condition
    assert result["code"] == 422
    # 5. Validate the expected condition
    assert fsm.applied_index == 0
    # 6. Validate the expected condition
    assert fsm.events == {}


def test_decline_rejects_group_and_stops_counting_it_as_busy():
    """Verify that decline rejects group and stops counting it as busy."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000020",
        sender="bob",
        uid=proposal["uid"],
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "DECLINED"}
    # 7. Update or initialize state
    result = fsm.apply(reply)

    # 8. Validate the expected condition
    assert result["code"] == 200
    # 9. Validate the expected condition
    assert result["result"]["partstat"] == "DECLINED"
    # 10. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "NOT_CONFIRMED"
    # 11. Validate the expected condition
    assert fsm.availability(
        ["bob"], "2026-11-21T10:00:00Z", "2026-11-21T11:00:00Z"
    )["users"]["bob"] == "available"


def test_attendee_cannot_accept_when_they_have_a_busy_window():
    """Verify that attendee cannot accept when they have a busy window."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    busy = request(sender="bob")
    # 2. Update or initialize state
    busy["type"] = "BUSY_UPDATE"
    # 3. Update or initialize state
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
    # 4. Execute the operation
    fsm.apply(busy)

    # 5. Update or initialize state
    proposal = request(
        msg_id="01J00000000000000000000021",
        uid="alice:01J00000000000000000000022",
    )
    # 6. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 7. Execute the operation
    fsm.apply(proposal)
    # 8. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000023",
        sender="bob",
        uid=proposal["uid"],
    )
    # 9. Update or initialize state
    reply["type"] = "REPLY"
    # 10. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}

    # 11. Update or initialize state
    result = fsm.apply(reply)

    # 12. Validate the expected condition
    assert result["code"] == 409
    # 13. Validate the expected condition
    assert result["result"]["reason"] == "attendee_schedule_conflict"
    # 14. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {}


def test_event_update_reopens_group_and_resets_previous_acceptances():
    """Verify that event update reopens group and resets previous acceptances."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000024",
        sender="bob",
        uid=proposal["uid"],
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 7. Execute the operation
    fsm.apply(reply)
    # 8. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    # 9. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000025",
        sequence=2,
        uid=proposal["uid"],
    )
    # 10. Update or initialize state
    update["payload"] = {
        "start": "2026-11-21T12:00:00Z",
        "end": "2026-11-21T13:00:00Z",
        "participants": ["bob"],
        "visibility": "public",
    }

    # 11. Update or initialize state
    result = fsm.apply(update)

    # 12. Validate the expected condition
    assert result["code"] == 200
    # 13. Update or initialize state
    event = fsm.events[proposal["uid"]]
    # 14. Validate the expected condition
    assert event["state"] == "PROPOSED"
    # 15. Validate the expected condition
    assert event["visibility"] == "public"
    # 16. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {}


def test_non_time_event_updates_preserve_group_confirmation():
    """Describe what test_non_time_event_updates_preserve_group_confirmation function does.
    """
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "title": "Planificación",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000026",
        sender="bob",
        uid=proposal["uid"],
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 7. Execute the operation
    fsm.apply(reply)
    # 8. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    # 9. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000027",
        sequence=2,
        uid=proposal["uid"],
    )
    # 10. Update or initialize state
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

    # 11. Update or initialize state
    result = fsm.apply(update)

    # 12. Validate the expected condition
    assert result["code"] == 200
    # 13. Validate the expected condition
    assert result["result"]["state"] == "CONFIRMED"
    # 14. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {"bob": "ACCEPTED"}


def test_adding_participant_reopens_confirmed_group():
    """Describe what test_adding_participant_reopens_confirmed_group function does.
    """
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    proposal = request()
    # 2. Update or initialize state
    proposal["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob"],
    }
    # 3. Execute the operation
    fsm.apply(proposal)

    # 4. Update or initialize state
    reply = request(
        msg_id="01J00000000000000000000028",
        sender="bob",
        uid=proposal["uid"],
    )
    # 5. Update or initialize state
    reply["type"] = "REPLY"
    # 6. Update or initialize state
    reply["payload"] = {"partstat": "ACCEPTED"}
    # 7. Execute the operation
    fsm.apply(reply)
    # 8. Validate the expected condition
    assert fsm.events[proposal["uid"]]["state"] == "CONFIRMED"

    # 9. Update or initialize state
    update = request(
        msg_id="01J00000000000000000000029",
        sequence=2,
        uid=proposal["uid"],
    )
    # 10. Update or initialize state
    update["payload"] = {
        "kind": "group",
        "start": "2026-11-21T10:00:00Z",
        "end": "2026-11-21T11:00:00Z",
        "participants": ["bob", "carol"],
    }

    # 11. Update or initialize state
    result = fsm.apply(update)

    # 12. Validate the expected condition
    assert result["code"] == 200
    # 13. Validate the expected condition
    assert result["result"]["state"] == "PROPOSED"
    # 14. Validate the expected condition
    assert fsm.attendance[proposal["uid"]] == {}
