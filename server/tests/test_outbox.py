"""Tests outbox behavior and its edge cases."""
import pytest  # Imports pytest for implementation support

from client.outbox import Outbox, OutboxDeliveryError  # Imports Outbox, OutboxDeliveryError from client.outbox for implementation support


def command(msg_id="01J00000000000000000000000"):
    """Build a client command with the required protocol fields."""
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
        "payload": {"title": "Reunión"},
    }


def test_outbox_retries_same_complete_command_after_a_disconnect(tmp_path):
    """Verify that outbox retries same complete command after a disconnect."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    pending = command()
    # 2. Execute the operation
    outbox.enqueue(pending)

    # 3. Define a supporting implementation
    def disconnected(_command):
        """Simulate a server connection failure during command delivery."""
        # 0. Report the error condition
        raise TimeoutError("server unavailable")

    # 4. Use resources within a scoped context
    with pytest.raises(TimeoutError, match="server unavailable"):
        outbox.send_pending(disconnected)
    # 5. Validate the expected condition
    assert outbox.pending()[0] == {
        "msg_id": pending["msg_id"],
        "uid": pending["uid"],
        "sequence": pending["sequence"],
        "command": pending,
        "attempts": 1,
    }

    # 6. Update or initialize state
    sent = []
    # 7. Validate the expected condition
    assert outbox.send_pending(
        lambda value: sent.append(value)
        or {"code": 200, "deduplicated": False}
    ) == 1
    # 8. Validate the expected condition
    assert sent == [pending]
    # 9. Validate the expected condition
    assert outbox.pending() == []
    # 10. Execute the operation
    outbox.close()


def test_outbox_rejects_reuse_of_a_msg_id_for_different_content(tmp_path):
    """Verify that outbox rejects reuse of a msg id for different content."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Execute the operation
    outbox.enqueue(command())

    # 2. Update or initialize state
    altered = command()
    # 3. Update or initialize state
    altered["payload"] = {"title": "Otro contenido"}
    # 4. Use resources within a scoped context
    with pytest.raises(ValueError, match="already used"):
        outbox.enqueue(altered)
    # 5. Execute the operation
    outbox.close()


def test_conflicting_command_is_kept_for_explicit_reconciliation(tmp_path):
    """Verify that conflicting command is kept for explicit reconciliation."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    pending = command()
    # 2. Execute the operation
    outbox.enqueue(pending)
    # 3. Update or initialize state
    response = {"code": 409, "result": {"reason": "sequence_gap"}}

    # 4. Use resources within a scoped context
    with pytest.raises(OutboxDeliveryError):
        outbox.send_pending(lambda _command: response)

    # 5. Validate the expected condition
    assert outbox.pending() == []
    # 6. Validate the expected condition
    assert outbox.conflicts()[0] == {
        "msg_id": pending["msg_id"],
        "uid": pending["uid"],
        "sequence": pending["sequence"],
        "command": pending,
        "attempts": 1,
        "error": {"command_error": response},
    }
    # 7. Execute the operation
    outbox.close()


def test_reconcile_persists_entries_and_advances_over_filtered_records(tmp_path):
    """Verify that reconcile persists entries and advances over filtered records."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    first = {"index": 2, "command": {"type": "REQUEST"}}
    # 2. Update or initialize state
    second = {"index": 3, "command": {"type": "REPLY"}}

    # 3. Validate the expected condition
    assert outbox.reconcile([first], next_cursor=2) == 2
    # 4. Validate the expected condition
    assert outbox.reconcile([second], next_cursor=4) == 4
    # 5. Validate the expected condition
    assert outbox.cursor() == 4
    # 6. Execute the operation
    outbox.close()


def test_reconcile_is_idempotent_for_a_replayed_page(tmp_path):
    """Verify that reconcile is idempotent for a replayed page."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    entry = {"index": 1, "command": {"type": "REQUEST"}}

    # 2. Validate the expected condition
    assert outbox.reconcile([entry], next_cursor=2) == 2
    # 3. Validate the expected condition
    assert outbox.reconcile([entry], next_cursor=2) == 2
    # 4. Execute the operation
    outbox.close()


def test_reconcile_rolls_back_entry_when_cursor_is_invalid(tmp_path):
    """Verify that reconcile rolls back entry when cursor is invalid."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    entry = {"index": 2, "command": {"type": "REQUEST"}}

    # 2. Use resources within a scoped context
    with pytest.raises(ValueError, match="precedes returned entries"):
        outbox.reconcile([entry], next_cursor=1)

    # 3. Validate the expected condition
    assert outbox.cursor() == 0
    # 4. Validate the expected condition
    assert outbox.synced_snapshot() == {
        "events": {},
        "attendance": {},
        "applied_index": 0,
    }
    # 5. Execute the operation
    outbox.close()


def test_reconcile_replaces_local_projection_with_authorized_snapshot(tmp_path):
    """Verify that reconcile replaces local projection with authorized snapshot."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    private = {
        "uid": "alice:event-1",
        "visibility": "private",
        "state": "CONFIRMED",
    }
    # 2. Update or initialize state
    public = {
        "uid": "bob:event-2",
        "visibility": "public",
        "state": "CONFIRMED",
    }

    # 3. Execute the operation
    outbox.reconcile(
        [],
        next_cursor=1,
        snapshot={
            "events": {private["uid"]: private},
            "attendance": {},
            "applied_index": 1,
        },
    )
    # 4. Execute the operation
    outbox.reconcile(
        [],
        next_cursor=2,
        snapshot={
            "events": {public["uid"]: public},
            "attendance": {},
            "applied_index": 2,
        },
    )

    # 5. Validate the expected condition
    assert outbox.synced_snapshot() == {
        "events": {public["uid"]: public},
        "attendance": {public["uid"]: {}},
        "applied_index": 2,
    }
    # 6. Execute the operation
    outbox.close()


def test_reconcile_rejects_noncontiguous_entries_without_server_cursor(tmp_path):
    """Verify that reconcile rejects noncontiguous entries without server cursor."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Use resources within a scoped context
    with pytest.raises(ValueError, match="not contiguous"):
        outbox.reconcile([{"index": 2}])
    # 2. Execute the operation
    outbox.close()


def test_permanently_rejected_command_is_parked_and_later_commands_continue(tmp_path):
    """Verify that permanently rejected command is parked and later commands continue."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    rejected = command("01J00000000000000000000011")
    # 2. Update or initialize state
    later = command("01J00000000000000000000012")
    # 3. Update or initialize state
    later["uid"] = "alice:01J00000000000000000000002"
    # 4. Execute the operation
    outbox.enqueue(rejected)
    # 5. Execute the operation
    outbox.enqueue(later)
    # 6. Update or initialize state
    response = {"code": 422, "result": {"reason": "invalid_event"}}

    # 7. Define a supporting implementation
    def send(current):
        """Deliver the message to the target and return its response."""
        # 0. Apply conditional handling
        if current["msg_id"] == rejected["msg_id"]:
            return response
        # 1. Return the prepared result
        return {"code": 200, "deduplicated": False}

    # 8. Use resources within a scoped context
    with pytest.raises(OutboxDeliveryError):
        outbox.send_pending(send)

    # 9. Validate the expected condition
    assert [item["msg_id"] for item in outbox.pending()] == [later["msg_id"]]
    # 10. Validate the expected condition
    assert outbox.rejected()[0]["msg_id"] == rejected["msg_id"]
    # 11. Validate the expected condition
    assert outbox.rejected()[0]["error"] == {"command_error": response}
    # 12. Validate the expected condition
    assert outbox.send_pending(send) == 1
    # 13. Validate the expected condition
    assert outbox.pending() == []
    # 14. Execute the operation
    outbox.close()


def test_retryable_status_keeps_the_command_pending(tmp_path):
    """Verify that retryable status keeps the command pending."""
    # 0. Update or initialize state
    outbox = Outbox(str(tmp_path / "outbox.db"))
    # 1. Update or initialize state
    pending = command()
    # 2. Execute the operation
    outbox.enqueue(pending)
    # 3. Update or initialize state
    response = {"code": 503, "result": {"reason": "no leader"}}

    # 4. Use resources within a scoped context
    with pytest.raises(OutboxDeliveryError):
        outbox.send_pending(lambda _command: response)

    # 5. Validate the expected condition
    assert [item["msg_id"] for item in outbox.pending()] == [pending["msg_id"]]
    # 6. Validate the expected condition
    assert outbox.rejected() == []
    # 7. Execute the operation
    outbox.close()
