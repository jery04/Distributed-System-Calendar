"""Tests dedupe behavior and its edge cases."""
from server.ray_app.fsm import CalendarFSM  # Imports CalendarFSM from server.ray_app.fsm for implementation support


def test_same_msg_id_is_applied_once():
    """Verify that same msg id is applied once."""
    # 0. Update or initialize state
    fsm = CalendarFSM()
    # 1. Update or initialize state
    command = {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": "01J00000000000000000000003",
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000004",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Una vez"},
    }
    # 2. Update or initialize state
    first = fsm.apply(command)
    # 3. Update or initialize state
    second = fsm.apply(command)
    # 4. Validate the expected condition
    assert first["deduplicated"] is False
    # 5. Validate the expected condition
    assert second["deduplicated"] is True
    # 6. Validate the expected condition
    assert fsm.applied_index == 1
