"""Tests state behavior and its edge cases."""
from server.ray_app.state import CalendarState  # Imports CalendarState from server.ray_app.state for implementation support


def command(**overrides):
    """Build a state-machine command with the required envelope fields."""
    # 0. Update or initialize state
    data = {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": "01J00000000000000000000000",
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000001",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Diseño"},
    }
    # 1. Execute the operation
    data.update(overrides)
    # 2. Return the prepared result
    return data


def test_malformed_commands_are_rejected_without_raising():
    """Verify that malformed commands are rejected without raising."""
    # 0. Update or initialize state
    state = CalendarState()

    # 1. Update or initialize state
    result = state.apply(command(sequence=float("inf")))

    # 2. Validate the expected condition
    assert result["code"] == 422
    # 3. Validate the expected condition
    assert result["applied_index"] == 0
    # 4. Validate the expected condition
    assert state.fsm.applied_index == 0


def test_the_state_machine_keeps_working_after_a_rejected_command():
    """Verify that the state machine keeps working after a rejected command."""
    # 0. Update or initialize state
    state = CalendarState()
    # 1. Execute the operation
    state.apply(command(sequence=float("inf")))

    # 2. Update or initialize state
    result = state.apply(command(msg_id="01J00000000000000000000002"))

    # 3. Validate the expected condition
    assert result["code"] == 200
    # 4. Validate the expected condition
    assert state.fsm.applied_index == 1


def test_the_adapter_never_propagates_unexpected_exceptions(monkeypatch):
    """Verify that the adapter never propagates unexpected exceptions."""
    # 0. Update or initialize state
    state = CalendarState()

    # 1. Define a supporting implementation
    def boom(_command):
        """Raise an unexpected exception to test adapter error handling."""
        # 0. Report the error condition
        raise RuntimeError("boom")

    # 2. Execute the operation
    monkeypatch.setattr(state.fsm, "apply", boom)
    # 3. Update or initialize state
    result = state.apply(command())

    # 4. Validate the expected condition
    assert result["code"] == 422
    # 5. Validate the expected condition
    assert result["result"]["reason"] == "RuntimeError"
