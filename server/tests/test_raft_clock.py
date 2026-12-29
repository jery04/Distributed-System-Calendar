"""Tests raft clock behavior and its edge cases."""
import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.clock import FakeClock  # Imports FakeClock from server.ray_app.consensus.clock for implementation support


def test_fake_clock_only_moves_when_advanced():
    """Verify that fake clock only moves when advanced."""
    # 0. Update or initialize state
    clock = FakeClock(start=10)
    # 1. Validate the expected condition
    assert clock.now() == 10
    # 2. Execute the operation
    clock.advance(2.5)
    # 3. Validate the expected condition
    assert clock.now() == 12.5


def test_fake_clock_rejects_backwards_time():
    """Verify that fake clock rejects backwards time."""
    # 0. Update or initialize state
    clock = FakeClock()
    # 1. Use resources within a scoped context
    with pytest.raises(ValueError):
        clock.advance(-1)
