"""Clock abstraction so Raft timers can be tested deterministically."""

import time  # Imports time for implementation support
from typing import Protocol  # Imports Protocol from typing for implementation support


class Clock(Protocol):
    """Minimal monotonic clock used by election and heartbeat timers."""

    # 0. Define a supporting implementation
    def now(self) -> float:
        """Return the current time in seconds."""


class RealClock:
    """Monotonic clock for production use."""

    # 0. Define a supporting implementation
    def now(self) -> float:
        """Return the current clock value in seconds."""
        # 0. Return the prepared result
        return time.monotonic()


class FakeClock:
    """Controllable clock for tests; time only moves when ``advance`` is called."""

    # 0. Define a supporting implementation
    def __init__(self, start: float = 0.0) -> None:
        """Initialize the instance and its required state."""
        # 0. Apply conditional handling
        if start < 0:
            raise ValueError("clock: start must be non-negative")
        # 1. Update or initialize state
        self._now = start

    # 1. Define a supporting implementation
    def now(self) -> float:
        """Return the current clock value in seconds."""
        # 0. Return the prepared result
        return self._now

    # 2. Define a supporting implementation
    def advance(self, seconds: float) -> None:
        """Move the controlled clock forward by the requested duration."""
        # 0. Apply conditional handling
        if seconds < 0:
            raise ValueError("clock: cannot move backwards")
        # 1. Apply an in-place state update
        self._now += seconds
