"""Shared cluster helpers used by the native Raft cluster facade."""

from typing import Any, Dict, Tuple  # Imports Any, Dict, Tuple from typing for implementation support

from .fsm import CalendarFSM  # Imports CalendarFSM from fsm for implementation support


def _run_calendar_query(
    snapshot: Dict[str, Any], method: str, args: Tuple[Any, ...]
) -> Dict[str, Any]:
    """Run a read-only calendar query against an immutable replica snapshot."""
    # 0. Update or initialize state
    state = CalendarFSM.from_snapshot(snapshot)
    # 1. Apply conditional handling
    if method not in ("availability", "conflicts", "sync", "sync_for"):
        raise ValueError(f"raft: unsupported calendar query {method!r}")
    # 2. Return the prepared result
    return getattr(state, method)(*args)


class NoLeaderError(Exception):
    """Raised when no replica currently acts as leader."""
