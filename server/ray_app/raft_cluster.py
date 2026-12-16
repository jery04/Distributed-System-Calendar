"""Shared cluster helpers used by the native Raft cluster facade."""

from typing import Any, Dict, Tuple

from .fsm import CalendarFSM


def _run_calendar_query(
    snapshot: Dict[str, Any], method: str, args: Tuple[Any, ...]
) -> Dict[str, Any]:
    """Run a read-only calendar query against an immutable replica snapshot."""
    state = CalendarFSM.from_snapshot(snapshot)
    if method not in ("availability", "conflicts", "sync", "sync_for"):
        raise ValueError(f"raft: unsupported calendar query {method!r}")
    return getattr(state, method)(*args)


class NoLeaderError(Exception):
    """Raised when no replica currently acts as leader."""
