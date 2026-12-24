"""State-machine adapter used by Raft replicas."""

import json
from typing import Any, Dict, List, Optional

from pkg.protocol.canonical import canonical_bytes

from .fsm import CalendarFSM


class CalendarState:
    """CalendarFSM with the ``apply``/``snapshot``/``restore`` interface."""

    def __init__(self) -> None:
        """Initialize the instance and its required state."""
        self.fsm = CalendarFSM()

    def apply(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Apply a command, never raising: the replicated log must stay total."""
        try:
            return self.fsm.apply(command)
        except (KeyError, TypeError, ValueError) as exc:
            return self._rejected(str(exc))
        except Exception as exc:
            # Defence in depth: keep the exception class (deterministic across
            # replicas) but not its message, which may not be.
            return self._rejected(type(exc).__name__)

    def _rejected(self, reason: str) -> Dict[str, Any]:
        """Build a standard rejected-command response without raising an exception."""
        return {
            "code": 422,
            "deduplicated": False,
            "applied_index": self.fsm.applied_index,
            "result": {"reason": reason},
        }

    def snapshot(self) -> bytes:
        """Serialize the current state for durable snapshot storage."""
        return canonical_bytes(self.fsm.snapshot())

    def read_snapshot(self) -> Dict[str, Any]:
        """Return the domain projection without its sync history."""
        return self.fsm.read_snapshot()

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        return self.fsm.accounts_snapshot()

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        return self.fsm.device_keys_snapshot(user_id)

    def restore(self, data: bytes) -> None:
        """Replace the current state with the supplied snapshot."""
        self.fsm = CalendarFSM.from_snapshot(
            json.loads(data.decode("utf-8"))
        )

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        return self.fsm.availability(users, start, end, viewer, exclude_uid)

    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return events that overlap the requested time range."""
        return self.fsm.conflicts(user, start, end, exclude_uid)

    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        if user_id is not None:
            return self.fsm.sync_for(user_id, since, limit, include_snapshot)
        return self.fsm.sync(since, limit)

    def has_expired_events(self, now: str) -> bool:
        """Report whether any calendar events have expired."""
        return self.fsm.has_expired_events(now)
