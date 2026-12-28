"""Adapts calendar state-machine operations for local use."""

import threading
from typing import Any, Dict, List, Optional

from .fsm import CalendarFSM, MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS


class CoordinatorState:
    """Plain implementation used by the local coordinator."""

    def __init__(self) -> None:
        """Initialize the instance and its required state."""
        self.fsm = CalendarFSM()
        self._sync_changed = threading.Condition()

    def apply(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Apply a command without raising, matching the replicated adapter."""
        with self._sync_changed:
            previous_index = self.fsm.applied_index
            try:
                result = self.fsm.apply(command)
            except (KeyError, TypeError, ValueError) as exc:
                result = self._rejected(str(exc))
            except Exception as exc:
                result = self._rejected(type(exc).__name__)
            if self.fsm.applied_index > previous_index:
                self._sync_changed.notify_all()
            return result

    def _rejected(self, reason: str) -> Dict[str, Any]:
        """Build a standard rejected-command response without raising an exception."""
        return {
            "code": 422,
            "deduplicated": False,
            "applied_index": self.fsm.applied_index,
            "result": {"reason": reason},
        }

    def snapshot(self) -> Dict[str, Any]:
        """Serialize the current state for durable snapshot storage."""
        return self.fsm.read_snapshot()

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        return self.fsm.accounts_snapshot()

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        return self.fsm.device_keys_snapshot(user_id)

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

    def conflicts(self, user: str, start: str, end: str, exclude_uid: Optional[str] = None) -> Dict[str, Any]:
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

    def sync_wait(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = MAX_SYNC_WAIT_SECONDS,
    ) -> Dict[str, Any]:
        """Wait briefly for an applied entry before returning sync data."""
        if (
            not isinstance(wait_timeout, (int, float))
            or isinstance(wait_timeout, bool)
            or wait_timeout < 0
            or wait_timeout > MAX_SYNC_WAIT_SECONDS
        ):
            raise ValueError("invalid_sync_wait")
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise ValueError("invalid_sync_cursor")
        with self._sync_changed:
            if (
                not include_snapshot
                and self.fsm.applied_index <= since
                and wait_timeout
            ):
                self._sync_changed.wait_for(
                    lambda: self.fsm.applied_index > since,
                    timeout=wait_timeout,
                )
            return self.sync(since, limit, user_id, include_snapshot)

    def has_expired_events(self, now: str) -> bool:
        """Report whether any calendar events have expired."""
        return self.fsm.has_expired_events(now)

    def status(self) -> Dict[str, Any]:
        """Return the current service or replica status."""
        snapshot = self.fsm.read_snapshot()
        return {
            "service": "sd-calendario",
            "middleware": "local",
            "coordinator_alive": True,
            "applied_index": snapshot["applied_index"],
            "event_count": len(snapshot["events"]),
        }


Coordinator = CoordinatorState
