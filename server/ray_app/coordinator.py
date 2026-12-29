"""Adapts calendar state-machine operations for local use."""

import threading  # Imports threading for implementation support
from typing import Any, Dict, List, Optional  # Imports Any, Dict, List, Optional from typing for implementation support

from .fsm import CalendarFSM, MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS  # Imports CalendarFSM, MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS from fsm for implementation support


class CoordinatorState:
    """Plain implementation used by the local coordinator."""

    # 0. Define a supporting implementation
    def __init__(self) -> None:
        """Initialize the instance and its required state."""
        # 0. Update or initialize state
        self.fsm = CalendarFSM()
        # 1. Update or initialize state
        self._sync_changed = threading.Condition()

    # 1. Define a supporting implementation
    def apply(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Apply a command without raising, matching the replicated adapter."""
        # 0. Use resources within a scoped context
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

    # 2. Define a supporting implementation
    def _rejected(self, reason: str) -> Dict[str, Any]:
        """Build a standard rejected-command response without raising an exception."""
        # 0. Return the prepared result
        return {
            "code": 422,
            "deduplicated": False,
            "applied_index": self.fsm.applied_index,
            "result": {"reason": reason},
        }

    # 3. Define a supporting implementation
    def snapshot(self) -> Dict[str, Any]:
        """Serialize the current state for durable snapshot storage."""
        # 0. Return the prepared result
        return self.fsm.read_snapshot()

    # 4. Define a supporting implementation
    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        # 0. Return the prepared result
        return self.fsm.accounts_snapshot()

    # 5. Define a supporting implementation
    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys."""
        # 0. Return the prepared result
        return self.fsm.device_keys_snapshot(user_id)

    # 6. Define a supporting implementation
    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        # 0. Return the prepared result
        return self.fsm.availability(users, start, end, viewer, exclude_uid)

    # 7. Define a supporting implementation
    def conflicts(self, user: str, start: str, end: str, exclude_uid: Optional[str] = None) -> Dict[str, Any]:
        """Return events that overlap the requested time range."""
        # 0. Return the prepared result
        return self.fsm.conflicts(user, start, end, exclude_uid)

    # 8. Define a supporting implementation
    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        # 0. Apply conditional handling
        if user_id is not None:
            return self.fsm.sync_for(user_id, since, limit, include_snapshot)
        # 1. Return the prepared result
        return self.fsm.sync(since, limit)

    # 9. Define a supporting implementation
    def sync_wait(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = MAX_SYNC_WAIT_SECONDS,
    ) -> Dict[str, Any]:
        """Wait briefly for an applied entry before returning sync data."""
        # 0. Apply conditional handling
        if (
            not isinstance(wait_timeout, (int, float))
            or isinstance(wait_timeout, bool)
            or wait_timeout < 0
            or wait_timeout > MAX_SYNC_WAIT_SECONDS
        ):
            raise ValueError("invalid_sync_wait")
        # 1. Apply conditional handling
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        # 2. Apply conditional handling
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise ValueError("invalid_sync_cursor")
        # 3. Use resources within a scoped context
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

    # 10. Define a supporting implementation
    def has_expired_events(self, now: str) -> bool:
        """Report whether any calendar events have expired."""
        # 0. Return the prepared result
        return self.fsm.has_expired_events(now)

    # 11. Define a supporting implementation
    def status(self) -> Dict[str, Any]:
        """Return the current service or replica status."""
        # 0. Update or initialize state
        snapshot = self.fsm.read_snapshot()
        # 1. Return the prepared result
        return {
            "service": "sd-calendario",
            "middleware": "local",
            "coordinator_alive": True,
            "applied_index": snapshot["applied_index"],
            "event_count": len(snapshot["events"]),
        }


Coordinator = CoordinatorState
