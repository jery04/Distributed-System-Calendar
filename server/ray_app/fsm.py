"""Implements deterministic calendar commands, visibility, synchronization, and queries."""
import copy  # Imports copy for implementation support
import re  # Imports re for implementation support
from datetime import datetime, timezone  # Imports datetime, timezone from datetime for implementation support
from typing import Any, Dict, List, Optional  # Imports Any, Dict, List, Optional from typing for implementation support

from pkg.protocol.envelope import RESERVED_USER_IDS, SYSTEM_USER_ID, Envelope  # Imports RESERVED_USER_IDS, SYSTEM_USER_ID, Envelope from pkg.protocol.envelope for implementation support

MAX_SYNC_LIMIT = 1000
MAX_SYNC_WAIT_SECONDS = 2.0
# The state machine keeps only a bounded window of applied commands for sync
# and dedupe. Snapshots no longer carry the whole history, so a long-lived
# cluster does not rewrite every command on each snapshot.
MAX_HISTORY_ENTRIES = 10_000
MAX_SEEN_PER_SENDER = 1_000
_OWNER_ONLY_EVENT_FIELDS = ("visibility", "availability", "privacy", "hide_from_freebusy")


def _without_owner_only_event_fields(value: Dict[str, Any]) -> Dict[str, Any]:
    """Remove event fields that only the owner is allowed to see."""
    # 0. Iterate through the items
    for field in _OWNER_ONLY_EVENT_FIELDS:
        value.pop(field, None)
    # 1. Update or initialize state
    payload = value.get("payload")
    # 2. Apply conditional handling
    if isinstance(payload, dict):
        for field in _OWNER_ONLY_EVENT_FIELDS:
            payload.pop(field, None)
    # 3. Return the prepared result
    return value


def masked_event_view_for_user(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    """Build the minimal representation for a private or free-busy event."""
    # 0. Apply conditional handling
    if (
        event.get("organizer") == user_id
        or user_id in event.get("participants", [])
    ):
        return None
    # 1. Update or initialize state
    payload = event.get("payload")
    # 2. Apply conditional handling
    if not isinstance(payload, dict):
        return None
    # 3. Update or initialize state
    start = payload.get("start")
    # 4. Update or initialize state
    end = payload.get("end")
    # 5. Apply conditional handling
    if not isinstance(start, str) or not isinstance(end, str):
        return None

    # 6. Update or initialize state
    permission = effective_event_share_permission(event, user_id, calendar_shares)
    # 8. Apply conditional handling
    if permission is None:
        if event.get("visibility", payload.get("visibility", "public")) == "private":
            if user_id in event.get("participants", []):
                return {
                    "uid": event["uid"],
                    "start": start,
                    "end": end,
                    "availability": "available" if payload.get("availability") == "free" else "busy",
                    "owner": event["organizer"],
                    "kind": event.get("kind", "personal"),
                    "calendar_id": payload.get("calendar_id"),
                    "masked": True,
                    "is_private": True,
                    "permission": "details",
                }
            return None
        return None

    # 9. Apply conditional handling
    if permission == "freebusy":
        if event.get("state") in ("CANCELLED", "EXPIRED", "NOT_CONFIRMED"):
            return None
        view = {
            "uid": event["uid"],
            "start": start,
            "end": end,
            "availability": "available" if payload.get("availability") == "free" else "busy",
            "owner": event["organizer"],
            "kind": event.get("kind", "personal"),
            "calendar_id": payload.get("calendar_id"),
            "masked": True,
            "permission": "freebusy",
        }
        if payload.get("hide_from_freebusy") is True:
            view["availability_hidden"] = True
        return view
    # 10. Apply conditional handling
    if event.get("visibility", payload.get("visibility", "public")) == "private":
        if permission in ("details", "edit"):
            return {
                "uid": event["uid"],
                "start": start,
                "end": end,
                "availability": "available" if payload.get("availability") == "free" else "busy",
                "owner": event["organizer"],
                "kind": event.get("kind", "personal"),
                "calendar_id": payload.get("calendar_id"),
                "masked": True,
                "is_private": True,
                "permission": permission,
            }
    # 11. Return the prepared result
    return None


def event_view_for_user(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """Build the event representation visible to the specified user."""
    # 0. Update or initialize state
    view = copy.deepcopy(event)
    # 1. Apply conditional handling
    if event.get("organizer") == user_id:
        return view

    # 2. Update or initialize state
    payload = event.get("payload")
    # 3. Update or initialize state
    visibility = event.get(
        "visibility",
        payload.get("visibility", "public") if isinstance(payload, dict) else "public",
    )
    # 4. Update or initialize state
    permission = effective_event_share_permission(event, user_id, calendar_shares or {})
    # 6. Apply conditional handling
    if visibility == "private":
        if user_id in event.get("participants", []):
            view = copy.deepcopy(event)
            _without_owner_only_event_fields(view)
            return view
        masked = masked_event_view_for_user(event, user_id, calendar_shares or {})
        if masked is not None:
            return masked
        _without_owner_only_event_fields(view)
    else:
        _without_owner_only_event_fields(view)
        if isinstance(payload, dict) and payload.get("hide_from_freebusy") is True:
            view["availability_hidden"] = True
        elif isinstance(payload, dict) and permission in ("details", "edit"):
            view["availability"] = (
                "available" if payload.get("availability") == "free" else "busy"
            )
    # 7. Return the prepared result
    return view


def event_calendar_shares(
    event: Dict[str, Any],
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> List[Dict[str, Any]]:
    """Find shares for the assigned calendar from its organizer or participants."""
    # 0. Update or initialize state
    payload = event.get("payload")
    # 1. Update or initialize state
    calendar_id = payload.get("calendar_id") if isinstance(payload, dict) else None
    event_kind = event.get("kind")
    if event_kind not in ("personal", "group") and isinstance(payload, dict):
        event_kind = payload.get("kind")
    if event_kind not in ("personal", "group"):
        event_kind = None
    # 2. Apply conditional handling
    if not isinstance(calendar_id, str):
        calendar_id = event_kind
    # 3. Apply conditional handling
    if calendar_id is None:
        return []
    calendar_ids = [calendar_id]
    if event_kind == "personal":
        calendar_ids.append("personal")
    elif event_kind == "group":
        calendar_ids.append("group")
    # 4. Update or initialize state
    owners = [event.get("organizer")]
    # 5. Apply conditional handling
    if event_kind == "group" and "group" in calendar_ids:
        participants = event.get("participants", [])
        if isinstance(participants, list):
            owners.extend(participants)
    # 6. Update or initialize state
    shares = []
    # 7. Iterate through the items
    for owner in dict.fromkeys(owners):
        owner_shares = calendar_shares.get(owner)
        if not isinstance(owner_shares, dict):
            continue
        for shared_calendar_id in dict.fromkeys(calendar_ids):
            if (
                event_kind == "group"
                and shared_calendar_id != "group"
                and owner != event.get("organizer")
            ):
                continue
            share = owner_shares.get(shared_calendar_id)
            if isinstance(share, dict):
                shares.append({**share, "_owner": owner})
    # 8. Return the prepared result
    return shares


def share_permission_for_user(
    share: Dict[str, Any],
    user_id: str,
) -> Optional[str]:
    """Get the permission assigned to one recipient in a calendar share."""
    # 0. Apply conditional handling
    if user_id not in share.get("users", []):
        return None
    # 1. Update or initialize state
    permissions = share.get("permissions")
    # 2. Apply conditional handling
    if isinstance(permissions, dict):
        permission = permissions.get(user_id)
        if permission in ("freebusy", "free_busy"):
            return "freebusy"
        if permission in ("details", "view_details"):
            return "details"
        if permission == "edit":
            return "edit"
    # 3. Update or initialize state
    permission = share.get("permission")
    # 4. Apply conditional handling
    if permission in ("freebusy", "free_busy"):
        return "freebusy"
    # 5. Apply conditional handling
    if permission in ("details", "view_details"):
        return "details"
    # 6. Return the prepared result
    return "edit" if permission == "edit" else None


def effective_event_share_permission(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> Optional[str]:
    """Resolve event share access while enforcing calendar and organizer rules."""
    permission_rank = {"freebusy": 0, "details": 1, "edit": 2}
    payload = event.get("payload")
    event_kind = event.get("kind")
    if event_kind not in ("personal", "group") and isinstance(payload, dict):
        event_kind = payload.get("kind")
    if (
        event_kind == "group"
        and event.get("state") in ("PROPOSED", "NOT_CONFIRMED")
    ):
        return None
    calendar_id = payload.get("calendar_id") if isinstance(payload, dict) else None
    if (
        event_kind in ("personal", "group")
        and isinstance(calendar_id, str)
        and calendar_id != ("group" if event_kind == "group" else "personal")
    ):
        owner_shares = calendar_shares.get(event.get("organizer"), {})
        assigned_share = (
            owner_shares.get(calendar_id)
            if isinstance(owner_shares, dict)
            else None
        )
        if isinstance(assigned_share, dict):
            assigned_permission = share_permission_for_user(assigned_share, user_id)
            if assigned_permission is not None:
                return assigned_permission

    permissions = []
    for share in event_calendar_shares(event, calendar_shares):
        permission = share_permission_for_user(share, user_id)
        if (
            event_kind == "group"
            and permission == "edit"
            and share.get("_owner") != event.get("organizer")
        ):
            permission = "details"
        if permission is not None:
            permissions.append(permission)
    return min(permissions, key=permission_rank.__getitem__) if permissions else None


def freebusy_event_view_for_user(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    """Build the minimal event view granted by a free-busy calendar share."""
    # 0. Apply conditional handling
    if (
        event.get("organizer") == user_id
        or user_id in event.get("participants", [])
    ):
        return None
    # 1. Apply conditional handling
    if event.get("state") in ("CANCELLED", "EXPIRED", "NOT_CONFIRMED"):
        return None
    # 2. Update or initialize state
    payload = event.get("payload")
    # 3. Apply conditional handling
    if not isinstance(payload, dict):
        return None
    # 4. Update or initialize state
    start = payload.get("start")
    # 5. Update or initialize state
    end = payload.get("end")
    # 6. Apply conditional handling
    if not isinstance(start, str) or not isinstance(end, str):
        return None
    # 7. Apply conditional handling
    if effective_event_share_permission(event, user_id, calendar_shares) != "freebusy":
        return None
    # 8. Update or initialize state
    view = {
        "uid": event["uid"],
        "start": start,
        "end": end,
        "availability": "available" if payload.get("availability") == "free" else "busy",
        "owner": event["organizer"],
        "kind": event.get("kind", "personal"),
        "calendar_id": payload.get("calendar_id"),
        "masked": True,
        "permission": "freebusy",
    }
    # 9. Apply conditional handling
    if payload.get("hide_from_freebusy") is True:
        view["availability_hidden"] = True
    # 10. Return the prepared result
    return view


def command_view_for_user(
    command: Dict[str, Any], event: Dict[str, Any], user_id: str
) -> Dict[str, Any]:
    """Build a user-specific command view with private fields redacted."""
    # 0. Update or initialize state
    view = copy.deepcopy(command)
    # 1. Apply conditional handling
    if event.get("organizer") != user_id:
        _without_owner_only_event_fields(view)
    # 2. Return the prepared result
    return view


class CalendarFSM:
    """Deterministic, in-memory state machine. No clocks or randomness."""

    # 0. Define a supporting implementation
    def __init__(self) -> None:
        """Initialize the instance and its required state."""
        # 0. Update or initialize typed state
        self.accounts: Dict[str, Dict[str, str]] = {}
        # 1. Update or initialize typed state
        self.device_keys: Dict[str, Dict[str, str]] = {}
        # 2. Update or initialize typed state
        self.events: Dict[str, Dict[str, Any]] = {}
        # 3. Update or initialize typed state
        self.attendance: Dict[str, Dict[str, str]] = {}
        # 4. Update or initialize typed state
        self.counters: Dict[str, Dict[str, Any]] = {}
        # 5. Update or initialize typed state
        self.calendar_shares: Dict[str, Dict[str, Dict[str, Any]]] = {}
        # 6. Update or initialize typed state
        self.busy: Dict[str, Dict[str, Any]] = {}
        # 7. Update or initialize typed state
        self.seen: Dict[str, Dict[str, Dict[str, Any]]] = {}
        # 8. Update or initialize typed state
        self.log: List[Dict[str, Any]] = []
        # 9. Update or initialize state
        self.applied_index = 0

    # 1. Define a supporting implementation
    def apply(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Apply a command and return its result."""
        # 0. Apply conditional handling
        if data.get("internal_type") == "REGISTER_ACCOUNT":
            return self._register_account(data)
        # 1. Apply conditional handling
        if data.get("internal_type") == "REGISTER_DEVICE_KEY":
            return self._register_device_key(data)

        # 2. Update or initialize state
        envelope = Envelope.from_dict(data)
        # 3. Execute the operation
        envelope.validate()

        # 4. Update or initialize state
        msg_id = envelope.msg_id
        # 5. Update or initialize state
        sender_seen = self.seen.get(envelope.sender_id, {})
        # 6. Update or initialize state
        previous = sender_seen.get(msg_id)
        # 7. Apply conditional handling
        if previous is None:
            previous = self.seen.get("*", {}).get(msg_id)
        # 8. Apply conditional handling
        if previous is not None:
            previous = copy.deepcopy(previous)
            return {
                "code": 200,
                "deduplicated": True,
                "applied_index": previous["applied_index"],
                "result": previous["result"],
            }

        # 9. Apply conditional handling
        if envelope.type == "REQUEST":
            result = self._request(envelope)
        elif envelope.type == "REPLY":
            result = self._reply(envelope)
        elif envelope.type == "COUNTER":
            result = self._counter(envelope)
        elif envelope.type == "DECLINECOUNTER":
            result = self._decline_counter(envelope)
        elif envelope.type == "REANCHOR":
            result = self._reanchor(envelope)
        elif envelope.type == "CANCEL":
            result = self._cancel(envelope)
        elif envelope.type == "CLOSE_POLL":
            result = self._close_poll(envelope)
        elif envelope.type == "REOPEN":
            result = self._reopen(envelope)
        elif envelope.type == "BUSY_UPDATE":
            result = self._busy_update(envelope)
        elif envelope.type == "SHARE_CALENDAR":
            result = self._share_calendar(envelope)
        elif envelope.type == "RESPOND_CALENDAR_SHARE":
            result = self._respond_calendar_share(envelope)
        elif envelope.type == "EVALUATE":
            result = self._evaluate(envelope)
        else:
            result = {"code": 422, "reason": "unsupported_command"}

        # 10. Update or initialize state
        code = int(result.pop("code", 200))
        # 11. Apply conditional handling
        if code != 200:
            return {
                "code": code,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": result,
            }

        # 12. Apply an in-place state update
        self.applied_index += 1
        # 13. Update or initialize state
        sender_seen = self.seen.setdefault(envelope.sender_id, {})
        # 14. Update or initialize state
        sender_seen[msg_id] = {
            "applied_index": self.applied_index,
            "result": copy.deepcopy(result),
        }
        # 15. Apply conditional handling
        if len(sender_seen) > MAX_SEEN_PER_SENDER:
            for stale in list(sender_seen)[: len(sender_seen) - MAX_SEEN_PER_SENDER]:
                del sender_seen[stale]
        # 16. Execute the operation
        self._append_history(
            {
                "index": self.applied_index,
                "msg_id": msg_id,
                "command": copy.deepcopy(data),
                "result": copy.deepcopy(result),
            }
        )
        # 17. Return the prepared result
        return {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": result,
        }

    # 2. Define a supporting implementation
    def _append_history(self, entry: Dict[str, Any]) -> None:
        """Append history."""
        # 0. Execute the operation
        self.log.append(entry)
        # 1. Update or initialize state
        overflow = len(self.log) - MAX_HISTORY_ENTRIES
        # 2. Apply conditional handling
        if overflow > 0:
            del self.log[:overflow]

    # 3. Define a supporting implementation
    def _register_account(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Register account."""
        # 0. Update or initialize state
        user_id = command.get("user_id")
        # 1. Update or initialize state
        password_salt = command.get("password_salt")
        # 2. Update or initialize state
        password_hash = command.get("password_hash")
        # 3. Update or initialize state
        password_kdf = command.get("password_kdf", "pbkdf2-sha256")
        # 4. Apply conditional handling
        if (
            not isinstance(user_id, str)
            or user_id in RESERVED_USER_IDS
            or re.fullmatch(r"[a-z0-9][a-z0-9_.-]{2,31}", user_id) is None
            or not isinstance(password_salt, str)
            or re.fullmatch(r"[0-9a-f]{32}", password_salt) is None
            or not isinstance(password_hash, str)
            or re.fullmatch(r"[0-9a-f]{64}", password_hash) is None
            or password_kdf not in ("pbkdf2-sha256", "scrypt")
        ):
            return {
                "code": 422,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": {"reason": "invalid_account"},
            }
        # 5. Apply conditional handling
        if user_id in self.accounts:
            return {
                "code": 409,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": {"reason": "user_id_taken"},
            }

        # 6. Update or initialize state
        account = {
            "password_salt": password_salt,
            "password_hash": password_hash,
        }
        # 7. Apply conditional handling
        if password_kdf != "pbkdf2-sha256":
            account["password_kdf"] = password_kdf
        # 8. Update or initialize state
        self.accounts[user_id] = account
        # 9. Apply an in-place state update
        self.applied_index += 1
        # 10. Update or initialize state
        result = {"ok": True, "user_id": user_id}
        # 11. Execute the operation
        self._append_history(
            {
                "index": self.applied_index,
                "msg_id": f"register:{user_id}",
                "command": copy.deepcopy(command),
                "result": copy.deepcopy(result),
            }
        )
        # 12. Return the prepared result
        return {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": result,
        }

    # 4. Define a supporting implementation
    def _register_device_key(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Register one user's Ed25519 device public key deterministically."""
        # 0. Update or initialize state
        user_id = command.get("user_id")
        # 1. Update or initialize state
        key_id = command.get("key_id")
        # 2. Update or initialize state
        public_key = command.get("public_key")
        # 3. Update or initialize state
        binding = (
            re.fullmatch(r"did:([a-z0-9][a-z0-9_.-]{2,31}):([0-9a-f]{12})", key_id)
            if isinstance(key_id, str)
            else None
        )
        # 4. Apply conditional handling
        if (
            not isinstance(user_id, str)
            or user_id in RESERVED_USER_IDS
            or re.fullmatch(r"[a-z0-9][a-z0-9_.-]{2,31}", user_id) is None
            or binding is None
            or binding.group(1) != user_id
            or not isinstance(public_key, str)
            or re.fullmatch(r"[0-9a-f]{64}", public_key) is None
            or binding.group(2) != public_key[:12]
        ):
            return {
                "code": 422,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": {"reason": "invalid_device_key"},
            }
        # 5. Iterate through the items
        for other_user, keys in self.device_keys.items():
            if other_user == user_id:
                continue
            for other_public in keys.values():
                if other_public == public_key:
                    return {
                        "code": 422,
                        "deduplicated": False,
                        "applied_index": self.applied_index,
                        "result": {"reason": "invalid_device_key"},
                    }
        # 6. Update or initialize state
        existing = self.device_keys.get(user_id, {}).get(key_id)
        # 7. Apply conditional handling
        if existing is not None:
            if existing == public_key:
                return {
                    "code": 200,
                    "deduplicated": True,
                    "applied_index": self.applied_index,
                    "result": {
                        "ok": True,
                        "user_id": user_id,
                        "key_id": key_id,
                    },
                }
            return {
                "code": 409,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": {"reason": "key_id_taken"},
            }

        # 8. Update or initialize state
        self.device_keys.setdefault(user_id, {})[key_id] = public_key
        # 9. Apply an in-place state update
        self.applied_index += 1
        # 10. Update or initialize state
        result = {"ok": True, "user_id": user_id, "key_id": key_id}
        # 11. Execute the operation
        self._append_history(
            {
                "index": self.applied_index,
                "msg_id": f"device-key:{user_id}:{key_id}",
                "command": copy.deepcopy(command),
                "result": copy.deepcopy(result),
            }
        )
        # 12. Return the prepared result
        return {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": result,
        }

    # 5. Define a supporting implementation
    def _request(self, envelope: Envelope) -> Dict[str, Any]:
        """Create a calendar request after validating participants and event details."""
        # 0. Update or initialize state
        uid = envelope.uid
        # 1. Update or initialize state
        existing = self.events.get(uid)
        # 2. Handle guarded operations and failures
        try:
            if existing is None:
                payload = self._event_payload(envelope.payload)
            else:
                payload = self._event_payload(
                    envelope.payload,
                    default_kind=existing["kind"],
                    default_visibility=existing.get("visibility", "public"),
                    default_participants=existing["participants"],
                )
        except ValueError as exc:
            return {"code": 422, "reason": str(exc)}

        # 3. Update or initialize state
        kind = payload["kind"]
        # 4. Update or initialize state
        participants = payload["participants"]
        # 5. Apply conditional handling
        if kind == "group" and not participants:
            return {"code": 422, "reason": "group_requires_participants"}

        # 6. Apply conditional handling
        if existing is None:
            if envelope.sequence != 1:
                return {"code": 409, "reason": "creation_sequence_required"}
            if self._has_conflict(envelope.sender_id, payload):
                return {"code": 409, "reason": "organizer_schedule_conflict"}
            self.events[uid] = {
                "uid": uid,
                "sequence": envelope.sequence,
                "state": "CONFIRMED" if kind == "personal" else "PROPOSED",
                "organizer": envelope.sender_id,
                "kind": kind,
                "participants": participants,
                "visibility": payload["visibility"],
                "payload": payload,
            }
            self.attendance.setdefault(uid, {})
            return {"ok": True, "uid": uid, "state": self.events[uid]["state"]}

        # 7. Apply conditional handling
        if not self._can_edit_event(existing, envelope.sender_id):
            return {"code": 403, "reason": "organizer_only"}
        # 8. Apply conditional handling
        if envelope.sender_id != existing["organizer"]:
            for field in _OWNER_ONLY_EVENT_FIELDS:
                if field == "visibility":
                    payload[field] = existing.get(field, "public")
                elif field in existing["payload"]:
                    payload[field] = copy.deepcopy(existing["payload"][field])
                else:
                    payload.pop(field, None)
        # 9. Apply conditional handling
        if envelope.sequence <= existing["sequence"]:
            return {"code": 409, "reason": "stale_sequence"}
        # 10. Apply conditional handling
        if existing["state"] in ("EXPIRED", "CANCELLED"):
            code = 410 if existing["state"] == "CANCELLED" else 409
            return {"code": code, "reason": "terminal_event"}
        # 11. Apply conditional handling
        if envelope.sequence != existing["sequence"] + 1:
            return {"code": 409, "reason": "sequence_gap"}
        # 12. Apply conditional handling
        if kind != existing["kind"]:
            return {"code": 422, "reason": "event_kind_is_immutable"}
        # 13. Apply conditional handling
        if self._has_conflict(envelope.sender_id, payload, exclude_uid=uid):
            return {"code": 409, "reason": "organizer_schedule_conflict"}

        # 14. Update or initialize state
        reopens_group = existing["kind"] == "group" and (
            self._parse_datetime(payload.get("start"))
            != self._parse_datetime(existing["payload"].get("start"))
            or self._parse_datetime(payload.get("end"))
            != self._parse_datetime(existing["payload"].get("end"))
            or any(user not in existing["participants"] for user in participants)
        )
        # 15. Update or initialize state
        existing["sequence"] = envelope.sequence
        # 16. Update or initialize state
        existing["payload"] = payload
        # 17. Update or initialize state
        existing["visibility"] = payload["visibility"]
        # 18. Update or initialize state
        existing["participants"] = participants
        # 19. Apply conditional handling
        if reopens_group:
            self.counters.pop(uid, None)
            self.attendance[uid] = {}
            existing["state"] = "PROPOSED"
        elif existing["kind"] != "group":
            self.counters.pop(uid, None)
            existing["state"] = "CONFIRMED"
        else:
            self.attendance[uid] = {
                user: response
                for user, response in self.attendance.get(uid, {}).items()
                if user in participants
            }
        # 20. Return the prepared result
        return {"ok": True, "uid": uid, "state": existing["state"]}

    # 6. Define a supporting implementation
    def _reply(self, envelope: Envelope) -> Dict[str, Any]:
        """Apply an attendee reply to a calendar request."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if event["state"] in ("EXPIRED", "CANCELLED"):
            return {"code": 410, "reason": "terminal_event"}
        # 3. Apply conditional handling
        if envelope.sender_id not in event["participants"]:
            return {"code": 403, "reason": "not_an_attendee"}

        # 4. Update or initialize state
        response = str(envelope.payload.get("partstat", "")).upper()
        # 5. Apply conditional handling
        if response not in ("ACCEPTED", "DECLINED", "TENTATIVE"):
            return {"code": 422, "reason": "invalid_partstat"}
        # 6. Apply conditional handling
        if envelope.sequence != event["sequence"]:
            return {"code": 409, "reason": "stale_sequence"}
        # 7. Apply conditional handling
        if event["state"] != "PROPOSED":
            late = "LATE_" + response
            self.attendance.setdefault(envelope.uid, {})[envelope.sender_id] = late
            return {"ok": True, "uid": envelope.uid, "partstat": late}

        # 8. Apply conditional handling
        if response == "ACCEPTED" and self._has_conflict(
            envelope.sender_id, event["payload"], exclude_uid=envelope.uid
        ):
            return {"code": 409, "reason": "attendee_schedule_conflict"}

        # 9. Update or initialize state
        self.attendance.setdefault(envelope.uid, {})[envelope.sender_id] = response
        # 10. Apply conditional handling
        if self._confirmation_reached(event):
            event["state"] = "CONFIRMED"
        elif not self._confirmation_is_possible(event):
            event["state"] = "NOT_CONFIRMED"
        # 11. Return the prepared result
        return {"ok": True, "uid": envelope.uid, "partstat": response}

    # 7. Define a supporting implementation
    def _counter(self, envelope: Envelope) -> Dict[str, Any]:
        """Record a proposed alternative time for a calendar event."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if envelope.sender_id not in event["participants"]:
            return {"code": 403, "reason": "not_an_attendee"}
        # 3. Update or initialize state
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        # 4. Apply conditional handling
        if sequence_error:
            return sequence_error
        # 5. Apply conditional handling
        if event["state"] in ("EXPIRED", "CANCELLED"):
            return {"code": 410, "reason": "terminal_event"}
        # 6. Apply conditional handling
        if event["state"] != "PROPOSED":
            return {"code": 409, "reason": "poll_closed"}
        # 7. Update or initialize state
        start = envelope.payload.get("proposed_start")
        # 8. Update or initialize state
        end = envelope.payload.get("proposed_end")
        # 9. Apply conditional handling
        if not self._valid_window(start, end):
            return {"code": 422, "reason": "invalid_counter_window"}
        # 10. Apply conditional handling
        if self._has_conflict(envelope.sender_id, {"start": start, "end": end}, exclude_uid=envelope.uid):
            return {"code": 409, "reason": "attendee_schedule_conflict"}
        # 11. Update or initialize state
        self.counters.setdefault(envelope.uid, {})[envelope.sender_id] = copy.deepcopy(
            envelope.payload
        )
        # 12. Update or initialize state
        event["sequence"] = envelope.sequence
        # The proposed time changed: replies to the previous time no longer
        # count towards confirmation and must be re-sent for the new one.
        # 13. Update or initialize state
        self.attendance[envelope.uid] = {}
        # 14. Return the prepared result
        return {"ok": True, "uid": envelope.uid, "counter": envelope.payload}

    # 8. Define a supporting implementation
    def _decline_counter(self, envelope: Envelope) -> Dict[str, Any]:
        """Remove the selected alternative-time proposal from an event."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        # 3. Update or initialize state
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        # 4. Apply conditional handling
        if sequence_error:
            return sequence_error
        # 5. Update or initialize state
        counter_user = envelope.payload.get("counter_user")
        # 6. Update or initialize state
        counters = self.counters.get(envelope.uid, {})
        # 7. Apply conditional handling
        if not isinstance(counter_user, str) or counter_user not in counters:
            return {"code": 409, "reason": "unknown_counter"}
        # 8. Remove state that is no longer needed
        del counters[counter_user]
        # 9. Apply conditional handling
        if not counters:
            self.counters.pop(envelope.uid, None)
        # 10. Update or initialize state
        event["sequence"] = envelope.sequence
        # 11. Return the prepared result
        return {
            "ok": True,
            "uid": envelope.uid,
            "counter_user": counter_user,
            "state": event["state"],
        }

    # 9. Define a supporting implementation
    def _reanchor(self, envelope: Envelope) -> Dict[str, Any]:
        """Apply an accepted alternative time and update the event state."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        # 3. Update or initialize state
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        # 4. Apply conditional handling
        if sequence_error:
            return sequence_error
        # 5. Apply conditional handling
        if event["state"] in ("CANCELLED", "EXPIRED"):
            return {"code": 410, "reason": "terminal_event"}
        # 6. Update or initialize state
        counter_user = envelope.payload.get("counter_user")
        # 7. Apply conditional handling
        if not isinstance(counter_user, str):
            return {"code": 409, "reason": "unknown_counter"}
        # 8. Update or initialize state
        counter = self.counters.get(envelope.uid, {}).get(counter_user)
        # 9. Apply conditional handling
        if counter is None:
            return {"code": 409, "reason": "unknown_counter"}
        # 10. Update or initialize state
        start = counter.get("proposed_start")
        # 11. Update or initialize state
        end = counter.get("proposed_end")
        # 12. Apply conditional handling
        if not self._valid_window(start, end):
            return {"code": 422, "reason": "invalid_counter_window"}
        # 13. Apply conditional handling
        if self._has_conflict(
            envelope.sender_id,
            {"start": start, "end": end},
            exclude_uid=envelope.uid,
        ):
            return {"code": 409, "reason": "organizer_schedule_conflict"}
        # 14. Update or initialize state
        event["payload"]["start"] = start
        # 15. Update or initialize state
        event["payload"]["end"] = end
        # 16. Update or initialize state
        event["payload"]["deadline_utc"] = start
        # 17. Update or initialize state
        event["sequence"] = envelope.sequence
        # 18. Update or initialize state
        event["state"] = "PROPOSED"
        # 19. Update or initialize state
        self.attendance[envelope.uid] = {}
        # 20. Execute the operation
        self.counters.pop(envelope.uid, None)
        # 21. Return the prepared result
        return {
            "ok": True,
            "uid": envelope.uid,
            "state": "PROPOSED",
            "start": start,
            "end": end,
        }

    # 10. Define a supporting implementation
    def _evaluate(self, envelope: Envelope) -> Dict[str, Any]:
        """Expire outdated event proposals and update the calendar state."""
        # 0. Apply conditional handling
        if envelope.sender_id != SYSTEM_USER_ID:
            return {"code": 403, "reason": "system_command_only"}
        # 1. Update or initialize state
        now = self._parse_datetime(envelope.payload.get("now"))
        # 2. Apply conditional handling
        if now is None:
            return {"code": 422, "reason": "invalid_evaluation_time"}
        # 3. Update or initialize state
        expired = []
        # 4. Iterate through the items
        for uid, event in self.events.items():
            deadline = self._parse_datetime(event["payload"].get("deadline_utc"))
            if (
                event["state"] == "PROPOSED"
                and deadline is not None
                and deadline <= now
            ):
                event["state"] = "EXPIRED"
                event["sequence"] += 1
                self.counters.pop(uid, None)
                expired.append(uid)
        # 5. Return the prepared result
        return {"ok": True, "type": "EVALUATE", "expired": expired}

    # 11. Define a supporting implementation
    def has_expired_events(self, now: str) -> bool:
        """Report whether any calendar events have expired."""
        # 0. Update or initialize state
        evaluated_at = self._parse_datetime(now)
        # 1. Apply conditional handling
        if evaluated_at is None:
            return False
        # 2. Return the prepared result
        return any(
            event["state"] == "PROPOSED"
            and (deadline := self._parse_datetime(event["payload"].get("deadline_utc")))
            is not None
            and deadline <= evaluated_at
            for event in self.events.values()
        )

    # 12. Define a supporting implementation
    def _close_poll(self, envelope: Envelope) -> Dict[str, Any]:
        """Close poll."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        # 3. Update or initialize state
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        # 4. Apply conditional handling
        if sequence_error:
            return sequence_error
        # 5. Apply conditional handling
        if event["state"] != "PROPOSED":
            return {"code": 409, "reason": "poll_closed"}
        # 6. Apply conditional handling
        if (
            str(event["payload"].get("confirmation_rule", "ALL")).upper() == "ORGANIZER"
            or self._confirmation_reached(event)
        ):
            event["state"] = "CONFIRMED"
        else:
            event["state"] = "NOT_CONFIRMED"
        # 7. Update or initialize state
        event["sequence"] = envelope.sequence
        # 8. Return the prepared result
        return {"ok": True, "uid": envelope.uid, "state": event["state"]}

    # 13. Define a supporting implementation
    def _reopen(self, envelope: Envelope) -> Dict[str, Any]:
        """Reopen an event poll and reset its confirmation state."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        # 3. Apply conditional handling
        if event["kind"] != "group":
            return {"code": 409, "reason": "poll_not_supported_for_personal_event"}
        # 4. Update or initialize state
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        # 5. Apply conditional handling
        if sequence_error:
            return sequence_error
        # 6. Apply conditional handling
        if event["state"] in ("CANCELLED", "EXPIRED"):
            return {"code": 410, "reason": "terminal_event"}
        # 7. Apply conditional handling
        if event["state"] == "PROPOSED":
            return {"code": 409, "reason": "poll_already_open"}
        # 8. Update or initialize state
        event["state"] = "PROPOSED"
        # 9. Update or initialize state
        event["sequence"] = envelope.sequence
        # 10. Apply conditional handling
        if envelope.payload.get("reask", True):
            self.attendance[envelope.uid] = {}
        # 11. Return the prepared result
        return {"ok": True, "uid": envelope.uid, "state": "PROPOSED"}

    # 14. Define a supporting implementation
    def _confirmation_reached(self, event: Dict[str, Any]) -> bool:
        """Check whether the event has reached its required confirmation threshold."""
        # 0. Update or initialize state
        participants = event["participants"]
        # 1. Update or initialize state
        rule = str(event["payload"].get("confirmation_rule", "ALL")).upper()
        # 2. Apply conditional handling
        if rule == "ORGANIZER":
            return False
        # 3. Apply conditional handling
        if rule == "MAJORITY":
            required = len(participants) // 2 + 1
        elif rule == "QUORUM":
            required = event["payload"].get("quorum", len(participants))
            if not isinstance(required, int) or isinstance(required, bool) or required < 1:
                required = len(participants)
        else:
            required = len(participants)
        # 4. Update or initialize state
        accepted = sum(
            self.attendance.get(event["uid"], {}).get(user) == "ACCEPTED"
            for user in participants
        )
        # 5. Return the prepared result
        return bool(participants) and accepted >= required

    # 15. Define a supporting implementation
    def _confirmation_is_possible(self, event: Dict[str, Any]) -> bool:
        """Check whether the event can still reach its confirmation threshold."""
        # 0. Update or initialize state
        participants = event["participants"]
        # 1. Update or initialize state
        rule = str(event["payload"].get("confirmation_rule", "ALL")).upper()
        # 2. Apply conditional handling
        if rule == "ORGANIZER":
            return True
        # 3. Apply conditional handling
        if rule == "MAJORITY":
            required = len(participants) // 2 + 1
        elif rule == "QUORUM":
            required = event["payload"].get("quorum", len(participants))
            if not isinstance(required, int) or isinstance(required, bool) or required < 1:
                required = len(participants)
        else:
            required = len(participants)
        # 4. Update or initialize state
        attendance = self.attendance.get(event["uid"], {})
        # 5. Update or initialize state
        accepted = sum(attendance.get(user) == "ACCEPTED" for user in participants)
        # 6. Update or initialize state
        unanswered = sum(user not in attendance for user in participants)
        # 7. Return the prepared result
        return accepted + unanswered >= required

    # 16. Define a supporting implementation
    def _cancel(self, envelope: Envelope) -> Dict[str, Any]:
        """Cancel an event and update its related calendar state."""
        # 0. Update or initialize state
        event = self.events.get(envelope.uid)
        # 1. Apply conditional handling
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        # 2. Apply conditional handling
        if not self._can_edit_event(event, envelope.sender_id):
            return {"code": 403, "reason": "organizer_only"}
        # 3. Update or initialize state
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        # 4. Apply conditional handling
        if sequence_error:
            return sequence_error
        # 5. Update or initialize state
        event["sequence"] = envelope.sequence
        # 6. Apply conditional handling
        if event["state"] == "CANCELLED":
            return {"ok": True, "uid": envelope.uid, "state": "CANCELLED", "idempotent": True}
        # 7. Update or initialize state
        event["state"] = "CANCELLED"
        # 8. Return the prepared result
        return {"ok": True, "uid": envelope.uid, "state": "CANCELLED"}

    @staticmethod
    # 17. Define a supporting implementation
    def _next_event_sequence(
        event: Dict[str, Any], sequence: int
    ) -> Optional[Dict[str, Any]]:
        """Determine the next valid sequence number for an event."""
        # 0. Update or initialize state
        current = event["sequence"]
        # 1. Apply conditional handling
        if sequence <= current:
            return {"code": 409, "reason": "stale_sequence"}
        # 2. Apply conditional handling
        if sequence != current + 1:
            return {"code": 409, "reason": "sequence_gap"}
        # 3. Return the prepared result
        return None

    # 18. Define a supporting implementation
    def _busy_update(self, envelope: Envelope) -> Dict[str, Any]:
        """Apply a participant busy-window update to the calendar state."""
        # 0. Update or initialize state
        pub_seq = envelope.payload.get("pub_seq")
        # 1. Apply conditional handling
        if not isinstance(pub_seq, int) or isinstance(pub_seq, bool) or pub_seq < 1:
            return {"code": 422, "reason": "invalid_pub_seq"}
        # 2. Update or initialize state
        windows = envelope.payload.get("windows", [])
        # 3. Apply conditional handling
        if not isinstance(windows, list):
            return {"code": 422, "reason": "invalid_windows"}
        # 4. Iterate through the items
        for window in windows:
            if (
                not isinstance(window, dict)
                or set(window) - {"start", "end", "availability"}
                or not isinstance(window.get("start"), str)
                or not isinstance(window.get("end"), str)
                or window.get("availability") not in ("available", "busy")
                or not self._valid_window(window["start"], window["end"])
            ):
                return {"code": 422, "reason": "invalid_window"}
        # 5. Update or initialize state
        key = envelope.sender_id
        # 6. Update or initialize state
        previous = self.busy.get(key)
        # 7. Apply conditional handling
        if previous is not None and pub_seq <= previous["pub_seq"]:
            return {"ok": True, "stale": True}
        # 8. Update or initialize state
        self.busy[key] = {"pub_seq": pub_seq, "windows": copy.deepcopy(windows)}
        # 9. Return the prepared result
        return {"ok": True, "pub_seq": pub_seq}

    # 19. Define a supporting implementation
    def _share_calendar(self, envelope: Envelope) -> Dict[str, Any]:
        """Create or update calendar sharing invitations and permissions."""
        # 0. Update or initialize state
        calendar = envelope.payload.get("calendar")
        # 1. Update or initialize state
        users = envelope.payload.get("users")
        # 2. Update or initialize state
        permission = envelope.payload.get("permission")
        # 3. Update or initialize state
        permissions = envelope.payload.get("permissions")
        # 4. Apply conditional handling
        if not isinstance(calendar, str) or not calendar.strip():
            return {"code": 422, "reason": "invalid_calendar"}
        # 5. Apply conditional handling
        if not isinstance(users, list) or any(
            not isinstance(user, str) or not user.strip() for user in users
        ):
            return {"code": 422, "reason": "invalid_share_users"}
        # 6. Update or initialize state
        recipients = list(dict.fromkeys(users))
        # 7. Apply conditional handling
        if permissions is not None:
            if not isinstance(permissions, dict):
                return {"code": 422, "reason": "invalid_share_permissions"}
            if set(permissions) != set(recipients):
                return {"code": 422, "reason": "invalid_share_permissions"}
            if any(
                value not in ("freebusy", "free_busy", "details", "view_details", "edit")
                for value in permissions.values()
            ):
                return {"code": 422, "reason": "invalid_share_permissions"}
            permissions = {
                user: (
                    "freebusy" if value in ("freebusy", "free_busy")
                    else "details" if value in ("details", "view_details")
                    else "edit"
                )
                for user, value in permissions.items()
            }
        elif permission not in ("freebusy", "free_busy", "details", "view_details", "edit"):
            return {"code": 422, "reason": "invalid_share_permission"}
        # 8. Apply conditional handling
        if envelope.sender_id in recipients:
            return {"code": 422, "reason": "cannot_share_with_self"}
        # 9. Apply conditional handling
        if permission in ("free_busy",):
            permission = "freebusy"
        elif permission in ("view_details",):
            permission = "details"
        # 10. Update or initialize state
        owner_shares = self.calendar_shares.setdefault(envelope.sender_id, {})
        # 11. Apply conditional handling
        if not recipients:
            owner_shares.pop(calendar, None)
            if not owner_shares:
                self.calendar_shares.pop(envelope.sender_id, None)
        else:
            existing = owner_shares.get(calendar, {})
            accepted = [
                user for user in existing.get("users", [])
                if user in recipients
            ]
            pending = [
                user for user in recipients
                if user not in accepted
            ]
            owner_shares[calendar] = {
                "users": accepted,
                "pending_users": pending,
                "permission": permission if permission in ("freebusy", "details", "edit") else "details",
                "permissions": copy.deepcopy(permissions) if permissions is not None else {
                    user: permission for user in recipients
                },
            }
        # 12. Return the prepared result
        return {
            "ok": True,
            "owner": envelope.sender_id,
            "calendar": calendar,
            "users": owner_shares.get(calendar, {}).get("users", []),
            "pending_users": owner_shares.get(calendar, {}).get("pending_users", []),
            "permission": permission,
        }

    # 20. Define a supporting implementation
    def _respond_calendar_share(self, envelope: Envelope) -> Dict[str, Any]:
        """Describe what _respond_calendar_share function does.
        """
        # 0. Update or initialize state
        owner = envelope.payload.get("owner")
        # 1. Update or initialize state
        calendar = envelope.payload.get("calendar")
        # 2. Update or initialize state
        response = envelope.payload.get("response")
        # 3. Apply conditional handling
        if not isinstance(owner, str) or not owner.strip():
            return {"code": 422, "reason": "invalid_share_owner"}
        # 4. Apply conditional handling
        if not isinstance(calendar, str) or not calendar.strip():
            return {"code": 422, "reason": "invalid_calendar"}
        # 5. Apply conditional handling
        if response not in ("ACCEPTED", "DECLINED"):
            return {"code": 422, "reason": "invalid_share_response"}
        # 6. Update or initialize state
        share = self.calendar_shares.get(owner, {}).get(calendar)
        # 7. Apply conditional handling
        if not share or envelope.sender_id not in share.get("pending_users", []):
            return {"code": 409, "reason": "share_invitation_not_pending"}
        # 8. Execute the operation
        share["pending_users"].remove(envelope.sender_id)
        # 9. Apply conditional handling
        if response == "ACCEPTED":
            share.setdefault("users", []).append(envelope.sender_id)
        else:
            share.get("permissions", {}).pop(envelope.sender_id, None)
        # 10. Apply conditional handling
        if not share.get("users") and not share.get("pending_users"):
            owner_shares = self.calendar_shares.get(owner, {})
            owner_shares.pop(calendar, None)
            if not owner_shares:
                self.calendar_shares.pop(owner, None)
        # 11. Return the prepared result
        return {"ok": True, "owner": owner, "calendar": calendar, "response": response}

    # 21. Define a supporting implementation
    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        # 0. Apply conditional handling
        if (start is None) != (end is None):
            raise ValueError("availability_requires_start_and_end")
        # 1. Apply conditional handling
        if start is not None and end is not None and not self._valid_window(start, end):
            raise ValueError("invalid_window")
        # 2. Apply conditional handling
        if exclude_uid is not None:
            excluded_event = self.events.get(exclude_uid)
            if excluded_event is None or (
                viewer is not None and not self._can_edit_event(excluded_event, viewer)
            ):
                raise ValueError("invalid_excluded_event")
        # 3. Update or initialize state
        selected = users if users else sorted(
            set(self.busy)
            | {
                user
                for event in self.events.values()
                for user in [event["organizer"], *event["participants"]]
            }
        )
        # 4. Apply conditional handling
        if viewer is not None:
            # Free/busy is only exposed to the user itself and to users the
            # owner shared a calendar with. Without this check any authenticated
            # user could poll anyone's availability and the ``freebusy``
            # permission would have no effect.
            selected = [user for user in selected if self._can_view_freebusy(user, viewer)]
        # 5. Update or initialize typed state
        result: Dict[str, str] = {}
        # 6. Iterate through the items
        for user in selected:
            result[user] = (
                "busy"
                if self._is_busy(user, start, end, viewer, exclude_uid)
                else "available"
            )
        # 7. Return the prepared result
        return {"users": result, "as_of": self.applied_index}

    # 22. Define a supporting implementation
    def conflicts(
        self, user: str, start: str, end: str, exclude_uid: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return events that overlap the requested time range."""
        # 0. Apply conditional handling
        if not self._valid_window(start, end):
            raise ValueError("invalid_window")
        # 1. Update or initialize state
        matches = []
        # 2. Iterate through the items
        for uid, event in self.events.items():
            if (
                uid == exclude_uid
                or not self._event_involves(event, user)
                or not self._event_is_busy_for(event, user)
            ):
                continue
            payload = event["payload"]
            if self._overlaps(start, end, payload.get("start"), payload.get("end")):
                matches.append(
                    {
                        "uid": uid,
                        "state": event["state"],
                        "availability": "busy",
                    }
                )
        # 3. Iterate through the items
        for window in self.busy.get(user, {}).get("windows", []):
            if (
                window.get("availability") == "busy"
                and self._overlaps(start, end, window.get("start"), window.get("end"))
            ):
                matches.append(
                    {
                        "start": window["start"],
                        "end": window["end"],
                        "availability": "busy",
                    }
                )
        # 4. Return the prepared result
        return {"user": user, "conflicts": matches, "as_of": self.applied_index}

    # 23. Define a supporting implementation
    def sync(self, since: int = 0, limit: int = 100) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        # 0. Apply conditional handling
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        # 1. Apply conditional handling
        if (
            not isinstance(since, int)
            or isinstance(since, bool)
            or since < 0
        ):
            raise ValueError("invalid_sync_cursor")
        # 2. Update or initialize state
        scanned = [item for item in self.log if item["index"] > since][:limit]
        # 3. Update or initialize state
        entries = [
            item
            for item in scanned
            if item["command"].get("type") != "BUSY_UPDATE"
        ]
        # 4. Update or initialize state
        next_cursor = scanned[-1]["index"] if scanned else since
        # 5. Return the prepared result
        return {"entries": copy.deepcopy(entries), "next": next_cursor, "as_of": self.applied_index}

    # 24. Define a supporting implementation
    def sync_for(
        self,
        user_id: str,
        since: int = 0,
        limit: int = 100,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Synchronize for."""
        # 0. Update or initialize state
        page = self.sync(since, limit)
        # The cursor must be inside the retained history. A trimmed window and a
        # snapshot restore (which leaves the log empty) both break incremental
        # sync: the client would advance its cursor without ever seeing the
        # missing state, so force the snapshot instead.
        # 1. Update or initialize state
        window_start = self.log[0]["index"] if self.log else self.applied_index + 1
        # 2. Apply conditional handling
        if since < window_start - 1:
            include_snapshot = True
        # 3. Apply conditional handling
        if not include_snapshot and any(
            item["command"].get("type") == "EVALUATE"
            and any(
                uid in self.events
                and self._can_view_event(self.events[uid], user_id)
                for uid in item["result"].get("expired", [])
            )
            for item in page["entries"]
        ):
            # An EVALUATE has no event of its own, so it is dropped from the
            # incremental page. The snapshot is what tells the client which
            # visible events moved to EXPIRED.
            include_snapshot = True
        # 4. Update or initialize state
        visible_entries = []
        # 5. Iterate through the items
        for item in page["entries"]:
            if not self._can_view_command(item["command"], user_id):
                continue
            uid = item["command"]["uid"]
            event = self.events[uid]
            entry = copy.deepcopy(item)
            entry["command"] = command_view_for_user(item["command"], event, user_id)
            payload = event.get("payload")
            visibility = event.get(
                "visibility",
                payload.get("visibility", "public") if isinstance(payload, dict) else "public",
            )
            visible_event = event_view_for_user(event, user_id, self.calendar_shares)
            if event["organizer"] != user_id and visibility == "private":
                masked = masked_event_view_for_user(event, user_id, self.calendar_shares)
                if masked is not None:
                    visible_event = masked
                    command_payload = entry["command"].get("payload")
                    if isinstance(command_payload, dict):
                        entry["command"]["payload"] = {
                            "start": command_payload.get("start"),
                            "end": command_payload.get("end"),
                        }
            visible_entries.append({
                **entry,
                "event": visible_event,
                "attendance": copy.deepcopy(self.attendance.get(uid, {})),
                "counters": copy.deepcopy(self.counters.get(uid, {})),
            })
        # 6. Update or initialize state
        page["entries"] = visible_entries
        # 7. Apply conditional handling
        if not include_snapshot:
            return page
        # 8. Update or initialize state
        visible_uids = [
            uid
            for uid, event in self.events.items()
            if self._can_view_event(event, user_id)
        ]
        # 9. Update or initialize state
        visible_events = {
            uid: event_view_for_user(self.events[uid], user_id, self.calendar_shares)
            for uid in visible_uids
        }
        # 10. Iterate through the items
        for uid, event in self.events.items():
            if uid in visible_events:
                continue
            masked = masked_event_view_for_user(
                event, user_id, self.calendar_shares
            )
            if masked is not None:
                visible_events[uid] = masked
                continue
            masked = freebusy_event_view_for_user(
                event, user_id, self.calendar_shares
            )
            if masked is not None:
                visible_events[uid] = masked
        # 11. Update or initialize state
        page["snapshot"] = {
            "events": visible_events,
            "attendance": {
                uid: copy.deepcopy(self.attendance.get(uid, {}))
                for uid in visible_uids
            },
            "calendar_shares": self._shares_for(user_id),
            "calendar_invitations": self._calendar_invitations_for(user_id),
            "counters": {
                uid: copy.deepcopy(self.counters.get(uid, {}))
                for uid in visible_uids
            },
            "applied_index": self.applied_index,
        }
        # 12. Return the prepared result
        return page

    @staticmethod
    # 25. Define a supporting implementation
    def _participants(value: Any) -> List[str]:
        """Return the normalized participant IDs for an event."""
        # 0. Apply conditional handling
        if not isinstance(value, list):
            raise ValueError("participants_must_be_a_list")
        # 1. Update or initialize state
        participants = []
        # 2. Iterate through the items
        for item in value:
            user = item if isinstance(item, str) else item.get("user_id") if isinstance(item, dict) else None
            if not isinstance(user, str) or not user.strip():
                raise ValueError("invalid_participant")
            if user not in participants:
                participants.append(user)
        # 3. Return the prepared result
        return participants

    # 26. Define a supporting implementation
    def _has_conflict(
        self, user: str, payload: Dict[str, Any], exclude_uid: Optional[str] = None
    ) -> bool:
        """Check whether the user has a conflicting event in the requested time range."""
        # 0. Update or initialize state
        start, end = payload.get("start"), payload.get("end")
        # 1. Apply conditional handling
        if not isinstance(start, str) or not isinstance(end, str):
            return False
        # 2. Return the prepared result
        return bool(self.conflicts(user, start, end, exclude_uid)["conflicts"])

    # 27. Define a supporting implementation
    def _is_busy(
        self,
        user: str,
        start: Optional[str],
        end: Optional[str],
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> bool:
        """Determine whether the event blocks the user's availability."""
        # 0. Update or initialize state
        can_view_busy_windows = (
            viewer is None or self._can_view_freebusy(user, viewer)
        )
        # 1. Apply conditional handling
        if not can_view_busy_windows:
            return False
        # 2. Apply conditional handling
        if start is None and end is None:
            return any(
                window.get("availability") == "busy"
                for window in self.busy.get(user, {}).get("windows", [])
            ) or any(
                event["uid"] != exclude_uid
                and self._event_is_busy_for(event, user, viewer)
                and self._valid_window(
                    event["payload"].get("start"), event["payload"].get("end")
                )
                for event in self.events.values()
            )
        # 3. Iterate through the items
        for event in self.events.values():
            if (
                event["uid"] == exclude_uid
                or not self._event_is_busy_for(event, user, viewer)
            ):
                continue
            payload = event["payload"]
            if self._overlaps(start, end, payload.get("start"), payload.get("end")):
                return True
        # 4. Return the prepared result
        return any(
            window.get("availability") == "busy"
            and self._overlaps(start, end, window.get("start"), window.get("end"))
            for window in self.busy.get(user, {}).get("windows", [])
        )

    @classmethod
    # 28. Define a supporting implementation
    def _event_payload(
        cls,
        value: Dict[str, Any],
        default_kind: Optional[str] = None,
        default_visibility: str = "public",
        default_participants: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Build the event data stored by the state machine."""
        # 0. Apply conditional handling
        if not isinstance(value, dict):
            raise ValueError("event_payload_must_be_an_object")
        # 1. Update or initialize state
        payload = copy.deepcopy(value)
        # 2. Update or initialize state
        description = payload.get("description", "")
        # 3. Apply conditional handling
        if not isinstance(description, str):
            raise ValueError("invalid_event_description")
        # 4. Update or initialize state
        payload["description"] = description
        # 5. Update or initialize state
        kind = str(
            payload.get(
                "kind",
                default_kind
                or ("group" if payload.get("participants") else "personal"),
            )
        ).lower()
        # 6. Apply conditional handling
        if kind not in ("personal", "group"):
            raise ValueError("invalid_event_kind")
        # 7. Update or initialize state
        visibility = payload.get("visibility", default_visibility)
        # 8. Apply conditional handling
        if visibility not in ("private", "public"):
            raise ValueError("invalid_event_visibility")
        # 9. Update or initialize state
        participants = cls._participants(
            payload.get("participants", default_participants or [])
        )
        # 10. Apply conditional handling
        if "start" in payload or "end" in payload:
            if not isinstance(payload.get("start"), str) or not isinstance(
                payload.get("end"), str
            ):
                raise ValueError("event_requires_start_and_end")
            if not cls._valid_window(payload["start"], payload["end"]):
                raise ValueError("invalid_window")
        # 11. Apply conditional handling
        if kind == "group" and "start" in payload:
            payload.setdefault("deadline_utc", payload["start"])
        # 12. Apply conditional handling
        if "deadline_utc" in payload and cls._parse_datetime(
            payload["deadline_utc"]
        ) is None:
            raise ValueError("invalid_deadline")
        # 13. Update or initialize state
        payload["kind"] = kind
        # 14. Update or initialize state
        payload["participants"] = participants
        # 15. Update or initialize state
        payload["visibility"] = visibility
        # 16. Update or initialize state
        confirmation_rule = str(payload.get("confirmation_rule", "ALL")).upper()
        # 17. Apply conditional handling
        if confirmation_rule not in ("ALL", "MAJORITY", "QUORUM", "ORGANIZER"):
            raise ValueError("invalid_confirmation_rule")
        # 18. Update or initialize state
        payload["confirmation_rule"] = confirmation_rule
        # 19. Apply conditional handling
        if confirmation_rule == "QUORUM":
            quorum = payload.get("quorum")
            if (
                not isinstance(quorum, int)
                or isinstance(quorum, bool)
                or quorum < 1
                or quorum > len(participants)
            ):
                raise ValueError("invalid_quorum")
        # 20. Return the prepared result
        return payload

    @staticmethod
    # 29. Define a supporting implementation
    def _parse_datetime(value: Any) -> Optional[datetime]:
        """Parse datetime."""
        # 0. Apply conditional handling
        if not isinstance(value, str):
            return None
        # 1. Update or initialize state
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        # 2. Handle guarded operations and failures
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        # 3. Apply conditional handling
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        # 4. Return the prepared result
        return parsed.astimezone(timezone.utc)

    @classmethod
    # 30. Define a supporting implementation
    def _valid_window(cls, start: Any, end: Any) -> bool:
        """Check that a time range has valid, ordered endpoints."""
        # 0. Update or initialize state
        parsed_start = cls._parse_datetime(start)
        # 1. Update or initialize state
        parsed_end = cls._parse_datetime(end)
        # 2. Return the prepared result
        return (
            parsed_start is not None
            and parsed_end is not None
            and parsed_start < parsed_end
        )

    @staticmethod
    # 31. Define a supporting implementation
    def _overlaps(start: Any, end: Any, other_start: Any, other_end: Any) -> bool:
        """Check whether two time ranges overlap."""
        # 0. Update or initialize state
        parsed = [
            CalendarFSM._parse_datetime(value)
            for value in (start, end, other_start, other_end)
        ]
        # 1. Apply conditional handling
        if any(value is None for value in parsed):
            return False
        # 2. Update or initialize state
        start_time, end_time, other_start_time, other_end_time = parsed
        # 3. Return the prepared result
        return start_time < other_end_time and other_start_time < end_time

    @staticmethod
    # 32. Define a supporting implementation
    def _event_involves(event: Dict[str, Any], user: str) -> bool:
        """Check whether the user organizes or participates in the event."""
        # 0. Return the prepared result
        return event["organizer"] == user or user in event.get("participants", [])

    # 33. Define a supporting implementation
    def _event_is_busy_for(
        self, event: Dict[str, Any], user: str, viewer: Optional[str] = None
    ) -> bool:
        """Check whether the event blocks availability for the specified user."""
        # 0. Apply conditional handling
        if event["state"] in ("CANCELLED", "EXPIRED", "NOT_CONFIRMED"):
            return False
        # 1. Apply conditional handling
        if (
            viewer is not None
            and viewer != user
            and event["organizer"] == user
            and not any(
                share_permission_for_user(share, viewer) in ("freebusy", "details", "edit")
                for share in event_calendar_shares(event, self.calendar_shares)
            )
        ):
            return False
        # 2. Apply conditional handling
        if event["kind"] == "personal":
            if event["payload"].get("availability", "busy") != "busy":
                return False
            if user != event["organizer"]:
                # A personal event only occupies its organizer calendar; it
                # never makes another user busy.
                return False
            if (
                event["payload"].get("hide_from_freebusy", False)
                and viewer is not None
                and viewer != event["organizer"]
            ):
                return False
            return True
        # 3. Apply conditional handling
        if user == event["organizer"]:
            return True
        # 4. Apply conditional handling
        if user not in event.get("participants", []):
            return False
        # 5. Apply conditional handling
        if event["state"] == "CONFIRMED":
            return True
        # 6. Return the prepared result
        return self.attendance.get(event["uid"], {}).get(user) in (
            "ACCEPTED",
            "TENTATIVE",
        )

    # 34. Define a supporting implementation
    def _can_view_freebusy(self, owner: str, viewer: str) -> bool:
        """Check whether the user may view another calendar's free-busy data."""
        # 0. Apply conditional handling
        if owner == viewer:
            return True
        # 1. Return the prepared result
        return any(
                share_permission_for_user(share, viewer) in ("freebusy", "details", "edit")
            for share in self.calendar_shares.get(owner, {}).values()
        )

    # 35. Define a supporting implementation
    def _can_view_command(self, command: Dict[str, Any], user_id: str) -> bool:
        """Check whether the user may see the command and its details."""
        # 0. Update or initialize state
        event = self.events.get(command.get("uid"))
        # 1. Apply conditional handling
        if event is None:
            return False
        # 2. Apply conditional handling
        if event["organizer"] == user_id:
            return True
        # 3. Update or initialize state
        payload = event.get("payload")
        # 4. Update or initialize state
        visibility = event.get(
            "visibility",
            payload.get("visibility", "public") if isinstance(payload, dict) else "public",
        )
        # 5. Update or initialize state
        permission = effective_event_share_permission(
            event,
            user_id,
            self.calendar_shares,
        )
        # 7. Apply conditional handling
        if self._event_involves(event, user_id):
            return True
        # 8. Apply conditional handling
        if permission == "freebusy":
            return False
        # 9. Apply conditional handling
        if visibility == "private":
            return permission in ("details", "edit")
        # 10. Return the prepared result
        return self._can_view_event(event, user_id)

    # 36. Define a supporting implementation
    def _can_view_event(self, event: Dict[str, Any], user_id: str) -> bool:
        """Check whether the user may view the event."""
        # 0. Apply conditional handling
        if event["organizer"] == user_id:
            return True
        # 1. Update or initialize state
        payload = event.get("payload")
        # 2. Update or initialize state
        visibility = event.get(
            "visibility",
            payload.get("visibility", "public") if isinstance(payload, dict) else "public",
        )
        # 3. Update or initialize state
        permission = effective_event_share_permission(
            event,
            user_id,
            self.calendar_shares,
        )
        # 5. Apply conditional handling
        if self._event_involves(event, user_id):
            return True
        # 6. Apply conditional handling
        if permission == "freebusy":
            return False
        # 7. Return the prepared result
        return permission in ("details", "edit")

    # 37. Define a supporting implementation
    def _can_edit_event(self, event: Dict[str, Any], user_id: str) -> bool:
        """Check whether the user may edit the event."""
        # 0. Apply conditional handling
        if event["organizer"] == user_id:
            return True
        # 1. Update or initialize state
        payload = event.get("payload")
        # 2. Update or initialize state
        visibility = event.get(
            "visibility",
            payload.get("visibility", "public") if isinstance(payload, dict) else "public",
        )
        # 3. Apply conditional handling
        if (
            visibility == "private"
            and isinstance(payload, dict)
            and payload.get("hide_from_freebusy") is True
        ):
            return False
        # 4. Return the prepared result
        return effective_event_share_permission(
            event,
            user_id,
            self.calendar_shares,
        ) == "edit"

    # 38. Define a supporting implementation
    def _shares_for(self, user_id: str) -> List[Dict[str, Any]]:
        """Return the calendar shares applicable to the event."""
        # 0. Return the prepared result
        return [
            {
                "owner": owner,
                "calendar": calendar,
                "users": copy.deepcopy(
                    share["users"] if owner == user_id else [user_id]
                ),
                "permission": share["permission"],
                **(
                    {"pending_users": copy.deepcopy(share.get("pending_users", []))}
                    if owner == user_id and share.get("pending_users")
                    else {}
                ),
                **(
                    {"permissions": copy.deepcopy(share["permissions"])}
                    if isinstance(share.get("permissions"), dict)
                    else {}
                ),
            }
            for owner, calendars in self.calendar_shares.items()
            for calendar, share in calendars.items()
            if owner == user_id or user_id in share["users"]
        ]

    # 39. Define a supporting implementation
    def _calendar_invitations_for(self, user_id: str) -> List[Dict[str, Any]]:
        """Describe what _calendar_invitations_for function does.
        """
        # 0. Return the prepared result
        return [
            {
                "owner": owner,
                "calendar": calendar,
                "permission": share.get("permissions", {}).get(
                    user_id, share.get("permission", "details")
                ),
            }
            for owner, calendars in self.calendar_shares.items()
            for calendar, share in calendars.items()
            if user_id in share.get("pending_users", [])
        ]

    # 40. Define a supporting implementation
    def snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Serialize the state machine for replication."""
        # 0. Update or initialize state
        snapshot = {
            "accounts": copy.deepcopy(self.accounts),
            "device_keys": copy.deepcopy(self.device_keys),
            "events": copy.deepcopy(self.events),
            "attendance": copy.deepcopy(self.attendance),
            "counters": copy.deepcopy(self.counters),
            "calendar_shares": copy.deepcopy(self.calendar_shares),
            "busy": copy.deepcopy(self.busy),
            "seen": copy.deepcopy(self.seen),
            "applied_index": self.applied_index,
        }
        # 1. Apply conditional handling
        if include_log:
            snapshot["log"] = copy.deepcopy(self.log)
        # 2. Return the prepared result
        return snapshot

    # 41. Define a supporting implementation
    def read_snapshot(self) -> Dict[str, Any]:
        """Return only the domain projection needed by calendar reads."""
        # 0. Return the prepared result
        return {
            "events": copy.deepcopy(self.events),
            "attendance": copy.deepcopy(self.attendance),
            "counters": copy.deepcopy(self.counters),
            "calendar_shares": copy.deepcopy(self.calendar_shares),
            "busy": copy.deepcopy(self.busy),
            "applied_index": self.applied_index,
        }

    # 42. Define a supporting implementation
    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        # 0. Return the prepared result
        return copy.deepcopy(self.accounts)

    # 43. Define a supporting implementation
    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered device public keys, optionally for one user."""
        # 0. Apply conditional handling
        if user_id is not None:
            return copy.deepcopy(self.device_keys.get(user_id, {}))
        # 1. Return the prepared result
        return copy.deepcopy(self.device_keys)

    @classmethod
    # 44. Define a supporting implementation
    def from_snapshot(cls, snapshot: Dict[str, Any]) -> "CalendarFSM":
        """Restore a calendar state machine from its serialized snapshot."""
        # 0. Update or initialize state
        fsm = cls()
        # 1. Update or initialize state
        fsm.accounts = copy.deepcopy(snapshot.get("accounts", {}))
        # 2. Update or initialize state
        stored_keys = snapshot.get("device_keys", {})
        # 3. Update or initialize state
        fsm.device_keys = (
            copy.deepcopy(stored_keys) if isinstance(stored_keys, dict) else {}
        )
        # 4. Update or initialize state
        fsm.events = copy.deepcopy(snapshot.get("events", {}))
        # 5. Update or initialize state
        fsm.attendance = copy.deepcopy(snapshot.get("attendance", {}))
        # 6. Update or initialize state
        fsm.counters = copy.deepcopy(snapshot.get("counters", {}))
        # 7. Update or initialize state
        fsm.calendar_shares = copy.deepcopy(snapshot.get("calendar_shares", {}))
        # 8. Update or initialize state
        fsm.busy = copy.deepcopy(snapshot.get("busy", {}))
        # 9. Update or initialize state
        stored_seen = copy.deepcopy(snapshot.get("seen", {}))
        # 10. Apply conditional handling
        if stored_seen and all(
            isinstance(value, dict)
            and isinstance(value.get("applied_index"), int)
            and not isinstance(value.get("applied_index"), bool)
            and "result" in value
            for value in stored_seen.values()
        ):
            fsm.seen = {"*": stored_seen}
        else:
            fsm.seen = stored_seen
        # 11. Update or initialize state
        fsm.log = copy.deepcopy(snapshot.get("log", []))
        # 12. Update or initialize state
        fsm.applied_index = int(snapshot.get("applied_index", 0))
        # 13. Return the prepared result
        return fsm
