"""Implements deterministic calendar commands, visibility, synchronization, and queries."""
import copy
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from pkg.protocol.envelope import RESERVED_USER_IDS, SYSTEM_USER_ID, Envelope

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
    for field in _OWNER_ONLY_EVENT_FIELDS:
        value.pop(field, None)
    payload = value.get("payload")
    if isinstance(payload, dict):
        for field in _OWNER_ONLY_EVENT_FIELDS:
            payload.pop(field, None)
    return value


def masked_event_view_for_user(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    """Build the minimal representation for a private or free-busy event."""
    if (
        event.get("organizer") == user_id
        or user_id in event.get("participants", [])
    ):
        return None
    payload = event.get("payload")
    if not isinstance(payload, dict):
        return None
    start = payload.get("start")
    end = payload.get("end")
    if not isinstance(start, str) or not isinstance(end, str):
        return None

    shares = event_calendar_shares(event, calendar_shares)
    permissions = [
        share_permission_for_user(share, user_id)
        for share in shares
    ]
    if not permissions:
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

    if "freebusy" in permissions:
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
    if event.get("visibility", payload.get("visibility", "public")) == "private":
        if any(permission in ("details", "edit") for permission in permissions):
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
                "permission": "details" if "details" in permissions else "edit",
            }
    return None


def event_view_for_user(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Optional[Dict[str, Dict[str, Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """Build the event representation visible to the specified user."""
    view = copy.deepcopy(event)
    if event.get("organizer") == user_id:
        return view

    payload = event.get("payload")
    visibility = event.get(
        "visibility",
        payload.get("visibility", "public") if isinstance(payload, dict) else "public",
    )
    shares = event_calendar_shares(event, calendar_shares or {})
    permissions = [
        share_permission_for_user(share, user_id)
        for share in shares
    ]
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
        elif isinstance(payload, dict) and any(
            permission in ("details", "edit") for permission in permissions
        ):
            view["availability"] = (
                "available" if payload.get("availability") == "free" else "busy"
            )
    return view


def event_calendar_shares(
    event: Dict[str, Any],
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> List[Dict[str, Any]]:
    """Find shares for the assigned calendar from its organizer or participants."""
    payload = event.get("payload")
    calendar_id = payload.get("calendar_id") if isinstance(payload, dict) else None
    if not isinstance(calendar_id, str):
        calendar_id = (
            event.get("kind")
            if event.get("kind") in ("personal", "group")
            else None
        )
    if calendar_id is None:
        return []
    owners = [event.get("organizer")]
    if event.get("kind") == "group" and calendar_id == "group":
        participants = event.get("participants", [])
        if isinstance(participants, list):
            owners.extend(participants)
    shares = []
    for owner in dict.fromkeys(owners):
        owner_shares = calendar_shares.get(owner)
        if not isinstance(owner_shares, dict):
            continue
        share = owner_shares.get(calendar_id)
        if isinstance(share, dict):
            shares.append(share)
    return shares


def share_permission_for_user(
    share: Dict[str, Any],
    user_id: str,
) -> Optional[str]:
    """Get the permission assigned to one recipient in a calendar share."""
    if user_id not in share.get("users", []):
        return None
    permissions = share.get("permissions")
    if isinstance(permissions, dict):
        permission = permissions.get(user_id)
        if permission in ("freebusy", "free_busy"):
            return "freebusy"
        if permission in ("details", "view_details"):
            return "details"
        if permission == "edit":
            return "edit"
    permission = share.get("permission")
    if permission in ("freebusy", "free_busy"):
        return "freebusy"
    if permission in ("details", "view_details"):
        return "details"
    return "edit" if permission == "edit" else None


def freebusy_event_view_for_user(
    event: Dict[str, Any],
    user_id: str,
    calendar_shares: Dict[str, Dict[str, Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    """Build the minimal event view granted by a free-busy calendar share."""
    if (
        event.get("organizer") == user_id
        or user_id in event.get("participants", [])
    ):
        return None
    if event.get("state") in ("CANCELLED", "EXPIRED", "NOT_CONFIRMED"):
        return None
    payload = event.get("payload")
    if not isinstance(payload, dict):
        return None
    start = payload.get("start")
    end = payload.get("end")
    if not isinstance(start, str) or not isinstance(end, str):
        return None
    if not any(
        share_permission_for_user(share, user_id) == "freebusy"
        for share in event_calendar_shares(event, calendar_shares)
    ):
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


def command_view_for_user(
    command: Dict[str, Any], event: Dict[str, Any], user_id: str
) -> Dict[str, Any]:
    """Build a user-specific command view with private fields redacted."""
    view = copy.deepcopy(command)
    if event.get("organizer") != user_id:
        _without_owner_only_event_fields(view)
    return view


class CalendarFSM:
    """Deterministic, in-memory state machine. No clocks or randomness."""

    def __init__(self) -> None:
        """Initialize the instance and its required state."""
        self.accounts: Dict[str, Dict[str, str]] = {}
        self.device_keys: Dict[str, Dict[str, str]] = {}
        self.events: Dict[str, Dict[str, Any]] = {}
        self.attendance: Dict[str, Dict[str, str]] = {}
        self.counters: Dict[str, Dict[str, Any]] = {}
        self.calendar_shares: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self.busy: Dict[str, Dict[str, Any]] = {}
        self.seen: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self.log: List[Dict[str, Any]] = []
        self.applied_index = 0

    def apply(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Apply a command and return its result."""
        if data.get("internal_type") == "REGISTER_ACCOUNT":
            return self._register_account(data)
        if data.get("internal_type") == "REGISTER_DEVICE_KEY":
            return self._register_device_key(data)

        envelope = Envelope.from_dict(data)
        envelope.validate()

        msg_id = envelope.msg_id
        sender_seen = self.seen.get(envelope.sender_id, {})
        previous = sender_seen.get(msg_id)
        if previous is None:
            previous = self.seen.get("*", {}).get(msg_id)
        if previous is not None:
            previous = copy.deepcopy(previous)
            return {
                "code": 200,
                "deduplicated": True,
                "applied_index": previous["applied_index"],
                "result": previous["result"],
            }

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

        code = int(result.pop("code", 200))
        if code != 200:
            return {
                "code": code,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": result,
            }

        self.applied_index += 1
        sender_seen = self.seen.setdefault(envelope.sender_id, {})
        sender_seen[msg_id] = {
            "applied_index": self.applied_index,
            "result": copy.deepcopy(result),
        }
        if len(sender_seen) > MAX_SEEN_PER_SENDER:
            for stale in list(sender_seen)[: len(sender_seen) - MAX_SEEN_PER_SENDER]:
                del sender_seen[stale]
        self._append_history(
            {
                "index": self.applied_index,
                "msg_id": msg_id,
                "command": copy.deepcopy(data),
                "result": copy.deepcopy(result),
            }
        )
        return {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": result,
        }

    def _append_history(self, entry: Dict[str, Any]) -> None:
        """Append history."""
        self.log.append(entry)
        overflow = len(self.log) - MAX_HISTORY_ENTRIES
        if overflow > 0:
            del self.log[:overflow]

    def _register_account(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Register account."""
        user_id = command.get("user_id")
        password_salt = command.get("password_salt")
        password_hash = command.get("password_hash")
        password_kdf = command.get("password_kdf", "pbkdf2-sha256")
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
        if user_id in self.accounts:
            return {
                "code": 409,
                "deduplicated": False,
                "applied_index": self.applied_index,
                "result": {"reason": "user_id_taken"},
            }

        account = {
            "password_salt": password_salt,
            "password_hash": password_hash,
        }
        if password_kdf != "pbkdf2-sha256":
            account["password_kdf"] = password_kdf
        self.accounts[user_id] = account
        self.applied_index += 1
        result = {"ok": True, "user_id": user_id}
        self._append_history(
            {
                "index": self.applied_index,
                "msg_id": f"register:{user_id}",
                "command": copy.deepcopy(command),
                "result": copy.deepcopy(result),
            }
        )
        return {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": result,
        }

    def _register_device_key(self, command: Dict[str, Any]) -> Dict[str, Any]:
        """Register one user's Ed25519 device public key deterministically."""
        user_id = command.get("user_id")
        key_id = command.get("key_id")
        public_key = command.get("public_key")
        binding = (
            re.fullmatch(r"did:([a-z0-9][a-z0-9_.-]{2,31}):([0-9a-f]{12})", key_id)
            if isinstance(key_id, str)
            else None
        )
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
        existing = self.device_keys.get(user_id, {}).get(key_id)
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

        self.device_keys.setdefault(user_id, {})[key_id] = public_key
        self.applied_index += 1
        result = {"ok": True, "user_id": user_id, "key_id": key_id}
        self._append_history(
            {
                "index": self.applied_index,
                "msg_id": f"device-key:{user_id}:{key_id}",
                "command": copy.deepcopy(command),
                "result": copy.deepcopy(result),
            }
        )
        return {
            "code": 200,
            "deduplicated": False,
            "applied_index": self.applied_index,
            "result": result,
        }

    def _request(self, envelope: Envelope) -> Dict[str, Any]:
        """Create a calendar request after validating participants and event details."""
        uid = envelope.uid
        existing = self.events.get(uid)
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

        kind = payload["kind"]
        participants = payload["participants"]
        if kind == "group" and not participants:
            return {"code": 422, "reason": "group_requires_participants"}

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

        if not self._can_edit_event(existing, envelope.sender_id):
            return {"code": 403, "reason": "organizer_only"}
        if envelope.sender_id != existing["organizer"]:
            for field in _OWNER_ONLY_EVENT_FIELDS:
                if field == "visibility":
                    payload[field] = existing.get(field, "public")
                elif field in existing["payload"]:
                    payload[field] = copy.deepcopy(existing["payload"][field])
                else:
                    payload.pop(field, None)
        if envelope.sequence <= existing["sequence"]:
            return {"code": 409, "reason": "stale_sequence"}
        if existing["state"] in ("EXPIRED", "CANCELLED"):
            code = 410 if existing["state"] == "CANCELLED" else 409
            return {"code": code, "reason": "terminal_event"}
        if envelope.sequence != existing["sequence"] + 1:
            return {"code": 409, "reason": "sequence_gap"}
        if kind != existing["kind"]:
            return {"code": 422, "reason": "event_kind_is_immutable"}
        if self._has_conflict(envelope.sender_id, payload, exclude_uid=uid):
            return {"code": 409, "reason": "organizer_schedule_conflict"}

        reopens_group = existing["kind"] == "group" and (
            self._parse_datetime(payload.get("start"))
            != self._parse_datetime(existing["payload"].get("start"))
            or self._parse_datetime(payload.get("end"))
            != self._parse_datetime(existing["payload"].get("end"))
            or any(user not in existing["participants"] for user in participants)
        )
        existing["sequence"] = envelope.sequence
        existing["payload"] = payload
        existing["visibility"] = payload["visibility"]
        existing["participants"] = participants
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
        return {"ok": True, "uid": uid, "state": existing["state"]}

    def _reply(self, envelope: Envelope) -> Dict[str, Any]:
        """Apply an attendee reply to a calendar request."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if event["state"] in ("EXPIRED", "CANCELLED"):
            return {"code": 410, "reason": "terminal_event"}
        if envelope.sender_id not in event["participants"]:
            return {"code": 403, "reason": "not_an_attendee"}

        response = str(envelope.payload.get("partstat", "")).upper()
        if response not in ("ACCEPTED", "DECLINED", "TENTATIVE"):
            return {"code": 422, "reason": "invalid_partstat"}
        if envelope.sequence != event["sequence"]:
            return {"code": 409, "reason": "stale_sequence"}
        if event["state"] != "PROPOSED":
            late = "LATE_" + response
            self.attendance.setdefault(envelope.uid, {})[envelope.sender_id] = late
            return {"ok": True, "uid": envelope.uid, "partstat": late}

        if response == "ACCEPTED" and self._has_conflict(
            envelope.sender_id, event["payload"], exclude_uid=envelope.uid
        ):
            return {"code": 409, "reason": "attendee_schedule_conflict"}

        self.attendance.setdefault(envelope.uid, {})[envelope.sender_id] = response
        if self._confirmation_reached(event):
            event["state"] = "CONFIRMED"
        elif not self._confirmation_is_possible(event):
            event["state"] = "NOT_CONFIRMED"
        return {"ok": True, "uid": envelope.uid, "partstat": response}

    def _counter(self, envelope: Envelope) -> Dict[str, Any]:
        """Record a proposed alternative time for a calendar event."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if envelope.sender_id not in event["participants"]:
            return {"code": 403, "reason": "not_an_attendee"}
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        if sequence_error:
            return sequence_error
        if event["state"] in ("EXPIRED", "CANCELLED"):
            return {"code": 410, "reason": "terminal_event"}
        if event["state"] != "PROPOSED":
            return {"code": 409, "reason": "poll_closed"}
        start = envelope.payload.get("proposed_start")
        end = envelope.payload.get("proposed_end")
        if not self._valid_window(start, end):
            return {"code": 422, "reason": "invalid_counter_window"}
        if self._has_conflict(envelope.sender_id, {"start": start, "end": end}, exclude_uid=envelope.uid):
            return {"code": 409, "reason": "attendee_schedule_conflict"}
        self.counters.setdefault(envelope.uid, {})[envelope.sender_id] = copy.deepcopy(
            envelope.payload
        )
        event["sequence"] = envelope.sequence
        # The proposed time changed: replies to the previous time no longer
        # count towards confirmation and must be re-sent for the new one.
        self.attendance[envelope.uid] = {}
        return {"ok": True, "uid": envelope.uid, "counter": envelope.payload}

    def _decline_counter(self, envelope: Envelope) -> Dict[str, Any]:
        """Remove the selected alternative-time proposal from an event."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        if sequence_error:
            return sequence_error
        counter_user = envelope.payload.get("counter_user")
        counters = self.counters.get(envelope.uid, {})
        if not isinstance(counter_user, str) or counter_user not in counters:
            return {"code": 409, "reason": "unknown_counter"}
        del counters[counter_user]
        if not counters:
            self.counters.pop(envelope.uid, None)
        event["sequence"] = envelope.sequence
        return {
            "ok": True,
            "uid": envelope.uid,
            "counter_user": counter_user,
            "state": event["state"],
        }

    def _reanchor(self, envelope: Envelope) -> Dict[str, Any]:
        """Apply an accepted alternative time and update the event state."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        if sequence_error:
            return sequence_error
        if event["state"] in ("CANCELLED", "EXPIRED"):
            return {"code": 410, "reason": "terminal_event"}
        counter_user = envelope.payload.get("counter_user")
        if not isinstance(counter_user, str):
            return {"code": 409, "reason": "unknown_counter"}
        counter = self.counters.get(envelope.uid, {}).get(counter_user)
        if counter is None:
            return {"code": 409, "reason": "unknown_counter"}
        start = counter.get("proposed_start")
        end = counter.get("proposed_end")
        if not self._valid_window(start, end):
            return {"code": 422, "reason": "invalid_counter_window"}
        if self._has_conflict(
            envelope.sender_id,
            {"start": start, "end": end},
            exclude_uid=envelope.uid,
        ):
            return {"code": 409, "reason": "organizer_schedule_conflict"}
        event["payload"]["start"] = start
        event["payload"]["end"] = end
        event["payload"]["deadline_utc"] = start
        event["sequence"] = envelope.sequence
        event["state"] = "PROPOSED"
        self.attendance[envelope.uid] = {}
        self.counters.pop(envelope.uid, None)
        return {
            "ok": True,
            "uid": envelope.uid,
            "state": "PROPOSED",
            "start": start,
            "end": end,
        }

    def _evaluate(self, envelope: Envelope) -> Dict[str, Any]:
        """Expire outdated event proposals and update the calendar state."""
        if envelope.sender_id != SYSTEM_USER_ID:
            return {"code": 403, "reason": "system_command_only"}
        now = self._parse_datetime(envelope.payload.get("now"))
        if now is None:
            return {"code": 422, "reason": "invalid_evaluation_time"}
        expired = []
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
        return {"ok": True, "type": "EVALUATE", "expired": expired}

    def has_expired_events(self, now: str) -> bool:
        """Report whether any calendar events have expired."""
        evaluated_at = self._parse_datetime(now)
        if evaluated_at is None:
            return False
        return any(
            event["state"] == "PROPOSED"
            and (deadline := self._parse_datetime(event["payload"].get("deadline_utc")))
            is not None
            and deadline <= evaluated_at
            for event in self.events.values()
        )

    def _close_poll(self, envelope: Envelope) -> Dict[str, Any]:
        """Close poll."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        if sequence_error:
            return sequence_error
        if event["state"] != "PROPOSED":
            return {"code": 409, "reason": "poll_closed"}
        if (
            str(event["payload"].get("confirmation_rule", "ALL")).upper() == "ORGANIZER"
            or self._confirmation_reached(event)
        ):
            event["state"] = "CONFIRMED"
        else:
            event["state"] = "NOT_CONFIRMED"
        event["sequence"] = envelope.sequence
        return {"ok": True, "uid": envelope.uid, "state": event["state"]}

    def _reopen(self, envelope: Envelope) -> Dict[str, Any]:
        """Reopen an event poll and reset its confirmation state."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if event["organizer"] != envelope.sender_id:
            return {"code": 403, "reason": "organizer_only"}
        if event["kind"] != "group":
            return {"code": 409, "reason": "poll_not_supported_for_personal_event"}
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        if sequence_error:
            return sequence_error
        if event["state"] in ("CANCELLED", "EXPIRED"):
            return {"code": 410, "reason": "terminal_event"}
        if event["state"] == "PROPOSED":
            return {"code": 409, "reason": "poll_already_open"}
        event["state"] = "PROPOSED"
        event["sequence"] = envelope.sequence
        if envelope.payload.get("reask", True):
            self.attendance[envelope.uid] = {}
        return {"ok": True, "uid": envelope.uid, "state": "PROPOSED"}

    def _confirmation_reached(self, event: Dict[str, Any]) -> bool:
        """Check whether the event has reached its required confirmation threshold."""
        participants = event["participants"]
        rule = str(event["payload"].get("confirmation_rule", "ALL")).upper()
        if rule == "ORGANIZER":
            return False
        if rule == "MAJORITY":
            required = len(participants) // 2 + 1
        elif rule == "QUORUM":
            required = event["payload"].get("quorum", len(participants))
            if not isinstance(required, int) or isinstance(required, bool) or required < 1:
                required = len(participants)
        else:
            required = len(participants)
        accepted = sum(
            self.attendance.get(event["uid"], {}).get(user) == "ACCEPTED"
            for user in participants
        )
        return bool(participants) and accepted >= required

    def _confirmation_is_possible(self, event: Dict[str, Any]) -> bool:
        """Check whether the event can still reach its confirmation threshold."""
        participants = event["participants"]
        rule = str(event["payload"].get("confirmation_rule", "ALL")).upper()
        if rule == "ORGANIZER":
            return True
        if rule == "MAJORITY":
            required = len(participants) // 2 + 1
        elif rule == "QUORUM":
            required = event["payload"].get("quorum", len(participants))
            if not isinstance(required, int) or isinstance(required, bool) or required < 1:
                required = len(participants)
        else:
            required = len(participants)
        attendance = self.attendance.get(event["uid"], {})
        accepted = sum(attendance.get(user) == "ACCEPTED" for user in participants)
        unanswered = sum(user not in attendance for user in participants)
        return accepted + unanswered >= required

    def _cancel(self, envelope: Envelope) -> Dict[str, Any]:
        """Cancel an event and update its related calendar state."""
        event = self.events.get(envelope.uid)
        if event is None:
            return {"code": 409, "reason": "unknown_event"}
        if not self._can_edit_event(event, envelope.sender_id):
            return {"code": 403, "reason": "organizer_only"}
        sequence_error = self._next_event_sequence(event, envelope.sequence)
        if sequence_error:
            return sequence_error
        event["sequence"] = envelope.sequence
        if event["state"] == "CANCELLED":
            return {"ok": True, "uid": envelope.uid, "state": "CANCELLED", "idempotent": True}
        event["state"] = "CANCELLED"
        return {"ok": True, "uid": envelope.uid, "state": "CANCELLED"}

    @staticmethod
    def _next_event_sequence(
        event: Dict[str, Any], sequence: int
    ) -> Optional[Dict[str, Any]]:
        """Determine the next valid sequence number for an event."""
        current = event["sequence"]
        if sequence <= current:
            return {"code": 409, "reason": "stale_sequence"}
        if sequence != current + 1:
            return {"code": 409, "reason": "sequence_gap"}
        return None

    def _busy_update(self, envelope: Envelope) -> Dict[str, Any]:
        """Apply a participant busy-window update to the calendar state."""
        pub_seq = envelope.payload.get("pub_seq")
        if not isinstance(pub_seq, int) or isinstance(pub_seq, bool) or pub_seq < 1:
            return {"code": 422, "reason": "invalid_pub_seq"}
        windows = envelope.payload.get("windows", [])
        if not isinstance(windows, list):
            return {"code": 422, "reason": "invalid_windows"}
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
        key = envelope.sender_id
        previous = self.busy.get(key)
        if previous is not None and pub_seq <= previous["pub_seq"]:
            return {"ok": True, "stale": True}
        self.busy[key] = {"pub_seq": pub_seq, "windows": copy.deepcopy(windows)}
        return {"ok": True, "pub_seq": pub_seq}

    def _share_calendar(self, envelope: Envelope) -> Dict[str, Any]:
        """Create or update calendar sharing invitations and permissions."""
        calendar = envelope.payload.get("calendar")
        users = envelope.payload.get("users")
        permission = envelope.payload.get("permission")
        permissions = envelope.payload.get("permissions")
        if not isinstance(calendar, str) or not calendar.strip():
            return {"code": 422, "reason": "invalid_calendar"}
        if not isinstance(users, list) or any(
            not isinstance(user, str) or not user.strip() for user in users
        ):
            return {"code": 422, "reason": "invalid_share_users"}
        recipients = list(dict.fromkeys(users))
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
        if envelope.sender_id in recipients:
            return {"code": 422, "reason": "cannot_share_with_self"}
        if permission in ("free_busy",):
            permission = "freebusy"
        elif permission in ("view_details",):
            permission = "details"
        owner_shares = self.calendar_shares.setdefault(envelope.sender_id, {})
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
        return {
            "ok": True,
            "owner": envelope.sender_id,
            "calendar": calendar,
            "users": owner_shares.get(calendar, {}).get("users", []),
            "pending_users": owner_shares.get(calendar, {}).get("pending_users", []),
            "permission": permission,
        }

    def _respond_calendar_share(self, envelope: Envelope) -> Dict[str, Any]:
        owner = envelope.payload.get("owner")
        calendar = envelope.payload.get("calendar")
        response = envelope.payload.get("response")
        if not isinstance(owner, str) or not owner.strip():
            return {"code": 422, "reason": "invalid_share_owner"}
        if not isinstance(calendar, str) or not calendar.strip():
            return {"code": 422, "reason": "invalid_calendar"}
        if response not in ("ACCEPTED", "DECLINED"):
            return {"code": 422, "reason": "invalid_share_response"}
        share = self.calendar_shares.get(owner, {}).get(calendar)
        if not share or envelope.sender_id not in share.get("pending_users", []):
            return {"code": 409, "reason": "share_invitation_not_pending"}
        share["pending_users"].remove(envelope.sender_id)
        if response == "ACCEPTED":
            share.setdefault("users", []).append(envelope.sender_id)
        else:
            share.get("permissions", {}).pop(envelope.sender_id, None)
        if not share.get("users") and not share.get("pending_users"):
            owner_shares = self.calendar_shares.get(owner, {})
            owner_shares.pop(calendar, None)
            if not owner_shares:
                self.calendar_shares.pop(owner, None)
        return {"ok": True, "owner": owner, "calendar": calendar, "response": response}

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return the requested users' busy windows for the time range."""
        if (start is None) != (end is None):
            raise ValueError("availability_requires_start_and_end")
        if start is not None and end is not None and not self._valid_window(start, end):
            raise ValueError("invalid_window")
        if exclude_uid is not None:
            excluded_event = self.events.get(exclude_uid)
            if excluded_event is None or (
                viewer is not None and not self._can_edit_event(excluded_event, viewer)
            ):
                raise ValueError("invalid_excluded_event")
        selected = users if users else sorted(
            set(self.busy)
            | {
                user
                for event in self.events.values()
                for user in [event["organizer"], *event["participants"]]
            }
        )
        if viewer is not None:
            # Free/busy is only exposed to the user itself and to users the
            # owner shared a calendar with. Without this check any authenticated
            # user could poll anyone's availability and the ``freebusy``
            # permission would have no effect.
            selected = [user for user in selected if self._can_view_freebusy(user, viewer)]
        result: Dict[str, str] = {}
        for user in selected:
            result[user] = (
                "busy"
                if self._is_busy(user, start, end, viewer, exclude_uid)
                else "available"
            )
        return {"users": result, "as_of": self.applied_index}

    def conflicts(
        self, user: str, start: str, end: str, exclude_uid: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return events that overlap the requested time range."""
        if not self._valid_window(start, end):
            raise ValueError("invalid_window")
        matches = []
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
        return {"user": user, "conflicts": matches, "as_of": self.applied_index}

    def sync(self, since: int = 0, limit: int = 100) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        if (
            not isinstance(since, int)
            or isinstance(since, bool)
            or since < 0
        ):
            raise ValueError("invalid_sync_cursor")
        scanned = [item for item in self.log if item["index"] > since][:limit]
        entries = [
            item
            for item in scanned
            if item["command"].get("type") != "BUSY_UPDATE"
        ]
        next_cursor = scanned[-1]["index"] if scanned else since
        return {"entries": copy.deepcopy(entries), "next": next_cursor, "as_of": self.applied_index}

    def sync_for(
        self,
        user_id: str,
        since: int = 0,
        limit: int = 100,
        include_snapshot: bool = True,
    ) -> Dict[str, Any]:
        """Synchronize for."""
        page = self.sync(since, limit)
        # The cursor must be inside the retained history. A trimmed window and a
        # snapshot restore (which leaves the log empty) both break incremental
        # sync: the client would advance its cursor without ever seeing the
        # missing state, so force the snapshot instead.
        window_start = self.log[0]["index"] if self.log else self.applied_index + 1
        if since < window_start - 1:
            include_snapshot = True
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
        visible_entries = []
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
        page["entries"] = visible_entries
        if not include_snapshot:
            return page
        visible_uids = [
            uid
            for uid, event in self.events.items()
            if self._can_view_event(event, user_id)
        ]
        visible_events = {
            uid: event_view_for_user(self.events[uid], user_id, self.calendar_shares)
            for uid in visible_uids
        }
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
        return page

    @staticmethod
    def _participants(value: Any) -> List[str]:
        """Return the normalized participant IDs for an event."""
        if not isinstance(value, list):
            raise ValueError("participants_must_be_a_list")
        participants = []
        for item in value:
            user = item if isinstance(item, str) else item.get("user_id") if isinstance(item, dict) else None
            if not isinstance(user, str) or not user.strip():
                raise ValueError("invalid_participant")
            if user not in participants:
                participants.append(user)
        return participants

    def _has_conflict(
        self, user: str, payload: Dict[str, Any], exclude_uid: Optional[str] = None
    ) -> bool:
        """Check whether the user has a conflicting event in the requested time range."""
        start, end = payload.get("start"), payload.get("end")
        if not isinstance(start, str) or not isinstance(end, str):
            return False
        return bool(self.conflicts(user, start, end, exclude_uid)["conflicts"])

    def _is_busy(
        self,
        user: str,
        start: Optional[str],
        end: Optional[str],
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> bool:
        """Determine whether the event blocks the user's availability."""
        can_view_busy_windows = (
            viewer is None or self._can_view_freebusy(user, viewer)
        )
        if not can_view_busy_windows:
            return False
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
        for event in self.events.values():
            if (
                event["uid"] == exclude_uid
                or not self._event_is_busy_for(event, user, viewer)
            ):
                continue
            payload = event["payload"]
            if self._overlaps(start, end, payload.get("start"), payload.get("end")):
                return True
        return any(
            window.get("availability") == "busy"
            and self._overlaps(start, end, window.get("start"), window.get("end"))
            for window in self.busy.get(user, {}).get("windows", [])
        )

    @classmethod
    def _event_payload(
        cls,
        value: Dict[str, Any],
        default_kind: Optional[str] = None,
        default_visibility: str = "public",
        default_participants: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Build the event data stored by the state machine."""
        if not isinstance(value, dict):
            raise ValueError("event_payload_must_be_an_object")
        payload = copy.deepcopy(value)
        description = payload.get("description", "")
        if not isinstance(description, str):
            raise ValueError("invalid_event_description")
        payload["description"] = description
        kind = str(
            payload.get(
                "kind",
                default_kind
                or ("group" if payload.get("participants") else "personal"),
            )
        ).lower()
        if kind not in ("personal", "group"):
            raise ValueError("invalid_event_kind")
        visibility = payload.get("visibility", default_visibility)
        if visibility not in ("private", "public"):
            raise ValueError("invalid_event_visibility")
        participants = cls._participants(
            payload.get("participants", default_participants or [])
        )
        if "start" in payload or "end" in payload:
            if not isinstance(payload.get("start"), str) or not isinstance(
                payload.get("end"), str
            ):
                raise ValueError("event_requires_start_and_end")
            if not cls._valid_window(payload["start"], payload["end"]):
                raise ValueError("invalid_window")
        if kind == "group" and "start" in payload:
            payload.setdefault("deadline_utc", payload["start"])
        if "deadline_utc" in payload and cls._parse_datetime(
            payload["deadline_utc"]
        ) is None:
            raise ValueError("invalid_deadline")
        payload["kind"] = kind
        payload["participants"] = participants
        payload["visibility"] = visibility
        confirmation_rule = str(payload.get("confirmation_rule", "ALL")).upper()
        if confirmation_rule not in ("ALL", "MAJORITY", "QUORUM", "ORGANIZER"):
            raise ValueError("invalid_confirmation_rule")
        payload["confirmation_rule"] = confirmation_rule
        if confirmation_rule == "QUORUM":
            quorum = payload.get("quorum")
            if (
                not isinstance(quorum, int)
                or isinstance(quorum, bool)
                or quorum < 1
                or quorum > len(participants)
            ):
                raise ValueError("invalid_quorum")
        return payload

    @staticmethod
    def _parse_datetime(value: Any) -> Optional[datetime]:
        """Parse datetime."""
        if not isinstance(value, str):
            return None
        normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(timezone.utc)

    @classmethod
    def _valid_window(cls, start: Any, end: Any) -> bool:
        """Check that a time range has valid, ordered endpoints."""
        parsed_start = cls._parse_datetime(start)
        parsed_end = cls._parse_datetime(end)
        return (
            parsed_start is not None
            and parsed_end is not None
            and parsed_start < parsed_end
        )

    @staticmethod
    def _overlaps(start: Any, end: Any, other_start: Any, other_end: Any) -> bool:
        """Check whether two time ranges overlap."""
        parsed = [
            CalendarFSM._parse_datetime(value)
            for value in (start, end, other_start, other_end)
        ]
        if any(value is None for value in parsed):
            return False
        start_time, end_time, other_start_time, other_end_time = parsed
        return start_time < other_end_time and other_start_time < end_time

    @staticmethod
    def _event_involves(event: Dict[str, Any], user: str) -> bool:
        """Check whether the user organizes or participates in the event."""
        return event["organizer"] == user or user in event.get("participants", [])

    def _event_is_busy_for(
        self, event: Dict[str, Any], user: str, viewer: Optional[str] = None
    ) -> bool:
        """Check whether the event blocks availability for the specified user."""
        if event["state"] in ("CANCELLED", "EXPIRED", "NOT_CONFIRMED"):
            return False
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
        if user == event["organizer"]:
            return True
        if user not in event.get("participants", []):
            return False
        if event["state"] == "CONFIRMED":
            return True
        return self.attendance.get(event["uid"], {}).get(user) in (
            "ACCEPTED",
            "TENTATIVE",
        )

    def _can_view_freebusy(self, owner: str, viewer: str) -> bool:
        """Check whether the user may view another calendar's free-busy data."""
        if owner == viewer:
            return True
        return any(
                share_permission_for_user(share, viewer) in ("freebusy", "details", "edit")
            for share in self.calendar_shares.get(owner, {}).values()
        )

    def _can_view_command(self, command: Dict[str, Any], user_id: str) -> bool:
        """Check whether the user may see the command and its details."""
        event = self.events.get(command.get("uid"))
        if event is None:
            return False
        if event["organizer"] == user_id:
            return True
        payload = event.get("payload")
        visibility = event.get(
            "visibility",
            payload.get("visibility", "public") if isinstance(payload, dict) else "public",
        )
        shares = event_calendar_shares(event, self.calendar_shares)
        permissions = [
            share_permission_for_user(share, user_id)
            for share in shares
        ]
        if self._event_involves(event, user_id):
            return True
        if "freebusy" in permissions:
            return False
        if visibility == "private":
            return any(permission in ("details", "edit") for permission in permissions)
        return self._can_view_event(event, user_id)

    def _can_view_event(self, event: Dict[str, Any], user_id: str) -> bool:
        """Check whether the user may view the event."""
        if event["organizer"] == user_id:
            return True
        payload = event.get("payload")
        visibility = event.get(
            "visibility",
            payload.get("visibility", "public") if isinstance(payload, dict) else "public",
        )
        shares = event_calendar_shares(event, self.calendar_shares)
        permissions = [
            share_permission_for_user(share, user_id)
            for share in shares
        ]
        if self._event_involves(event, user_id):
            return True
        if "freebusy" in permissions:
            return False
        return any(permission in ("details", "edit") for permission in permissions)

    def _can_edit_event(self, event: Dict[str, Any], user_id: str) -> bool:
        """Check whether the user may edit the event."""
        if event["organizer"] == user_id:
            return True
        payload = event.get("payload")
        visibility = event.get(
            "visibility",
            payload.get("visibility", "public") if isinstance(payload, dict) else "public",
        )
        if (
            visibility == "private"
            and isinstance(payload, dict)
            and payload.get("hide_from_freebusy") is True
        ):
            return False
        return bool(
            any(
                share_permission_for_user(share, user_id) == "edit"
                for share in event_calendar_shares(event, self.calendar_shares)
            )
        )

    def _shares_for(self, user_id: str) -> List[Dict[str, Any]]:
        """Return the calendar shares applicable to the event."""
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

    def _calendar_invitations_for(self, user_id: str) -> List[Dict[str, Any]]:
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

    def snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Serialize the state machine for replication."""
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
        if include_log:
            snapshot["log"] = copy.deepcopy(self.log)
        return snapshot

    def read_snapshot(self) -> Dict[str, Any]:
        """Return only the domain projection needed by calendar reads."""
        return {
            "events": copy.deepcopy(self.events),
            "attendance": copy.deepcopy(self.attendance),
            "counters": copy.deepcopy(self.counters),
            "calendar_shares": copy.deepcopy(self.calendar_shares),
            "busy": copy.deepcopy(self.busy),
            "applied_index": self.applied_index,
        }

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credential records."""
        return copy.deepcopy(self.accounts)

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered device public keys, optionally for one user."""
        if user_id is not None:
            return copy.deepcopy(self.device_keys.get(user_id, {}))
        return copy.deepcopy(self.device_keys)

    @classmethod
    def from_snapshot(cls, snapshot: Dict[str, Any]) -> "CalendarFSM":
        """Restore a calendar state machine from its serialized snapshot."""
        fsm = cls()
        fsm.accounts = copy.deepcopy(snapshot.get("accounts", {}))
        stored_keys = snapshot.get("device_keys", {})
        fsm.device_keys = (
            copy.deepcopy(stored_keys) if isinstance(stored_keys, dict) else {}
        )
        fsm.events = copy.deepcopy(snapshot.get("events", {}))
        fsm.attendance = copy.deepcopy(snapshot.get("attendance", {}))
        fsm.counters = copy.deepcopy(snapshot.get("counters", {}))
        fsm.calendar_shares = copy.deepcopy(snapshot.get("calendar_shares", {}))
        fsm.busy = copy.deepcopy(snapshot.get("busy", {}))
        stored_seen = copy.deepcopy(snapshot.get("seen", {}))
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
        fsm.log = copy.deepcopy(snapshot.get("log", []))
        fsm.applied_index = int(snapshot.get("applied_index", 0))
        return fsm
