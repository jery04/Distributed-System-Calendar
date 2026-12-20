"""Persists pending client commands and reconciles them with server synchronization responses."""
import json
import sqlite3
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

from pkg.security import (
    decrypt_text,
    encrypt_text,
    generate_key,
    key_from_environment,
    load_or_create_key_file,
)

# Status codes that describe a command the server will keep rejecting: the
# payload or the identity is wrong, so retrying it cannot help.
PERMANENT_REJECTION_CODES = frozenset({400, 403, 404, 410, 422})


class Outbox:
    """Durable command outbox and sync inbox for an offline-first client."""

    def __init__(
        self,
        path: str = "outbox.db",
        encryption_key: Optional[bytes] = None,
        key_file: Optional[Path] = None,
    ) -> None:
        """Initialize the instance and its required state."""
        if encryption_key is None:
            encryption_key = key_from_environment()
        if encryption_key is None:
            if str(path) == ":memory:":
                encryption_key = generate_key()
            else:
                encryption_key = load_or_create_key_file(
                    key_file or Path(str(path) + ".key")
                )
        if not isinstance(encryption_key, (bytes, bytearray)) or len(
            encryption_key
        ) != 32:
            raise ValueError("outbox encryption key must be 32 bytes")
        self._key = bytes(encryption_key)
        self.connection = sqlite3.connect(path)
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                msg_id TEXT PRIMARY KEY,
                uid TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                payload TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'PENDING',
                attempts INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        columns = {
            row[1] for row in self.connection.execute("PRAGMA table_info(outbox)")
        }
        if "last_error" not in columns:
            self.connection.execute(
                "ALTER TABLE outbox ADD COLUMN last_error TEXT"
            )
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value INTEGER NOT NULL)"
        )
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS remote_events (
                uid TEXT PRIMARY KEY,
                event TEXT NOT NULL,
                attendance TEXT NOT NULL
            )
            """
        )
        self.connection.commit()

    def enqueue(self, command: Dict[str, Any]) -> None:
        """Persist a command for later delivery to the server."""
        self._validate_command(command)
        encoded = self._encode(command)
        row = self.connection.execute(
            "SELECT payload FROM outbox WHERE msg_id=?", (command["msg_id"],)
        ).fetchone()
        if row is not None:
            if self._open_text(row[0], "outbox-payload") != encoded:
                raise ValueError("outbox msg_id is already used by another command")
            return
        self.connection.execute(
            """
            INSERT INTO outbox(msg_id, uid, sequence, payload)
            VALUES (?, ?, ?, ?)
            """,
            (
                command["msg_id"],
                command["uid"],
                command["sequence"],
                self._seal_text(encoded, "outbox-payload"),
            ),
        )
        self.connection.commit()

    def pending(self) -> List[Dict[str, Any]]:
        """Return commands that are waiting to be delivered."""
        rows = self.connection.execute(
            "SELECT msg_id, uid, sequence, payload, attempts "
            "FROM outbox WHERE state='PENDING' ORDER BY rowid"
        ).fetchall()
        items = []
        for row in rows:
            command = json.loads(self._open_text(row[3], "outbox-payload"))
            self._validate_command(command)
            items.append(
                {
                    "msg_id": row[0],
                    "uid": row[1],
                    "sequence": row[2],
                    "command": command,
                    "attempts": row[4],
                }
            )
        return items

    def send_pending(
        self, send: Callable[[Dict[str, Any]], Dict[str, Any]]
    ) -> int:
        """Send pending commands in order, preserving failed commands for retry."""
        sent = 0
        for item in self.pending():
            command = item["command"]
            self.mark_attempt(item["msg_id"])
            response = send(command)
            if not isinstance(response, dict):
                raise TypeError("outbox sender must return a response object")
            if response.get("code") == 200:
                self.mark_sent(item["msg_id"])
                sent += 1
                continue
            if response.get("code") == 409:
                self.mark_conflict(item["msg_id"], response)
            elif response.get("code") in PERMANENT_REJECTION_CODES:
                # Retrying this command can never succeed, so park it instead
                # of leaving it at the head of the queue forever.
                self.mark_rejected(item["msg_id"], response)
            raise OutboxDeliveryError(item["msg_id"], response)
        return sent

    def mark_attempt(self, msg_id: str) -> None:
        """Record an attempt to deliver the specified command."""
        cursor = self.connection.execute(
            "UPDATE outbox SET attempts=attempts+1 "
            "WHERE msg_id=? AND state='PENDING'",
            (msg_id,),
        )
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        self.connection.commit()

    def mark_sent(self, msg_id: str) -> None:
        """Mark a command as successfully delivered."""
        cursor = self.connection.execute(
            "UPDATE outbox SET state='SENT' "
            "WHERE msg_id=? AND state='PENDING'",
            (msg_id,),
        )
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        self.connection.commit()

    def mark_conflict(self, msg_id: str, response: Dict[str, Any]) -> None:
        """Keep the command pending and record its conflict for reconciliation."""
        cursor = self.connection.execute(
            "UPDATE outbox SET state='CONFLICT', last_error=? "
            "WHERE msg_id=? AND state='PENDING'",
            (
                self._seal_text(
                    self._encode({"command_error": response}),
                    "outbox-error",
                ),
                msg_id,
            ),
        )
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        self.connection.commit()

    def mark_rejected(self, msg_id: str, response: Dict[str, Any]) -> None:
        """Move a permanently rejected command out of the pending queue."""
        cursor = self.connection.execute(
            "UPDATE outbox SET state='REJECTED', last_error=? "
            "WHERE msg_id=? AND state='PENDING'",
            (
                self._seal_text(
                    self._encode({"command_error": response}),
                    "outbox-error",
                ),
                msg_id,
            ),
        )
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        self.connection.commit()

    def conflicts(self) -> List[Dict[str, Any]]:
        """Return events that overlap the requested time range."""
        rows = self.connection.execute(
            "SELECT msg_id, uid, sequence, payload, attempts, last_error "
            "FROM outbox WHERE state='CONFLICT' ORDER BY rowid"
        ).fetchall()
        return [
            {
                "msg_id": row[0],
                "uid": row[1],
                "sequence": row[2],
                "command": json.loads(
                    self._open_text(row[3], "outbox-payload")
                ),
                "attempts": row[4],
                "error": (
                    json.loads(self._open_text(row[5], "outbox-error"))
                    if row[5]
                    else None
                ),
            }
            for row in rows
        ]

    def rejected(self) -> List[Dict[str, Any]]:
        """Return commands that were permanently rejected."""
        rows = self.connection.execute(
            "SELECT msg_id, uid, sequence, payload, attempts, last_error "
            "FROM outbox WHERE state='REJECTED' ORDER BY rowid"
        ).fetchall()
        return [
            {
                "msg_id": row[0],
                "uid": row[1],
                "sequence": row[2],
                "command": json.loads(
                    self._open_text(row[3], "outbox-payload")
                ),
                "attempts": row[4],
                "error": (
                    json.loads(self._open_text(row[5], "outbox-error"))
                    if row[5]
                    else None
                ),
            }
            for row in rows
        ]

    def cursor(self) -> int:
        """Return the last reconciled server synchronization cursor."""
        row = self.connection.execute(
            "SELECT value FROM sync_state WHERE key='calendar'"
        ).fetchone()
        return int(row[0]) if row else 0

    def set_cursor(self, value: int) -> None:
        """Persist the server synchronization cursor."""
        if value < self.cursor():
            raise ValueError("sync cursor cannot move backwards")
        self.connection.execute(
            "INSERT INTO sync_state(key, value) VALUES ('calendar', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (value,),
        )
        self.connection.commit()

    def reconcile(
        self,
        entries: Iterable[Dict],
        next_cursor: Optional[int] = None,
        snapshot: Optional[Dict[str, Any]] = None,
    ) -> int:
        """Atomically persist a sync page and advance across filtered records."""
        cursor = self.cursor()
        page = list(entries)
        indexes = [self._entry_index(entry) for entry in page]
        if any(left >= right for left, right in zip(indexes, indexes[1:])):
            raise ValueError("sync entries are not in increasing order")

        target = indexes[-1] if indexes else cursor
        if next_cursor is not None:
            target = int(next_cursor)
            if target < (indexes[-1] if indexes else cursor):
                raise ValueError("sync cursor precedes returned entries")
        if target < cursor:
            raise ValueError("sync cursor cannot move backwards")
        if snapshot is not None:
            if not isinstance(snapshot, dict) or not isinstance(
                snapshot.get("events"), dict
            ):
                raise ValueError("sync snapshot must contain an events object")
            as_of = snapshot.get("applied_index")
            if not isinstance(as_of, int) or isinstance(as_of, bool) or as_of < target:
                raise ValueError("sync snapshot index precedes its cursor")
        if next_cursor is None and indexes:
            expected = cursor + 1
            for index in indexes:
                if index <= cursor:
                    continue
                if index != expected:
                    raise ValueError("sync entries are not contiguous")
                expected += 1

        with self.connection:
            for entry in page:
                event = entry.get("event")
                if isinstance(event, dict) and isinstance(event.get("uid"), str):
                    self.connection.execute(
                        """
                        INSERT INTO remote_events(uid, event, attendance)
                        VALUES (?, ?, ?)
                        ON CONFLICT(uid) DO UPDATE SET
                            event=excluded.event,
                            attendance=excluded.attendance
                        """,
                        (
                            event["uid"],
                            self._seal_text(
                                self._encode(event), "outbox-event"
                            ),
                            self._seal_text(
                                self._encode(entry.get("attendance", {})),
                                "outbox-attendance",
                            ),
                        ),
                    )
            if snapshot is not None:
                self.connection.execute("DELETE FROM remote_events")
                attendance = snapshot.get("attendance", {})
                if not isinstance(attendance, dict):
                    raise ValueError("sync snapshot attendance must be an object")
                for uid, event in snapshot["events"].items():
                    if not isinstance(uid, str) or not isinstance(event, dict):
                        raise ValueError("sync snapshot contains an invalid event")
                    self.connection.execute(
                        """
                        INSERT INTO remote_events(uid, event, attendance)
                        VALUES (?, ?, ?)
                        """,
                        (
                            uid,
                            self._seal_text(
                                self._encode(event), "outbox-event"
                            ),
                            self._seal_text(
                                self._encode(attendance.get(uid, {})),
                                "outbox-attendance",
                            ),
                        ),
                    )
            self.connection.execute(
                "INSERT INTO sync_state(key, value) VALUES ('calendar', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (target,),
            )
            self.connection.execute(
                "INSERT INTO sync_state(key, value) VALUES ('as_of', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (snapshot["applied_index"] if snapshot is not None else target,),
            )
        return target

    def synced_snapshot(self) -> Dict[str, Any]:
        """Replace the local projection with the authorized server snapshot."""
        rows = self.connection.execute(
            "SELECT uid, event, attendance FROM remote_events ORDER BY uid"
        ).fetchall()
        as_of = self.connection.execute(
            "SELECT value FROM sync_state WHERE key='as_of'"
        ).fetchone()
        return {
            "events": {
                row[0]: json.loads(self._open_text(row[1], "outbox-event"))
                for row in rows
            },
            "attendance": {
                row[0]: json.loads(
                    self._open_text(row[2], "outbox-attendance")
                )
                for row in rows
            },
            "applied_index": int(as_of[0]) if as_of else 0,
        }

    def close(self) -> None:
        """Close the resources owned by this instance."""
        self.connection.close()

    def _seal_text(self, value: str, purpose: str) -> str:
        """Encrypt one text column with a purpose-specific associated tag."""
        return encrypt_text(self._key, value, aad=purpose.encode("ascii"))

    def _open_text(self, value: str, purpose: str) -> str:
        """Decrypt one text column, accepting legacy plaintext rows."""
        return decrypt_text(self._key, value, aad=purpose.encode("ascii"))

    @staticmethod
    def _encode(value: Dict[str, Any]) -> str:
        """Encode."""
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _entry_index(entry: Dict[str, Any]) -> int:
        """Extract the synchronization index from an outbox entry."""
        try:
            index = entry["index"]
        except (KeyError, TypeError) as exc:
            raise ValueError("sync entry is missing its index") from exc
        if not isinstance(index, int) or isinstance(index, bool) or index < 1:
            raise ValueError("sync entry index must be a positive integer")
        return index

    @staticmethod
    def _validate_command(command: Dict[str, Any]) -> None:
        """Validate command."""
        required = {
            "deployment_id",
            "group_id",
            "msg_id",
            "type",
            "uid",
            "sender_id",
            "key_id",
            "sequence",
            "seen_sequence",
            "client_sent_at",
            "payload",
        }
        if not isinstance(command, dict) or required - set(command):
            raise ValueError("outbox requires a complete calendar command")
        if not isinstance(command["msg_id"], str) or not command["msg_id"].strip():
            raise ValueError("outbox command requires a non-empty msg_id")
        if (
            not isinstance(command["uid"], str)
            or not command["uid"].strip()
            or not isinstance(command["sequence"], int)
            or isinstance(command["sequence"], bool)
            or command["sequence"] < 1
        ):
            raise ValueError("outbox command has invalid event identity or sequence")


class OutboxDeliveryError(RuntimeError):
    """A server rejected a pending command; the caller must reconcile it."""

    def __init__(self, msg_id: str, response: Dict[str, Any]) -> None:
        """Initialize the instance and its required state."""
        super().__init__(
            f"outbox command {msg_id} was not accepted: {response!r}"
        )
        self.msg_id = msg_id
        self.response = response
