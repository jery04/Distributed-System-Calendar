"""Persists pending client commands and reconciles them with server synchronization responses."""
import json  # Imports json for implementation support
import sqlite3  # Imports sqlite3 for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Any, Callable, Dict, Iterable, List, Optional  # Imports Any, Callable, Dict, Iterable, List, Optional from typing for implementation support

from pkg.security import (  # Imports decrypt_text, encrypt_text, generate_key, key_from_environment, load_or_create_key_file from pkg.security for implementation support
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

    # 0. Define a supporting implementation
    def __init__(
        self,
        path: str = "outbox.db",
        encryption_key: Optional[bytes] = None,
        key_file: Optional[Path] = None,
    ) -> None:
        """Initialize the instance and its required state."""
        # 0. Apply conditional handling
        if encryption_key is None:
            encryption_key = key_from_environment()
        # 1. Apply conditional handling
        if encryption_key is None:
            if str(path) == ":memory:":
                encryption_key = generate_key()
            else:
                encryption_key = load_or_create_key_file(
                    key_file or Path(str(path) + ".key")
                )
        # 2. Apply conditional handling
        if not isinstance(encryption_key, (bytes, bytearray)) or len(
            encryption_key
        ) != 32:
            raise ValueError("outbox encryption key must be 32 bytes")
        # 3. Update or initialize state
        self._key = bytes(encryption_key)
        # 4. Update or initialize state
        self.connection = sqlite3.connect(path)
        # 5. Execute the operation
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
        # 6. Update or initialize state
        columns = {
            row[1] for row in self.connection.execute("PRAGMA table_info(outbox)")
        }
        # 7. Apply conditional handling
        if "last_error" not in columns:
            self.connection.execute(
                "ALTER TABLE outbox ADD COLUMN last_error TEXT"
            )
        # 8. Execute the operation
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value INTEGER NOT NULL)"
        )
        # 9. Execute the operation
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS remote_events (
                uid TEXT PRIMARY KEY,
                event TEXT NOT NULL,
                attendance TEXT NOT NULL
            )
            """
        )
        # 10. Execute the operation
        self.connection.commit()

    # 1. Define a supporting implementation
    def enqueue(self, command: Dict[str, Any]) -> None:
        """Persist a command for later delivery to the server."""
        # 0. Execute the operation
        self._validate_command(command)
        # 1. Update or initialize state
        encoded = self._encode(command)
        # 2. Update or initialize state
        row = self.connection.execute(
            "SELECT payload FROM outbox WHERE msg_id=?", (command["msg_id"],)
        ).fetchone()
        # 3. Apply conditional handling
        if row is not None:
            if self._open_text(row[0], "outbox-payload") != encoded:
                raise ValueError("outbox msg_id is already used by another command")
            return
        # 4. Execute the operation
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
        # 5. Execute the operation
        self.connection.commit()

    # 2. Define a supporting implementation
    def pending(self) -> List[Dict[str, Any]]:
        """Return commands that are waiting to be delivered."""
        # 0. Update or initialize state
        rows = self.connection.execute(
            "SELECT msg_id, uid, sequence, payload, attempts "
            "FROM outbox WHERE state='PENDING' ORDER BY rowid"
        ).fetchall()
        # 1. Update or initialize state
        items = []
        # 2. Iterate through the items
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
        # 3. Return the prepared result
        return items

    # 3. Define a supporting implementation
    def send_pending(
        self, send: Callable[[Dict[str, Any]], Dict[str, Any]]
    ) -> int:
        """Send pending commands in order, preserving failed commands for retry."""
        # 0. Update or initialize state
        sent = 0
        # 1. Iterate through the items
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
        # 2. Return the prepared result
        return sent

    # 4. Define a supporting implementation
    def mark_attempt(self, msg_id: str) -> None:
        """Record an attempt to deliver the specified command."""
        # 0. Update or initialize state
        cursor = self.connection.execute(
            "UPDATE outbox SET attempts=attempts+1 "
            "WHERE msg_id=? AND state='PENDING'",
            (msg_id,),
        )
        # 1. Apply conditional handling
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        # 2. Execute the operation
        self.connection.commit()

    # 5. Define a supporting implementation
    def mark_sent(self, msg_id: str) -> None:
        """Mark a command as successfully delivered."""
        # 0. Update or initialize state
        cursor = self.connection.execute(
            "UPDATE outbox SET state='SENT' "
            "WHERE msg_id=? AND state='PENDING'",
            (msg_id,),
        )
        # 1. Apply conditional handling
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        # 2. Execute the operation
        self.connection.commit()

    # 6. Define a supporting implementation
    def mark_conflict(self, msg_id: str, response: Dict[str, Any]) -> None:
        """Keep the command pending and record its conflict for reconciliation."""
        # 0. Update or initialize state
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
        # 1. Apply conditional handling
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        # 2. Execute the operation
        self.connection.commit()

    # 7. Define a supporting implementation
    def mark_rejected(self, msg_id: str, response: Dict[str, Any]) -> None:
        """Move a permanently rejected command out of the pending queue."""
        # 0. Update or initialize state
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
        # 1. Apply conditional handling
        if cursor.rowcount != 1:
            raise KeyError(f"outbox pending command not found: {msg_id}")
        # 2. Execute the operation
        self.connection.commit()

    # 8. Define a supporting implementation
    def conflicts(self) -> List[Dict[str, Any]]:
        """Return events that overlap the requested time range."""
        # 0. Update or initialize state
        rows = self.connection.execute(
            "SELECT msg_id, uid, sequence, payload, attempts, last_error "
            "FROM outbox WHERE state='CONFLICT' ORDER BY rowid"
        ).fetchall()
        # 1. Return the prepared result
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

    # 9. Define a supporting implementation
    def rejected(self) -> List[Dict[str, Any]]:
        """Return commands that were permanently rejected."""
        # 0. Update or initialize state
        rows = self.connection.execute(
            "SELECT msg_id, uid, sequence, payload, attempts, last_error "
            "FROM outbox WHERE state='REJECTED' ORDER BY rowid"
        ).fetchall()
        # 1. Return the prepared result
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

    # 10. Define a supporting implementation
    def cursor(self) -> int:
        """Return the last reconciled server synchronization cursor."""
        # 0. Update or initialize state
        row = self.connection.execute(
            "SELECT value FROM sync_state WHERE key='calendar'"
        ).fetchone()
        # 1. Return the prepared result
        return int(row[0]) if row else 0

    # 11. Define a supporting implementation
    def set_cursor(self, value: int) -> None:
        """Persist the server synchronization cursor."""
        # 0. Apply conditional handling
        if value < self.cursor():
            raise ValueError("sync cursor cannot move backwards")
        # 1. Execute the operation
        self.connection.execute(
            "INSERT INTO sync_state(key, value) VALUES ('calendar', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (value,),
        )
        # 2. Execute the operation
        self.connection.commit()

    # 12. Define a supporting implementation
    def reconcile(
        self,
        entries: Iterable[Dict],
        next_cursor: Optional[int] = None,
        snapshot: Optional[Dict[str, Any]] = None,
    ) -> int:
        """Atomically persist a sync page and advance across filtered records."""
        # 0. Update or initialize state
        cursor = self.cursor()
        # 1. Update or initialize state
        page = list(entries)
        # 2. Update or initialize state
        indexes = [self._entry_index(entry) for entry in page]
        # 3. Apply conditional handling
        if any(left >= right for left, right in zip(indexes, indexes[1:])):
            raise ValueError("sync entries are not in increasing order")

        # 4. Update or initialize state
        target = indexes[-1] if indexes else cursor
        # 5. Apply conditional handling
        if next_cursor is not None:
            target = int(next_cursor)
            if target < (indexes[-1] if indexes else cursor):
                raise ValueError("sync cursor precedes returned entries")
        # 6. Apply conditional handling
        if target < cursor:
            raise ValueError("sync cursor cannot move backwards")
        # 7. Apply conditional handling
        if snapshot is not None:
            if not isinstance(snapshot, dict) or not isinstance(
                snapshot.get("events"), dict
            ):
                raise ValueError("sync snapshot must contain an events object")
            as_of = snapshot.get("applied_index")
            if not isinstance(as_of, int) or isinstance(as_of, bool) or as_of < target:
                raise ValueError("sync snapshot index precedes its cursor")
        # 8. Apply conditional handling
        if next_cursor is None and indexes:
            expected = cursor + 1
            for index in indexes:
                if index <= cursor:
                    continue
                if index != expected:
                    raise ValueError("sync entries are not contiguous")
                expected += 1

        # 9. Use resources within a scoped context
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
        # 10. Return the prepared result
        return target

    # 13. Define a supporting implementation
    def synced_snapshot(self) -> Dict[str, Any]:
        """Replace the local projection with the authorized server snapshot."""
        # 0. Update or initialize state
        rows = self.connection.execute(
            "SELECT uid, event, attendance FROM remote_events ORDER BY uid"
        ).fetchall()
        # 1. Update or initialize state
        as_of = self.connection.execute(
            "SELECT value FROM sync_state WHERE key='as_of'"
        ).fetchone()
        # 2. Return the prepared result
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

    # 14. Define a supporting implementation
    def close(self) -> None:
        """Close the resources owned by this instance."""
        # 0. Execute the operation
        self.connection.close()

    # 15. Define a supporting implementation
    def _seal_text(self, value: str, purpose: str) -> str:
        """Encrypt one text column with a purpose-specific associated tag."""
        # 0. Return the prepared result
        return encrypt_text(self._key, value, aad=purpose.encode("ascii"))

    # 16. Define a supporting implementation
    def _open_text(self, value: str, purpose: str) -> str:
        """Decrypt one text column, accepting legacy plaintext rows."""
        # 0. Return the prepared result
        return decrypt_text(self._key, value, aad=purpose.encode("ascii"))

    @staticmethod
    # 17. Define a supporting implementation
    def _encode(value: Dict[str, Any]) -> str:
        """Encode."""
        # 0. Return the prepared result
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    @staticmethod
    # 18. Define a supporting implementation
    def _entry_index(entry: Dict[str, Any]) -> int:
        """Extract the synchronization index from an outbox entry."""
        # 0. Handle guarded operations and failures
        try:
            index = entry["index"]
        except (KeyError, TypeError) as exc:
            raise ValueError("sync entry is missing its index") from exc
        # 1. Apply conditional handling
        if not isinstance(index, int) or isinstance(index, bool) or index < 1:
            raise ValueError("sync entry index must be a positive integer")
        # 2. Return the prepared result
        return index

    @staticmethod
    # 19. Define a supporting implementation
    def _validate_command(command: Dict[str, Any]) -> None:
        """Validate command."""
        # 0. Update or initialize state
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
        # 1. Apply conditional handling
        if not isinstance(command, dict) or required - set(command):
            raise ValueError("outbox requires a complete calendar command")
        # 2. Apply conditional handling
        if not isinstance(command["msg_id"], str) or not command["msg_id"].strip():
            raise ValueError("outbox command requires a non-empty msg_id")
        # 3. Apply conditional handling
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

    # 0. Define a supporting implementation
    def __init__(self, msg_id: str, response: Dict[str, Any]) -> None:
        """Initialize the instance and its required state."""
        # 0. Execute the operation
        super().__init__(
            f"outbox command {msg_id} was not accepted: {response!r}"
        )
        # 1. Update or initialize state
        self.msg_id = msg_id
        # 2. Update or initialize state
        self.response = response
