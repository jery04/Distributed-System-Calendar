"""SQLite persistence for Raft term, vote and log."""

import json  # Imports json for implementation support
import sqlite3  # Imports sqlite3 for implementation support
import threading  # Imports threading for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Any, Dict, Iterable, List, Optional, Protocol, Tuple  # Imports Any, Dict, Iterable, List, Optional, Protocol, Tuple from typing for implementation support

from pkg.security import (  # Imports BINARY_PREFIX, decrypt_bytes, decrypt_text, encrypt_bytes, encrypt_text, key_from_environment, load_or_create_key_file from pkg.security for implementation support
    BINARY_PREFIX,
    decrypt_bytes,
    decrypt_text,
    encrypt_bytes,
    encrypt_text,
    key_from_environment,
    load_or_create_key_file,
)

from .messages import LogEntry  # Imports LogEntry from messages for implementation support

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS log (
    idx INTEGER PRIMARY KEY,
    term INTEGER NOT NULL,
    command TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshot (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_included_index INTEGER NOT NULL,
    last_included_term INTEGER NOT NULL,
    data BLOB NOT NULL
);
"""


def _encode(value: Any) -> str:
    """Encode."""
    # 0. Return the prepared result
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=True,
        separators=(",", ":"),
    )


class Storage(Protocol):
    """Minimal persistence interface used by :class:`RaftNode`."""

    # 0. Define a supporting implementation
    def load_meta(self) -> Dict[str, Any]:
        """Return the stored meta keys, or an empty dict on a fresh database."""

    # 1. Define a supporting implementation
    def save_meta(
        self,
        current_term: int,
        voted_for: Optional[str],
        snapshot_index: int = 0,
        snapshot_term: int = 0,
    ) -> None:
        """Persist the durable election state and snapshot base atomically."""

    # 2. Define a supporting implementation
    def load_log(self) -> List[LogEntry]:
        """Return the stored entries ordered by index."""

    # 3. Define a supporting implementation
    def save_log(
        self,
        entries: Iterable[LogEntry],
        replace: bool = False,
        truncate_from: Optional[int] = None,
    ) -> None:
        """Persist changed entries atomically, optionally replacing a suffix."""

    # 4. Define a supporting implementation
    def save_snapshot(
        self,
        last_included_index: int,
        last_included_term: int,
        data: bytes,
    ) -> None:
        """Persist a snapshot and drop the compacted log prefix atomically."""

    # 5. Define a supporting implementation
    def load_snapshot(self) -> Optional[Tuple[int, int, bytes]]:
        """Return ``(index, term, data)`` or ``None`` when no snapshot exists."""


class SQLiteStorage:
    """Local durable storage for one Raft replica."""

    # 0. Define a supporting implementation
    def __init__(
        self,
        path: Path,
        encryption_key: Optional[bytes] = None,
        key_file: Optional[Path] = None,
    ) -> None:
        """Initialize the instance and its required state."""
        # 0. Update or initialize state
        self.path = Path(path)
        # 1. Execute the operation
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # 2. Apply conditional handling
        if encryption_key is None:
            encryption_key = key_from_environment()
        # 3. Apply conditional handling
        if encryption_key is None:
            encryption_key = load_or_create_key_file(
                key_file or Path(str(self.path) + ".key")
            )
        # 4. Apply conditional handling
        if not isinstance(encryption_key, (bytes, bytearray)) or len(
            encryption_key
        ) != 32:
            raise ValueError("raft: storage encryption key must be 32 bytes")
        # 5. Update or initialize state
        self._key = bytes(encryption_key)
        # 6. Update or initialize state
        self._lock = threading.RLock()
        # 7. Update or initialize state
        self._connection = sqlite3.connect(str(self.path), check_same_thread=False)
        # 8. Update or initialize state
        self._connection.row_factory = sqlite3.Row
        # 9. Use resources within a scoped context
        with self._lock:
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA synchronous=FULL")
            self._connection.execute("PRAGMA secure_delete=ON")
            self._connection.executescript(_SCHEMA)
            self._connection.commit()

    # 1. Define a supporting implementation
    def __enter__(self) -> "SQLiteStorage":
        """Return this instance for use as a context manager."""
        # 0. Return the prepared result
        return self

    # 2. Define a supporting implementation
    def __exit__(self, *exc_info: Any) -> None:
        """Release this instance?s resources when leaving a context manager."""
        # 0. Execute the operation
        self.close()

    # 3. Define a supporting implementation
    def close(self) -> None:
        """Close the resources owned by this instance."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._connection.close()

    # 4. Define a supporting implementation
    def load_meta(self) -> Dict[str, Any]:
        """Load meta."""
        # 0. Use resources within a scoped context
        with self._lock:
            rows = self._connection.execute(
                "SELECT key, value FROM meta"
            ).fetchall()
        # 1. Return the prepared result
        return {row["key"]: json.loads(row["value"]) for row in rows}

    # 5. Define a supporting implementation
    def save_meta(
        self,
        current_term: int,
        voted_for: Optional[str],
        snapshot_index: int = 0,
        snapshot_term: int = 0,
    ) -> None:
        """Persist meta."""
        # 0. Update or initialize state
        values = {
            "current_term": current_term,
            "voted_for": voted_for,
            "snapshot_index": snapshot_index,
            "snapshot_term": snapshot_term,
        }
        # 1. Use resources within a scoped context
        with self._lock, self._connection:
            self._connection.executemany(
                "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
                [(key, _encode(value)) for key, value in values.items()],
            )

    # 6. Define a supporting implementation
    def load_log(self) -> List[LogEntry]:
        """Load log."""
        # 0. Use resources within a scoped context
        with self._lock:
            rows = self._connection.execute(
                "SELECT idx, term, command FROM log ORDER BY idx"
            ).fetchall()
        # 1. Return the prepared result
        return [
            LogEntry(
                index=row["idx"],
                term=row["term"],
                command=json.loads(
                    decrypt_text(
                        self._key,
                        row["command"],
                        aad=b"raft-log-command",
                    )
                ),
            )
            for row in rows
        ]

    # 7. Define a supporting implementation
    def save_log(
        self,
        entries: Iterable[LogEntry],
        replace: bool = False,
        truncate_from: Optional[int] = None,
    ) -> None:
        """Persist log."""
        # 0. Apply conditional handling
        if replace and truncate_from is not None:
            raise ValueError("raft: cannot replace and truncate the log together")
        # 1. Update or initialize state
        rows = [
            (
                entry.index,
                entry.term,
                encrypt_text(
                    self._key,
                    _encode(entry.command),
                    aad=b"raft-log-command",
                ),
            )
            for entry in entries
        ]
        # 2. Use resources within a scoped context
        with self._lock, self._connection:
            if replace:
                self._connection.execute("DELETE FROM log")
            elif truncate_from is not None:
                self._connection.execute(
                    "DELETE FROM log WHERE idx >= ?", (truncate_from,)
                )
            self._connection.executemany(
                "INSERT OR REPLACE INTO log(idx, term, command) VALUES (?, ?, ?)",
                rows,
            )

    # 8. Define a supporting implementation
    def save_snapshot(
        self,
        last_included_index: int,
        last_included_term: int,
        data: bytes,
    ) -> None:
        """Persist snapshot."""
        # 0. Update or initialize state
        encrypted_data = encrypt_bytes(
            self._key, data, aad=b"raft-snapshot"
        )
        # 1. Use resources within a scoped context
        with self._lock, self._connection:
            self._connection.execute(
                "INSERT OR REPLACE INTO snapshot"
                "(id, last_included_index, last_included_term, data) "
                "VALUES (1, ?, ?, ?)",
                (last_included_index, last_included_term, encrypted_data),
            )
            self._connection.executemany(
                "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
                [
                    ("snapshot_index", _encode(last_included_index)),
                    ("snapshot_term", _encode(last_included_term)),
                ],
            )
            self._connection.execute(
                "DELETE FROM log WHERE idx <= ?", (last_included_index,)
            )

    # 9. Define a supporting implementation
    def load_snapshot(self) -> Optional[Tuple[int, int, bytes]]:
        """Load snapshot."""
        # 0. Use resources within a scoped context
        with self._lock:
            row = self._connection.execute(
                "SELECT last_included_index, last_included_term, data "
                "FROM snapshot WHERE id = 1"
            ).fetchone()
        # 1. Apply conditional handling
        if row is None:
            return None
        # 2. Update or initialize state
        stored = bytes(row["data"])
        # 3. Apply conditional handling
        if stored.startswith(BINARY_PREFIX):
            data = decrypt_bytes(self._key, stored, aad=b"raft-snapshot")
        else:
            # Legacy snapshots were stored as plaintext canonical JSON.
            data = stored
        # 4. Return the prepared result
        return (
            int(row["last_included_index"]),
            int(row["last_included_term"]),
            data,
        )
