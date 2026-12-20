"""SQLite persistence for Raft term, vote and log."""

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Protocol, Tuple

from pkg.security import (
    BINARY_PREFIX,
    decrypt_bytes,
    decrypt_text,
    encrypt_bytes,
    encrypt_text,
    key_from_environment,
    load_or_create_key_file,
)

from .messages import LogEntry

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
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=True,
        separators=(",", ":"),
    )


class Storage(Protocol):
    """Minimal persistence interface used by :class:`RaftNode`."""

    def load_meta(self) -> Dict[str, Any]:
        """Return the stored meta keys, or an empty dict on a fresh database."""

    def save_meta(
        self,
        current_term: int,
        voted_for: Optional[str],
        snapshot_index: int = 0,
        snapshot_term: int = 0,
    ) -> None:
        """Persist the durable election state and snapshot base atomically."""

    def load_log(self) -> List[LogEntry]:
        """Return the stored entries ordered by index."""

    def save_log(
        self,
        entries: Iterable[LogEntry],
        replace: bool = False,
        truncate_from: Optional[int] = None,
    ) -> None:
        """Persist changed entries atomically, optionally replacing a suffix."""

    def save_snapshot(
        self,
        last_included_index: int,
        last_included_term: int,
        data: bytes,
    ) -> None:
        """Persist a snapshot and drop the compacted log prefix atomically."""

    def load_snapshot(self) -> Optional[Tuple[int, int, bytes]]:
        """Return ``(index, term, data)`` or ``None`` when no snapshot exists."""


class SQLiteStorage:
    """Local durable storage for one Raft replica."""

    def __init__(
        self,
        path: Path,
        encryption_key: Optional[bytes] = None,
        key_file: Optional[Path] = None,
    ) -> None:
        """Initialize the instance and its required state."""
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if encryption_key is None:
            encryption_key = key_from_environment()
        if encryption_key is None:
            encryption_key = load_or_create_key_file(
                key_file or Path(str(self.path) + ".key")
            )
        if not isinstance(encryption_key, (bytes, bytearray)) or len(
            encryption_key
        ) != 32:
            raise ValueError("raft: storage encryption key must be 32 bytes")
        self._key = bytes(encryption_key)
        self._lock = threading.RLock()
        self._connection = sqlite3.connect(str(self.path), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        with self._lock:
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA synchronous=FULL")
            self._connection.execute("PRAGMA secure_delete=ON")
            self._connection.executescript(_SCHEMA)
            self._connection.commit()

    def __enter__(self) -> "SQLiteStorage":
        """Return this instance for use as a context manager."""
        return self

    def __exit__(self, *exc_info: Any) -> None:
        """Release this instance?s resources when leaving a context manager."""
        self.close()

    def close(self) -> None:
        """Close the resources owned by this instance."""
        with self._lock:
            self._connection.close()

    def load_meta(self) -> Dict[str, Any]:
        """Load meta."""
        with self._lock:
            rows = self._connection.execute(
                "SELECT key, value FROM meta"
            ).fetchall()
        return {row["key"]: json.loads(row["value"]) for row in rows}

    def save_meta(
        self,
        current_term: int,
        voted_for: Optional[str],
        snapshot_index: int = 0,
        snapshot_term: int = 0,
    ) -> None:
        """Persist meta."""
        values = {
            "current_term": current_term,
            "voted_for": voted_for,
            "snapshot_index": snapshot_index,
            "snapshot_term": snapshot_term,
        }
        with self._lock, self._connection:
            self._connection.executemany(
                "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
                [(key, _encode(value)) for key, value in values.items()],
            )

    def load_log(self) -> List[LogEntry]:
        """Load log."""
        with self._lock:
            rows = self._connection.execute(
                "SELECT idx, term, command FROM log ORDER BY idx"
            ).fetchall()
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

    def save_log(
        self,
        entries: Iterable[LogEntry],
        replace: bool = False,
        truncate_from: Optional[int] = None,
    ) -> None:
        """Persist log."""
        if replace and truncate_from is not None:
            raise ValueError("raft: cannot replace and truncate the log together")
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

    def save_snapshot(
        self,
        last_included_index: int,
        last_included_term: int,
        data: bytes,
    ) -> None:
        """Persist snapshot."""
        encrypted_data = encrypt_bytes(
            self._key, data, aad=b"raft-snapshot"
        )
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

    def load_snapshot(self) -> Optional[Tuple[int, int, bytes]]:
        """Load snapshot."""
        with self._lock:
            row = self._connection.execute(
                "SELECT last_included_index, last_included_term, data "
                "FROM snapshot WHERE id = 1"
            ).fetchone()
        if row is None:
            return None
        stored = bytes(row["data"])
        if stored.startswith(BINARY_PREFIX):
            data = decrypt_bytes(self._key, stored, aad=b"raft-snapshot")
        else:
            # Legacy snapshots were stored as plaintext canonical JSON.
            data = stored
        return (
            int(row["last_included_index"]),
            int(row["last_included_term"]),
            data,
        )
