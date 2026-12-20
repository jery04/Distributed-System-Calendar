"""Encryption at rest for Raft storage, the Python outbox and local keys."""

import json
import sqlite3
import stat

import pytest

from client.outbox import Outbox
from server.ray_app.consensus.messages import LogEntry
from server.ray_app.consensus.storage import SQLiteStorage


def sample_command(msg_id="01J00000000000000000000001"):
    """Build a command carrying sensitive calendar content."""
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": msg_id,
        "type": "REQUEST",
        "uid": f"alice:{msg_id}",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-20T00:00:00Z",
        "payload": {"title": "Reunión médica privada"},
    }


def test_key_utility_encrypts_with_authenticated_random_nonces():
    """The ciphertext hides plaintext and rejects tampering."""
    from pkg.security import decrypt_bytes, encrypt_bytes, generate_key

    key = generate_key()
    first = encrypt_bytes(key, b"secreto", aad=b"test")
    second = encrypt_bytes(key, b"secreto", aad=b"test")

    assert first != second
    assert b"secreto" not in first
    assert decrypt_bytes(key, first, aad=b"test") == b"secreto"
    with pytest.raises(ValueError):
        decrypt_bytes(key, first, aad=b"other")
    with pytest.raises(ValueError):
        decrypt_bytes(key, first[:-1] + bytes([first[-1] ^ 1]), aad=b"test")


def test_key_file_is_created_with_owner_only_permissions(tmp_path):
    """Auto-provisioned key files are 0600 and can be reloaded."""
    from pkg.security import load_or_create_key_file

    path = tmp_path / "data" / "db.key"
    first = load_or_create_key_file(path)
    second = load_or_create_key_file(path)

    assert first == second
    assert len(first) == 32
    assert stat.S_IMODE(path.stat().st_mode) & 0o077 == 0


def test_raft_storage_encrypts_log_and_snapshot_on_disk(tmp_path):
    """Raw SQLite files must not expose commands or snapshot contents."""
    path = tmp_path / "n0.db"
    command = sample_command()
    snapshot = json.dumps({"events": {"alice:e1": {"title": "Secreto"}}}).encode()
    with SQLiteStorage(path) as storage:
        storage.save_log([LogEntry(index=1, term=1, command=command)])
        storage.save_snapshot(1, 1, snapshot)

    key_file = path.with_name(path.name + ".key")
    assert key_file.exists()
    assert stat.S_IMODE(key_file.stat().st_mode) & 0o077 == 0
    with sqlite3.connect(path) as connection:
        log_rows = connection.execute("SELECT command FROM log").fetchall()
        snapshot_rows = connection.execute("SELECT data FROM snapshot").fetchall()
    assert log_rows == []
    # The snapshot's covered log row is compacted, but the snapshot blob stays.
    raw_snapshot = bytes(snapshot_rows[0][0])
    assert b"Secreto" not in raw_snapshot


def test_raft_storage_encrypts_log_rows_without_compaction(tmp_path):
    """A log row itself is stored as an authenticated ciphertext."""
    path = tmp_path / "n0.db"
    command = sample_command()
    with SQLiteStorage(path) as storage:
        storage.save_log([LogEntry(index=1, term=1, command=command)])

    with sqlite3.connect(path) as connection:
        raw_command = connection.execute(
            "SELECT command FROM log"
        ).fetchone()[0]
    assert "Reunión" not in raw_command
    assert command["msg_id"] not in raw_command

    with SQLiteStorage(path) as storage:
        assert storage.load_log() == [
            LogEntry(index=1, term=1, command=command)
        ]


def test_raft_storage_reads_legacy_plaintext_and_rewrites_encrypted(tmp_path):
    """Existing unencrypted databases migrate transparently on first write."""
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE log (
                idx INTEGER PRIMARY KEY,
                term INTEGER NOT NULL,
                command TEXT NOT NULL
            );
            """
        )
        connection.execute(
            "INSERT INTO log(idx, term, command) VALUES (1, 1, ?)",
            (json.dumps(sample_command(), sort_keys=True),),
        )
    with SQLiteStorage(path) as storage:
        stored = storage.load_log()
        assert stored[0].command["payload"]["title"] == "Reunión médica privada"
        storage.save_log(stored, replace=True)

    with sqlite3.connect(path) as connection:
        raw_command = connection.execute(
            "SELECT command FROM log"
        ).fetchone()[0]
    assert "Reunión" not in raw_command
    with SQLiteStorage(path) as storage:
        assert storage.load_log()[0].command["payload"]["title"] == (
            "Reunión médica privada"
        )


def test_raft_storage_rejects_tampered_ciphertext(tmp_path):
    """Modified ciphertext fails authentication instead of returning corrupted data."""
    path = tmp_path / "n0.db"
    command = sample_command()
    with SQLiteStorage(path) as storage:
        storage.save_log([LogEntry(index=1, term=1, command=command)])
    with sqlite3.connect(path) as connection:
        raw = connection.execute("SELECT command FROM log").fetchone()[0]
        connection.execute(
            "UPDATE log SET command=? WHERE idx=1",
            (raw[:-1] + ("A" if raw[-1] != "A" else "B"),),
        )

    with SQLiteStorage(path) as storage:
        with pytest.raises(ValueError):
            storage.load_log()


def test_outbox_encrypts_commands_events_and_errors_at_rest(tmp_path):
    """The outbox database hides all calendar payloads and error details."""
    path = tmp_path / "outbox.db"
    outbox = Outbox(str(path))
    pending = sample_command()
    outbox.enqueue(pending)
    with pytest.raises(Exception):
        outbox.send_pending(
            lambda _command: {
                "code": 409,
                "result": {"reason": "secret-conflict-detail"},
            }
        )
    event = {
        "uid": "alice:e1",
        "state": "CONFIRMED",
        "payload": {"title": "Evento confidencial"},
    }
    outbox.reconcile(
        [{"index": 1, "event": event, "attendance": {"alice": "ACCEPTED"}}],
        next_cursor=1,
    )
    outbox.close()

    key_file = path.with_name(path.name + ".key")
    assert key_file.exists()
    assert stat.S_IMODE(key_file.stat().st_mode) & 0o077 == 0
    with sqlite3.connect(path) as connection:
        outbox_rows = connection.execute(
            "SELECT payload, last_error FROM outbox"
        ).fetchall()
        remote_rows = connection.execute(
            "SELECT event, attendance FROM remote_events"
        ).fetchall()
    serialized = repr(outbox_rows + remote_rows)
    assert "Reunión médica privada" not in serialized
    assert "secret-conflict-detail" not in serialized
    assert "Evento confidencial" not in serialized

    reopened = Outbox(str(path))
    assert reopened.pending() == []
    assert reopened.conflicts()[0]["error"]["command_error"]["result"][
        "reason"
    ] == "secret-conflict-detail"
    assert reopened.synced_snapshot()["events"]["alice:e1"]["payload"][
        "title"
    ] == "Evento confidencial"
    reopened.close()


def test_outbox_reads_legacy_plaintext_rows(tmp_path):
    """Existing unencrypted outboxes keep working and migrate on write."""
    path = tmp_path / "legacy.db"
    outbox = Outbox(str(path))
    pending = sample_command()
    outbox.connection.execute(
        "INSERT INTO outbox(msg_id, uid, sequence, payload) VALUES (?, ?, ?, ?)",
        (
            pending["msg_id"],
            pending["uid"],
            pending["sequence"],
            json.dumps(pending, sort_keys=True),
        ),
    )
    outbox.connection.commit()
    # Reopen with a fresh key path to prove legacy plaintext is still readable.
    outbox.close()
    key_file = path.with_name(path.name + ".key")
    if key_file.exists():
        key_file.unlink()

    reopened = Outbox(str(path))
    assert reopened.pending()[0]["command"] == pending
    reopened.send_pending(lambda _command: {"code": 200})
    reopened.close()
    with sqlite3.connect(path) as connection:
        raw = connection.execute("SELECT payload FROM outbox").fetchone()[0]
    assert "Reunión médica privada" not in raw
