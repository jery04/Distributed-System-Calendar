"""Encryption at rest for Raft storage, the Python outbox and local keys."""

import json  # Imports json for implementation support
import sqlite3  # Imports sqlite3 for implementation support
import stat  # Imports stat for implementation support

import pytest  # Imports pytest for implementation support

from client.outbox import Outbox  # Imports Outbox from client.outbox for implementation support
from server.ray_app.consensus.messages import LogEntry  # Imports LogEntry from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.storage import SQLiteStorage  # Imports SQLiteStorage from server.ray_app.consensus.storage for implementation support


def sample_command(msg_id="01J00000000000000000000001"):
    """Build a command carrying sensitive calendar content."""
    # 0. Return the prepared result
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
    # 0. Load required implementation dependencies
    from pkg.security import decrypt_bytes, encrypt_bytes, generate_key  # Imports decrypt_bytes, encrypt_bytes, generate_key from pkg.security for implementation support

    # 1. Update or initialize state
    key = generate_key()
    # 2. Update or initialize state
    first = encrypt_bytes(key, b"secreto", aad=b"test")
    # 3. Update or initialize state
    second = encrypt_bytes(key, b"secreto", aad=b"test")

    # 4. Validate the expected condition
    assert first != second
    # 5. Validate the expected condition
    assert b"secreto" not in first
    # 6. Validate the expected condition
    assert decrypt_bytes(key, first, aad=b"test") == b"secreto"
    # 7. Use resources within a scoped context
    with pytest.raises(ValueError):
        decrypt_bytes(key, first, aad=b"other")
    # 8. Use resources within a scoped context
    with pytest.raises(ValueError):
        decrypt_bytes(key, first[:-1] + bytes([first[-1] ^ 1]), aad=b"test")


def test_key_file_is_created_with_owner_only_permissions(tmp_path):
    """Auto-provisioned key files are 0600 and can be reloaded."""
    # 0. Load required implementation dependencies
    from pkg.security import load_or_create_key_file  # Imports load_or_create_key_file from pkg.security for implementation support

    # 1. Update or initialize state
    path = tmp_path / "data" / "db.key"
    # 2. Update or initialize state
    first = load_or_create_key_file(path)
    # 3. Update or initialize state
    second = load_or_create_key_file(path)

    # 4. Validate the expected condition
    assert first == second
    # 5. Validate the expected condition
    assert len(first) == 32
    # 6. Validate the expected condition
    assert stat.S_IMODE(path.stat().st_mode) & 0o077 == 0


def test_raft_storage_encrypts_log_and_snapshot_on_disk(tmp_path):
    """Raw SQLite files must not expose commands or snapshot contents."""
    # 0. Update or initialize state
    path = tmp_path / "n0.db"
    # 1. Update or initialize state
    command = sample_command()
    # 2. Update or initialize state
    snapshot = json.dumps({"events": {"alice:e1": {"title": "Secreto"}}}).encode()
    # 3. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        storage.save_log([LogEntry(index=1, term=1, command=command)])
        storage.save_snapshot(1, 1, snapshot)

    # 4. Update or initialize state
    key_file = path.with_name(path.name + ".key")
    # 5. Validate the expected condition
    assert key_file.exists()
    # 6. Validate the expected condition
    assert stat.S_IMODE(key_file.stat().st_mode) & 0o077 == 0
    # 7. Use resources within a scoped context
    with sqlite3.connect(path) as connection:
        log_rows = connection.execute("SELECT command FROM log").fetchall()
        snapshot_rows = connection.execute("SELECT data FROM snapshot").fetchall()
    # 8. Validate the expected condition
    assert log_rows == []
    # The snapshot's covered log row is compacted, but the snapshot blob stays.
    # 9. Update or initialize state
    raw_snapshot = bytes(snapshot_rows[0][0])
    # 10. Validate the expected condition
    assert b"Secreto" not in raw_snapshot


def test_raft_storage_encrypts_log_rows_without_compaction(tmp_path):
    """A log row itself is stored as an authenticated ciphertext."""
    # 0. Update or initialize state
    path = tmp_path / "n0.db"
    # 1. Update or initialize state
    command = sample_command()
    # 2. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        storage.save_log([LogEntry(index=1, term=1, command=command)])

    # 3. Use resources within a scoped context
    with sqlite3.connect(path) as connection:
        raw_command = connection.execute(
            "SELECT command FROM log"
        ).fetchone()[0]
    # 4. Validate the expected condition
    assert "Reunión" not in raw_command
    # 5. Validate the expected condition
    assert command["msg_id"] not in raw_command

    # 6. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        assert storage.load_log() == [
            LogEntry(index=1, term=1, command=command)
        ]


def test_raft_storage_reads_legacy_plaintext_and_rewrites_encrypted(tmp_path):
    """Existing unencrypted databases migrate transparently on first write."""
    # 0. Update or initialize state
    path = tmp_path / "legacy.db"
    # 1. Use resources within a scoped context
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
    # 2. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        stored = storage.load_log()
        assert stored[0].command["payload"]["title"] == "Reunión médica privada"
        storage.save_log(stored, replace=True)

    # 3. Use resources within a scoped context
    with sqlite3.connect(path) as connection:
        raw_command = connection.execute(
            "SELECT command FROM log"
        ).fetchone()[0]
    # 4. Validate the expected condition
    assert "Reunión" not in raw_command
    # 5. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        assert storage.load_log()[0].command["payload"]["title"] == (
            "Reunión médica privada"
        )


def test_raft_storage_rejects_tampered_ciphertext(tmp_path):
    """Modified ciphertext fails authentication instead of returning corrupted data."""
    # 0. Update or initialize state
    path = tmp_path / "n0.db"
    # 1. Update or initialize state
    command = sample_command()
    # 2. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        storage.save_log([LogEntry(index=1, term=1, command=command)])
    # 3. Use resources within a scoped context
    with sqlite3.connect(path) as connection:
        raw = connection.execute("SELECT command FROM log").fetchone()[0]
        connection.execute(
            "UPDATE log SET command=? WHERE idx=1",
            (raw[:-1] + ("A" if raw[-1] != "A" else "B"),),
        )

    # 4. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        with pytest.raises(ValueError):
            storage.load_log()


def test_outbox_encrypts_commands_events_and_errors_at_rest(tmp_path):
    """The outbox database hides all calendar payloads and error details."""
    # 0. Update or initialize state
    path = tmp_path / "outbox.db"
    # 1. Update or initialize state
    outbox = Outbox(str(path))
    # 2. Update or initialize state
    pending = sample_command()
    # 3. Execute the operation
    outbox.enqueue(pending)
    # 4. Use resources within a scoped context
    with pytest.raises(Exception):
        outbox.send_pending(
            lambda _command: {
                "code": 409,
                "result": {"reason": "secret-conflict-detail"},
            }
        )
    # 5. Update or initialize state
    event = {
        "uid": "alice:e1",
        "state": "CONFIRMED",
        "payload": {"title": "Evento confidencial"},
    }
    # 6. Execute the operation
    outbox.reconcile(
        [{"index": 1, "event": event, "attendance": {"alice": "ACCEPTED"}}],
        next_cursor=1,
    )
    # 7. Execute the operation
    outbox.close()

    # 8. Update or initialize state
    key_file = path.with_name(path.name + ".key")
    # 9. Validate the expected condition
    assert key_file.exists()
    # 10. Validate the expected condition
    assert stat.S_IMODE(key_file.stat().st_mode) & 0o077 == 0
    # 11. Use resources within a scoped context
    with sqlite3.connect(path) as connection:
        outbox_rows = connection.execute(
            "SELECT payload, last_error FROM outbox"
        ).fetchall()
        remote_rows = connection.execute(
            "SELECT event, attendance FROM remote_events"
        ).fetchall()
    # 12. Update or initialize state
    serialized = repr(outbox_rows + remote_rows)
    # 13. Validate the expected condition
    assert "Reunión médica privada" not in serialized
    # 14. Validate the expected condition
    assert "secret-conflict-detail" not in serialized
    # 15. Validate the expected condition
    assert "Evento confidencial" not in serialized

    # 16. Update or initialize state
    reopened = Outbox(str(path))
    # 17. Validate the expected condition
    assert reopened.pending() == []
    # 18. Validate the expected condition
    assert reopened.conflicts()[0]["error"]["command_error"]["result"][
        "reason"
    ] == "secret-conflict-detail"
    # 19. Validate the expected condition
    assert reopened.synced_snapshot()["events"]["alice:e1"]["payload"][
        "title"
    ] == "Evento confidencial"
    # 20. Execute the operation
    reopened.close()


def test_outbox_reads_legacy_plaintext_rows(tmp_path):
    """Existing unencrypted outboxes keep working and migrate on write."""
    # 0. Update or initialize state
    path = tmp_path / "legacy.db"
    # 1. Update or initialize state
    outbox = Outbox(str(path))
    # 2. Update or initialize state
    pending = sample_command()
    # 3. Execute the operation
    outbox.connection.execute(
        "INSERT INTO outbox(msg_id, uid, sequence, payload) VALUES (?, ?, ?, ?)",
        (
            pending["msg_id"],
            pending["uid"],
            pending["sequence"],
            json.dumps(pending, sort_keys=True),
        ),
    )
    # 4. Execute the operation
    outbox.connection.commit()
    # Reopen with a fresh key path to prove legacy plaintext is still readable.
    # 5. Execute the operation
    outbox.close()
    # 6. Update or initialize state
    key_file = path.with_name(path.name + ".key")
    # 7. Apply conditional handling
    if key_file.exists():
        key_file.unlink()

    # 8. Update or initialize state
    reopened = Outbox(str(path))
    # 9. Validate the expected condition
    assert reopened.pending()[0]["command"] == pending
    # 10. Execute the operation
    reopened.send_pending(lambda _command: {"code": 200})
    # 11. Execute the operation
    reopened.close()
    # 12. Use resources within a scoped context
    with sqlite3.connect(path) as connection:
        raw = connection.execute("SELECT payload FROM outbox").fetchone()[0]
    # 13. Validate the expected condition
    assert "Reunión médica privada" not in raw
