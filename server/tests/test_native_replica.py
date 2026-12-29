"""Tests for the native replica process and its HTTP surface."""
import http.client  # Imports http.client for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import signal  # Imports signal for implementation support
import socket  # Imports socket for implementation support
import sqlite3  # Imports sqlite3 for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import httpx  # Imports httpx for implementation support
import pytest  # Imports pytest for implementation support
from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

from server.native.config import build_config, config_from_args  # Imports build_config, config_from_args from server.native.config for implementation support
from server.native.lock import DatabaseLock, DatabaseLockError  # Imports DatabaseLock, DatabaseLockError from server.native.lock for implementation support
from server.native.auth import INTERNAL_TOKEN_HEADER, InternalAuth  # Imports INTERNAL_TOKEN_HEADER, InternalAuth from server.native.auth for implementation support
from server.native.replica import ReplicaRuntime, create_replica_app  # Imports ReplicaRuntime, create_replica_app from server.native.replica for implementation support
from server.native.transport import NativeTransport  # Imports NativeTransport from server.native.transport for implementation support
from server.ray_app.consensus.codec import decode, encode  # Imports decode, encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.messages import PreVote, PreVoteResponse  # Imports PreVote, PreVoteResponse from server.ray_app.consensus.messages for implementation support
from server.ray_app.raft_actor import RaftReplica  # Imports RaftReplica from server.ray_app.raft_actor for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]


class FakeReplica:
    """Minimal replica used to exercise the tick loop."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize the instance and its required state."""
        # 0. Update or initialize state
        self.ticks = 0
        # 1. Update or initialize state
        self.ticked = threading.Event()
        # 2. Update or initialize state
        self.closed = False

    # 1. Define a supporting implementation
    def tick(self):
        """Advance the replica timer."""
        # 0. Apply an in-place state update
        self.ticks += 1
        # 1. Execute the operation
        self.ticked.set()

    # 2. Define a supporting implementation
    def close(self):
        """Close the fake replica."""
        # 0. Update or initialize state
        self.closed = True


class WaitableReplica:
    """Minimal replica that advances its applied index on a proposal."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Describe what __init__ function does.
        """
        # 0. Update or initialize state
        self.last_applied = 0
        # 1. Update or initialize state
        self.status_checked = threading.Event()

    # 1. Define a supporting implementation
    def status(self):
        """Describe what status function does.
        """
        # 0. Execute the operation
        self.status_checked.set()
        # 1. Return the prepared result
        return {"last_applied": self.last_applied}

    # 2. Define a supporting implementation
    def sync(self, since, limit, user_id, include_snapshot):
        """Describe what sync function does.
        """
        # 0. Return the prepared result
        return {
            "entries": [],
            "next": self.last_applied,
            "as_of": self.last_applied,
        }

    # 3. Define a supporting implementation
    def propose(self, command):
        """Describe what propose function does.
        """
        # 0. Apply an in-place state update
        self.last_applied += 1
        # 1. Return the prepared result
        return {"code": 200, "command": command}

    # 4. Define a supporting implementation
    def close(self):
        """Describe what close function does.
        """
        # 0. Complete the branch without additional work
        pass


def free_port():
    """Return a currently available localhost TCP port."""
    # 0. Use resources within a scoped context
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def process_environment(data_dir, port):
    """Build the environment for one native replica process."""
    # 0. Update or initialize state
    environment = os.environ.copy()
    # 1. Execute the operation
    environment.update(
        {
            "PYTHONUNBUFFERED": "1",
            "SDCAL_REPLICA_ID": "n0",
            "SDCAL_REPLICA_DATA_DIR": str(data_dir),
            "SDCAL_REPLICA_HOST": "127.0.0.1",
            "SDCAL_REPLICA_PORT": str(port),
            "SDCAL_REPLICA_TICK_INTERVAL": "0.01",
            "SDCAL_INTERNAL_TOKEN": "test-replica-internal-token-that-is-long",
        }
    )
    # 2. Return the prepared result
    return environment


def wait_for_health(process, port, timeout=30.0):
    """Wait until the replica process answers its health endpoint."""
    # 0. Update or initialize state
    deadline = time.monotonic() + timeout
    # 1. Update or initialize state
    url = f"http://127.0.0.1:{port}/health"
    # 2. Repeat while the condition holds
    while time.monotonic() < deadline:
        if process.poll() is not None:
            pytest.fail(
                f"replica process exited early with {process.returncode}: "
                f"{process.stderr.read() if process.stderr else ''}"
            )
        try:
            response = httpx.get(url, timeout=0.5)
        except httpx.HTTPError:
            time.sleep(0.05)
            continue
        if response.status_code == 200:
            return
        time.sleep(0.05)
    # 3. Execute the operation
    pytest.fail(f"replica process did not become healthy on port {port}")


def test_config_reads_environment_and_keeps_n_database_name(
    monkeypatch, tmp_path
):
    """Verify that environment configuration maps the replica to n*.db."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n3")
    # 1. Execute the operation
    monkeypatch.setenv(
        "SDCAL_REPLICA_PEERS",
        json.dumps({"n0": "http://127.0.0.1:8090", "n3": "http://self:8093"}),
    )
    # 2. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_DATA_DIR", str(tmp_path))
    # 3. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_HOST", "127.0.0.1")
    # 4. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_PORT", "8093")
    # 5. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_TICK_INTERVAL", "0.02")
    # 6. Update or initialize state
    args = SimpleNamespace(
        replica_id=None,
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )

    # 7. Update or initialize state
    config = config_from_args(args)

    # 8. Validate the expected condition
    assert config.replica_id == "n3"
    # 9. Validate the expected condition
    assert config.db_path == tmp_path / "n3.db"
    # 10. Validate the expected condition
    assert config.lock_path == tmp_path / "n3.db.lock"
    # 11. Validate the expected condition
    assert config.host == "127.0.0.1"
    # 12. Validate the expected condition
    assert config.port == 8093
    # 13. Validate the expected condition
    assert config.tick_interval == 0.02
    # 14. Validate the expected condition
    assert config.peers == {"n0": "http://127.0.0.1:8090"}


def test_cli_values_override_environment(monkeypatch, tmp_path):
    """Verify that explicit CLI values take precedence over environment values."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n0")
    # 1. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_DATA_DIR", str(tmp_path / "environment"))
    # 2. Update or initialize state
    args = SimpleNamespace(
        replica_id="n2",
        peers=json.dumps({"n1": "http://127.0.0.1:8091"}),
        data_dir=str(tmp_path / "cli"),
        host="127.0.0.1",
        port=9002,
        tick_interval=0.25,
    )

    # 3. Update or initialize state
    config = config_from_args(args)

    # 4. Validate the expected condition
    assert config.replica_id == "n2"
    # 5. Validate the expected condition
    assert config.db_path == (tmp_path / "cli").resolve() / "n2.db"
    # 6. Validate the expected condition
    assert config.peers == {"n1": "http://127.0.0.1:8091"}
    # 7. Validate the expected condition
    assert config.port == 9002
    # 8. Validate the expected condition
    assert config.tick_interval == 0.25


def test_config_reads_raft_tunables_from_environment(monkeypatch, tmp_path):
    """Verify the election, heartbeat and snapshot settings are configurable."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n0")
    # 1. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_DATA_DIR", str(tmp_path))
    # 2. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_ELECTION_TIMEOUT_LOW", "0.6")
    # 3. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_ELECTION_TIMEOUT_HIGH", "1.8")
    # 4. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_HEARTBEAT_INTERVAL", "0.04")
    # 5. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICA_SNAPSHOT_THRESHOLD", "25")
    # 6. Update or initialize state
    args = SimpleNamespace(
        replica_id=None,
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
        election_timeout_low=None,
        election_timeout_high=None,
        heartbeat_interval=None,
        snapshot_threshold=None,
    )

    # 7. Update or initialize state
    config = config_from_args(args)

    # 8. Validate the expected condition
    assert config.election_timeout_low == 0.6
    # 9. Validate the expected condition
    assert config.election_timeout_high == 1.8
    # 10. Validate the expected condition
    assert config.heartbeat_interval == 0.04
    # 11. Validate the expected condition
    assert config.snapshot_threshold == 25


def test_config_defaults_preserve_production_timings(tmp_path):
    """Verify that omitted tunables keep the documented production values."""
    # 0. Update or initialize state
    config = build_config(
        replica_id="n0",
        peers={},
        data_dir=str(tmp_path),
        host="127.0.0.1",
        port=8090,
        tick_interval=0.05,
    )

    # 1. Validate the expected condition
    assert config.election_timeout_low == 0.5
    # 2. Validate the expected condition
    assert config.election_timeout_high == 1.5
    # 3. Validate the expected condition
    assert config.heartbeat_interval == 0.05
    # 4. Validate the expected condition
    assert config.snapshot_threshold == 1000


@pytest.mark.parametrize(
    "overrides,match",
    [
        (
            {"election_timeout_low": 2.0, "election_timeout_high": 1.0},
            "high must be >= low",
        ),
        ({"heartbeat_interval": 0.0}, "heartbeat interval"),
        ({"snapshot_threshold": 0}, "snapshot threshold"),
    ],
)
def test_config_rejects_invalid_raft_tunables(tmp_path, overrides, match):
    """Verify that invalid election, heartbeat and snapshot settings fail."""
    # 0. Update or initialize state
    settings = {
        "replica_id": "n0",
        "peers": {},
        "data_dir": str(tmp_path),
        "host": "127.0.0.1",
        "port": 8090,
        "tick_interval": 0.05,
    }
    # 1. Execute the operation
    settings.update(overrides)

    # 2. Use resources within a scoped context
    with pytest.raises(ValueError, match=match):
        build_config(**settings)


def test_replica_id_cannot_escape_the_data_directory(tmp_path):
    """Verify that replica IDs are restricted to the stable n<number> format."""
    # 0. Use resources within a scoped context
    with pytest.raises(ValueError, match="replica id"):
        build_config(
            replica_id="../../n0",
            peers={},
            data_dir=str(tmp_path),
            host="127.0.0.1",
            port=8090,
            tick_interval=0.05,
        )


def test_database_lock_is_exclusive_and_can_be_reacquired(tmp_path):
    """Verify that a second writer is rejected and the lock is reusable."""
    # 0. Update or initialize state
    path = tmp_path / "n0.db.lock"
    # 1. Update or initialize state
    first = DatabaseLock(path)
    # 2. Execute the operation
    first.acquire()
    # 3. Handle guarded operations and failures
    try:
        with pytest.raises(DatabaseLockError, match="locked"):
            DatabaseLock(path).acquire()
    finally:
        first.release()

    # 4. Use resources within a scoped context
    with DatabaseLock(path):
        pass


def test_runtime_runs_ticks_on_a_background_thread():
    """Verify that the runtime ticks the replica until it is closed."""
    # 0. Update or initialize state
    replica = FakeReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(
        replica,
        replica_id="n0",
        tick_interval=0.01,
    )

    # 2. Execute the operation
    runtime.start()
    # 3. Handle guarded operations and failures
    try:
        assert replica.ticked.wait(timeout=1.0)
    finally:
        runtime.close()

    # 4. Validate the expected condition
    assert replica.closed is True
    # 5. Validate the expected condition
    assert replica.ticks >= 1


def test_incremental_sync_wait_wakes_when_replica_applies_entry():
    """Verify Raft index notifications release waiting sync requests."""
    # 0. Update or initialize state
    replica = WaitableReplica()
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=60.0)
    # 2. Execute the operation
    replica.status_checked.clear()
    # 3. Update or initialize state
    responses = []
    # 4. Update or initialize state
    request_started = threading.Event()

    # 5. Define a supporting implementation
    def wait_for_sync():
        """Describe what wait_for_sync function does.
        """
        # 0. Execute the operation
        request_started.set()
        # 1. Execute the operation
        responses.append(
            runtime.sync(
                since=0,
                user_id="bob",
                include_snapshot=False,
                wait_timeout=1.0,
            )
        )

    # 6. Update or initialize state
    thread = threading.Thread(target=wait_for_sync)
    # 7. Execute the operation
    thread.start()
    # 8. Validate the expected condition
    assert request_started.wait(timeout=1)
    # 9. Validate the expected condition
    assert replica.status_checked.wait(timeout=1)
    # 10. Execute the operation
    runtime.propose({"type": "SHARE_CALENDAR"})
    # 11. Execute the operation
    thread.join(timeout=1.0)
    # 12. Execute the operation
    runtime.close()

    # 13. Validate the expected condition
    assert not thread.is_alive()
    # 14. Validate the expected condition
    assert responses[0]["as_of"] == 1


def test_message_endpoint_round_trips_a_raft_rpc(tmp_path):
    """Verify that the message endpoint decodes requests and encodes replies."""
    # 0. Update or initialize state
    replica = RaftReplica(
        "n0",
        [],
        str(tmp_path / "n0.db"),
        transport=NativeTransport({}),
        election_timeout=(60.0, 60.0),
    )
    # 1. Update or initialize state
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.01)

    # 2. Use resources within a scoped context
    with TestClient(
        create_replica_app(runtime, internal_auth=InternalAuth.dev())
    ) as client:
        assert client.get("/health").json() == {
            "status": "ok",
            "replica_id": "n0",
        }
        status = client.get("/status").json()
        assert status["node_id"] == "n0"
        assert "ray_node_id" not in status

        response = client.post(
            "/message",
            content=encode(PreVote(1, "n1", 0, 0)),
            headers={"content-type": "application/octet-stream"},
        )
        assert response.status_code == 200
        assert decode(response.content) == PreVoteResponse(0, True)

        invalid = client.post(
            "/message",
            content=b"not a raft message",
            headers={"content-type": "application/octet-stream"},
        )
        assert invalid.status_code == 400
        assert "JSON" in invalid.json()["detail"]["reason"]


def test_native_replica_shutdown_is_bounded_with_idle_keepalive_client(tmp_path):
    """Verify idle keep-alive clients cannot block a replica restart."""
    # 0. Update or initialize state
    port = free_port()
    # 1. Update or initialize state
    process = subprocess.Popen(
        [sys.executable, "-m", "server.cmd.sdcal_replica"],
        cwd=REPO_ROOT,
        env=process_environment(tmp_path, port),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    # 2. Update or initialize state
    connection = None
    # 3. Handle guarded operations and failures
    try:
        wait_for_health(process, port)
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2.0)
        connection.request(
            "GET", "/health", headers={"Connection": "keep-alive"}
        )
        response = connection.getresponse()
        assert response.status == 200
        response.read()
        # Leave the keep-alive connection open while requesting shutdown.
        started = time.monotonic()
        process.terminate()
        stdout, stderr = process.communicate(timeout=10)
        elapsed = time.monotonic() - started
        assert elapsed < 8.0
        assert process.returncode in (0, -signal.SIGTERM), (
            f"stdout={stdout}\nstderr={stderr}"
        )
        assert "Application shutdown complete" in stdout + stderr
    finally:
        if connection is not None:
            connection.close()
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def test_native_replica_process_is_exclusive_and_stops_cleanly(tmp_path):
    """Verify health, status, schema, second-writer refusal and lock release."""
    # 0. Update or initialize state
    port = free_port()
    # 1. Update or initialize state
    process = subprocess.Popen(
        [sys.executable, "-m", "server.cmd.sdcal_replica"],
        cwd=REPO_ROOT,
        env=process_environment(tmp_path, port),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    # 2. Handle guarded operations and failures
    try:
        wait_for_health(process, port)
        health = httpx.get(f"http://127.0.0.1:{port}/health", timeout=2.0)
        assert health.json() == {"status": "ok", "replica_id": "n0"}

        status = httpx.get(
            f"http://127.0.0.1:{port}/status",
            headers={
                INTERNAL_TOKEN_HEADER: (
                    "test-replica-internal-token-that-is-long"
                )
            },
            timeout=2.0,
        ).json()
        assert status["node_id"] == "n0"
        assert "ray_node_id" not in status

        database = tmp_path / "n0.db"
        assert database.exists()
        with sqlite3.connect(database) as connection:
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        assert {"meta", "log", "snapshot"} <= tables

        second_port = free_port()
        second = subprocess.run(
            [sys.executable, "-m", "server.cmd.sdcal_replica"],
            cwd=REPO_ROOT,
            env=process_environment(tmp_path, second_port),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert second.returncode == 2
        assert "locked" in (second.stderr + second.stdout).lower()
    finally:
        if process.poll() is None:
            process.terminate()
        stdout, stderr = process.communicate(timeout=15)

    # 3. Validate the expected condition
    assert process.returncode in (0, -signal.SIGTERM), (
        f"stdout={stdout}\nstderr={stderr}"
    )
    # 4. Validate the expected condition
    assert "Application shutdown complete" in stdout + stderr
    # 5. Use resources within a scoped context
    with sqlite3.connect(tmp_path / "n0.db") as connection:
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    # 6. Use resources within a scoped context
    with DatabaseLock(tmp_path / "n0.db.lock"):
        pass
