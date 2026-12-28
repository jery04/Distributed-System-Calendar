"""Tests for the native replica process and its HTTP surface."""
import http.client
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from server.native.config import build_config, config_from_args
from server.native.lock import DatabaseLock, DatabaseLockError
from server.native.auth import INTERNAL_TOKEN_HEADER, InternalAuth
from server.native.replica import ReplicaRuntime, create_replica_app
from server.native.transport import NativeTransport
from server.ray_app.consensus.codec import decode, encode
from server.ray_app.consensus.messages import PreVote, PreVoteResponse
from server.ray_app.raft_actor import RaftReplica

REPO_ROOT = Path(__file__).resolve().parents[2]


class FakeReplica:
    """Minimal replica used to exercise the tick loop."""

    def __init__(self):
        """Initialize the instance and its required state."""
        self.ticks = 0
        self.ticked = threading.Event()
        self.closed = False

    def tick(self):
        """Advance the replica timer."""
        self.ticks += 1
        self.ticked.set()

    def close(self):
        """Close the fake replica."""
        self.closed = True


class WaitableReplica:
    """Minimal replica that advances its applied index on a proposal."""

    def __init__(self):
        self.last_applied = 0
        self.status_checked = threading.Event()

    def status(self):
        self.status_checked.set()
        return {"last_applied": self.last_applied}

    def sync(self, since, limit, user_id, include_snapshot):
        return {
            "entries": [],
            "next": self.last_applied,
            "as_of": self.last_applied,
        }

    def propose(self, command):
        self.last_applied += 1
        return {"code": 200, "command": command}

    def close(self):
        pass


def free_port():
    """Return a currently available localhost TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def process_environment(data_dir, port):
    """Build the environment for one native replica process."""
    environment = os.environ.copy()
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
    return environment


def wait_for_health(process, port, timeout=30.0):
    """Wait until the replica process answers its health endpoint."""
    deadline = time.monotonic() + timeout
    url = f"http://127.0.0.1:{port}/health"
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
    pytest.fail(f"replica process did not become healthy on port {port}")


def test_config_reads_environment_and_keeps_n_database_name(
    monkeypatch, tmp_path
):
    """Verify that environment configuration maps the replica to n*.db."""
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n3")
    monkeypatch.setenv(
        "SDCAL_REPLICA_PEERS",
        json.dumps({"n0": "http://127.0.0.1:8090", "n3": "http://self:8093"}),
    )
    monkeypatch.setenv("SDCAL_REPLICA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SDCAL_REPLICA_HOST", "127.0.0.1")
    monkeypatch.setenv("SDCAL_REPLICA_PORT", "8093")
    monkeypatch.setenv("SDCAL_REPLICA_TICK_INTERVAL", "0.02")
    args = SimpleNamespace(
        replica_id=None,
        peers=None,
        data_dir=None,
        host=None,
        port=None,
        tick_interval=None,
    )

    config = config_from_args(args)

    assert config.replica_id == "n3"
    assert config.db_path == tmp_path / "n3.db"
    assert config.lock_path == tmp_path / "n3.db.lock"
    assert config.host == "127.0.0.1"
    assert config.port == 8093
    assert config.tick_interval == 0.02
    assert config.peers == {"n0": "http://127.0.0.1:8090"}


def test_cli_values_override_environment(monkeypatch, tmp_path):
    """Verify that explicit CLI values take precedence over environment values."""
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n0")
    monkeypatch.setenv("SDCAL_REPLICA_DATA_DIR", str(tmp_path / "environment"))
    args = SimpleNamespace(
        replica_id="n2",
        peers=json.dumps({"n1": "http://127.0.0.1:8091"}),
        data_dir=str(tmp_path / "cli"),
        host="127.0.0.1",
        port=9002,
        tick_interval=0.25,
    )

    config = config_from_args(args)

    assert config.replica_id == "n2"
    assert config.db_path == (tmp_path / "cli").resolve() / "n2.db"
    assert config.peers == {"n1": "http://127.0.0.1:8091"}
    assert config.port == 9002
    assert config.tick_interval == 0.25


def test_config_reads_raft_tunables_from_environment(monkeypatch, tmp_path):
    """Verify the election, heartbeat and snapshot settings are configurable."""
    monkeypatch.setenv("SDCAL_REPLICA_ID", "n0")
    monkeypatch.setenv("SDCAL_REPLICA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SDCAL_REPLICA_ELECTION_TIMEOUT_LOW", "0.6")
    monkeypatch.setenv("SDCAL_REPLICA_ELECTION_TIMEOUT_HIGH", "1.8")
    monkeypatch.setenv("SDCAL_REPLICA_HEARTBEAT_INTERVAL", "0.04")
    monkeypatch.setenv("SDCAL_REPLICA_SNAPSHOT_THRESHOLD", "25")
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

    config = config_from_args(args)

    assert config.election_timeout_low == 0.6
    assert config.election_timeout_high == 1.8
    assert config.heartbeat_interval == 0.04
    assert config.snapshot_threshold == 25


def test_config_defaults_preserve_production_timings(tmp_path):
    """Verify that omitted tunables keep the documented production values."""
    config = build_config(
        replica_id="n0",
        peers={},
        data_dir=str(tmp_path),
        host="127.0.0.1",
        port=8090,
        tick_interval=0.05,
    )

    assert config.election_timeout_low == 0.5
    assert config.election_timeout_high == 1.5
    assert config.heartbeat_interval == 0.05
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
    settings = {
        "replica_id": "n0",
        "peers": {},
        "data_dir": str(tmp_path),
        "host": "127.0.0.1",
        "port": 8090,
        "tick_interval": 0.05,
    }
    settings.update(overrides)

    with pytest.raises(ValueError, match=match):
        build_config(**settings)


def test_replica_id_cannot_escape_the_data_directory(tmp_path):
    """Verify that replica IDs are restricted to the stable n<number> format."""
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
    path = tmp_path / "n0.db.lock"
    first = DatabaseLock(path)
    first.acquire()
    try:
        with pytest.raises(DatabaseLockError, match="locked"):
            DatabaseLock(path).acquire()
    finally:
        first.release()

    with DatabaseLock(path):
        pass


def test_runtime_runs_ticks_on_a_background_thread():
    """Verify that the runtime ticks the replica until it is closed."""
    replica = FakeReplica()
    runtime = ReplicaRuntime(
        replica,
        replica_id="n0",
        tick_interval=0.01,
    )

    runtime.start()
    try:
        assert replica.ticked.wait(timeout=1.0)
    finally:
        runtime.close()

    assert replica.closed is True
    assert replica.ticks >= 1


def test_incremental_sync_wait_wakes_when_replica_applies_entry():
    """Verify Raft index notifications release waiting sync requests."""
    replica = WaitableReplica()
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=60.0)
    replica.status_checked.clear()
    responses = []
    request_started = threading.Event()

    def wait_for_sync():
        request_started.set()
        responses.append(
            runtime.sync(
                since=0,
                user_id="bob",
                include_snapshot=False,
                wait_timeout=1.0,
            )
        )

    thread = threading.Thread(target=wait_for_sync)
    thread.start()
    assert request_started.wait(timeout=1)
    assert replica.status_checked.wait(timeout=1)
    runtime.propose({"type": "SHARE_CALENDAR"})
    thread.join(timeout=1.0)
    runtime.close()

    assert not thread.is_alive()
    assert responses[0]["as_of"] == 1


def test_message_endpoint_round_trips_a_raft_rpc(tmp_path):
    """Verify that the message endpoint decodes requests and encodes replies."""
    replica = RaftReplica(
        "n0",
        [],
        str(tmp_path / "n0.db"),
        transport=NativeTransport({}),
        election_timeout=(60.0, 60.0),
    )
    runtime = ReplicaRuntime(replica, replica_id="n0", tick_interval=0.01)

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
    port = free_port()
    process = subprocess.Popen(
        [sys.executable, "-m", "server.cmd.sdcal_replica"],
        cwd=REPO_ROOT,
        env=process_environment(tmp_path, port),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    connection = None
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
    port = free_port()
    process = subprocess.Popen(
        [sys.executable, "-m", "server.cmd.sdcal_replica"],
        cwd=REPO_ROOT,
        env=process_environment(tmp_path, port),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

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

    assert process.returncode in (0, -signal.SIGTERM), (
        f"stdout={stdout}\nstderr={stderr}"
    )
    assert "Application shutdown complete" in stdout + stderr
    with sqlite3.connect(tmp_path / "n0.db") as connection:
        assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    with DatabaseLock(tmp_path / "n0.db.lock"):
        pass
