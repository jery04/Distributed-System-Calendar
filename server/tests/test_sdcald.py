"""Tests sdcald behavior and its edge cases."""
from server.cmd.sdcald import _scan_existing_raft_db_indices
from server.ray_app.consensus.messages import LogEntry
from server.ray_app.consensus.storage import SQLiteStorage


def test_scan_existing_raft_databases_prefers_the_latest_replica_state(tmp_path):
    """Verify that scan existing raft databases prefers the latest replica state."""
    database = tmp_path / "n0.db"
    storage = SQLiteStorage(database)
    try:
        storage.save_meta(3, None, snapshot_index=4, snapshot_term=2)
        storage.save_log([LogEntry(index=5, term=3, command={"type": "REQUEST"})])

        assert _scan_existing_raft_db_indices(str(tmp_path)) == {"n0": (5, 3)}
    finally:
        storage.close()

import json
import sys

import pytest

from server.cmd import sdcald
from server.native.cluster import NativeRaftCluster
from server.ray_app import api


@pytest.fixture(autouse=True)
def reset_api_cluster():
    """Detach and close any cluster left attached by a runtime test."""
    api.set_cluster(None)
    try:
        yield
    finally:
        cluster = api.get_cluster()
        if cluster is not None and hasattr(cluster, "close"):
            cluster.close()
        api.set_cluster(None)


def run_main(monkeypatch, argv):
    """Run ``sdcald.main`` with a fake uvicorn and captured arguments."""
    captured = {}

    def fake_run(app, *, host, port):
        """Record the ASGI app and bind address instead of serving."""
        captured.update(app=app, host=host, port=port)

    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    monkeypatch.setattr(sys, "argv", ["sdcald", *argv])
    sdcald.main()
    return captured


def fail_ray(*args, **kwargs):
    """Fail if the native runtime touches any Ray startup path."""
    raise AssertionError(f"native runtime called a Ray path: {args} {kwargs}")


def test_runtime_defaults_to_ray_and_keeps_the_embedded_alias():
    """Verify the default runtime and the --embedded alias for --no-ray."""
    parser = sdcald.build_parser()

    default = parser.parse_args([])
    assert default.runtime == "ray"
    assert default.no_ray is False
    assert parser.parse_args(["--no-ray"]).no_ray is True
    assert parser.parse_args(["--embedded"]).no_ray is True
    assert parser.parse_args(["--runtime", "native"]).runtime == "native"


def test_native_runtime_wires_the_native_cluster_without_ray(monkeypatch):
    """Verify --runtime=native attaches the HTTP cluster and skips Ray."""
    monkeypatch.setattr(sdcald, "connect_ray", fail_ray)
    monkeypatch.setattr(sdcald, "start_raft_cluster", fail_ray)
    peers = {
        "n0": "http://127.0.0.1:9101",
        "n1": "http://127.0.0.1:9102",
        "n2": "http://127.0.0.1:9103",
    }

    captured = run_main(
        monkeypatch,
        [
            "--runtime",
            "native",
            "--raft-peers",
            json.dumps(peers),
            "--port",
            "8099",
        ],
    )

    cluster = api.get_cluster()
    assert isinstance(cluster, NativeRaftCluster)
    assert cluster.urls == peers
    assert cluster.node_ids == ["n0", "n1", "n2"]
    assert captured["host"] == "0.0.0.0"
    assert captured["port"] == 8099


def test_native_runtime_reads_peers_from_the_environment(monkeypatch):
    """Verify SDCAL_RAFT_PEERS supplies the native replica map."""
    monkeypatch.setenv(
        "SDCAL_RAFT_PEERS", json.dumps({"n0": "http://127.0.0.1:9101"})
    )
    monkeypatch.setattr(sdcald, "connect_ray", fail_ray)
    monkeypatch.setattr(sdcald, "start_raft_cluster", fail_ray)

    run_main(monkeypatch, ["--runtime", "native"])

    cluster = api.get_cluster()
    assert isinstance(cluster, NativeRaftCluster)
    assert cluster.urls == {"n0": "http://127.0.0.1:9101"}


def test_native_runtime_requires_a_peer_map(monkeypatch, capsys):
    """Verify native mode refuses to start without replica addresses."""
    monkeypatch.delenv("SDCAL_RAFT_PEERS", raising=False)
    monkeypatch.setattr(sys, "argv", ["sdcald", "--runtime", "native"])

    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    assert excinfo.value.code == 2
    assert "SDCAL_RAFT_PEERS" in capsys.readouterr().err


def test_native_runtime_rejects_invalid_peers(monkeypatch, capsys):
    """Verify malformed peer JSON is reported as a CLI error."""
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--runtime", "native", "--raft-peers", "not-json"],
    )

    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    assert excinfo.value.code == 2
    assert "valid JSON" in capsys.readouterr().err


def test_native_runtime_rejects_embedded_mode(monkeypatch, capsys):
    """Verify --no-ray/--embedded cannot be combined with native mode."""
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--runtime", "native", "--embedded"],
    )

    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    assert excinfo.value.code == 2
    assert "cannot be combined" in capsys.readouterr().err


def test_native_runtime_can_disable_the_cluster(monkeypatch):
    """Verify --raft-replicas=0 keeps the native process on the local coordinator."""
    monkeypatch.setattr(sdcald, "connect_ray", fail_ray)
    monkeypatch.setattr(sdcald, "start_raft_cluster", fail_ray)

    run_main(
        monkeypatch,
        ["--runtime", "native", "--raft-replicas", "0"],
    )

    assert api.get_cluster() is None


def test_embedded_mode_keeps_the_local_coordinator(monkeypatch):
    """Verify --no-ray still starts without Ray or a Raft cluster."""
    monkeypatch.setattr(sdcald, "connect_ray", fail_ray)
    monkeypatch.setattr(sdcald, "start_raft_cluster", fail_ray)

    captured = run_main(monkeypatch, ["--no-ray", "--port", "8098"])

    assert api.get_cluster() is None
    assert captured["port"] == 8098
