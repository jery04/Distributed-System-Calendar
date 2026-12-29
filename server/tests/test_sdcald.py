"""Tests sdcald behavior and its edge cases."""
import json  # Imports json for implementation support
import sys  # Imports sys for implementation support

import pytest  # Imports pytest for implementation support

from server.cmd import sdcald  # Imports sdcald from server.cmd for implementation support
from server.native.cluster import NativeRaftCluster  # Imports NativeRaftCluster from server.native.cluster for implementation support
from server.ray_app import api  # Imports api from server.ray_app for implementation support


@pytest.fixture(autouse=True)
def reset_api_cluster():
    """Detach and close any cluster left attached by a runtime test."""
    # 0. Execute the operation
    api.set_cluster(None)
    # 1. Handle guarded operations and failures
    try:
        yield
    finally:
        cluster = api.get_cluster()
        if cluster is not None and hasattr(cluster, "close"):
            cluster.close()
        api.set_cluster(None)


def run_main(monkeypatch, argv):
    """Run ``sdcald.main`` with a fake uvicorn and captured arguments."""
    # 0. Update or initialize state
    captured = {}

    # 1. Define a supporting implementation
    def fake_run(app, **kwargs):
        """Record the ASGI app and serve options instead of serving."""
        # 0. Execute the operation
        captured.update(app=app, **kwargs)

    # 2. Execute the operation
    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    # 3. Execute the operation
    monkeypatch.setattr(sys, "argv", ["sdcald", *argv])
    # 4. Execute the operation
    sdcald.main()
    # 5. Return the prepared result
    return captured


def test_runtime_defaults_to_native_and_keeps_the_embedded_alias():
    """Verify native is the default runtime and embedded aliases stay valid."""
    # 0. Update or initialize state
    parser = sdcald.build_parser()

    # 1. Update or initialize state
    default = parser.parse_args([])
    # 2. Validate the expected condition
    assert default.runtime == "native"
    # 3. Validate the expected condition
    assert default.no_ray is False
    # 4. Validate the expected condition
    assert parser.parse_args(["--no-ray"]).no_ray is True
    # 5. Validate the expected condition
    assert parser.parse_args(["--embedded"]).no_ray is True
    # 6. Validate the expected condition
    assert parser.parse_args(["--runtime", "native"]).runtime == "native"
    # 7. Use resources within a scoped context
    with pytest.raises(SystemExit):
        parser.parse_args(["--runtime", "ray"])


def test_default_runtime_wires_the_native_cluster(monkeypatch):
    """Verify the default runtime attaches the HTTP cluster."""
    # 0. Update or initialize state
    peers = {
        "n0": "http://127.0.0.1:9101",
        "n1": "http://127.0.0.1:9102",
        "n2": "http://127.0.0.1:9103",
    }

    # 1. Update or initialize state
    captured = run_main(
        monkeypatch,
        [
            "--raft-peers",
            json.dumps(peers),
            "--port",
            "8099",
        ],
    )

    # 2. Update or initialize state
    cluster = api.get_cluster()
    # 3. Validate the expected condition
    assert isinstance(cluster, NativeRaftCluster)
    # 4. Validate the expected condition
    assert cluster.urls == peers
    # 5. Validate the expected condition
    assert cluster.node_ids == ["n0", "n1", "n2"]
    # 6. Validate the expected condition
    assert captured["host"] == "127.0.0.1"
    # 7. Validate the expected condition
    assert captured["port"] == 8099
    # 8. Validate the expected condition
    assert captured["timeout_graceful_shutdown"] == 5


def test_native_runtime_reads_peers_from_the_environment(monkeypatch):
    """Verify SDCAL_RAFT_PEERS supplies the native replica map."""
    # 0. Execute the operation
    monkeypatch.setenv(
        "SDCAL_RAFT_PEERS", json.dumps({"n0": "http://127.0.0.1:9101"})
    )

    # 1. Execute the operation
    run_main(monkeypatch, ["--runtime", "native"])

    # 2. Update or initialize state
    cluster = api.get_cluster()
    # 3. Validate the expected condition
    assert isinstance(cluster, NativeRaftCluster)
    # 4. Validate the expected condition
    assert cluster.urls == {"n0": "http://127.0.0.1:9101"}


def test_native_runtime_requires_a_peer_map(monkeypatch, capsys):
    """Verify the default runtime refuses to start without replica addresses."""
    # 0. Execute the operation
    monkeypatch.delenv("SDCAL_RAFT_PEERS", raising=False)
    # 1. Execute the operation
    monkeypatch.setattr(sys, "argv", ["sdcald"])

    # 2. Use resources within a scoped context
    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    # 3. Validate the expected condition
    assert excinfo.value.code == 2
    # 4. Validate the expected condition
    assert "SDCAL_RAFT_PEERS" in capsys.readouterr().err


def test_native_runtime_rejects_invalid_peers(monkeypatch, capsys):
    """Verify malformed peer JSON is reported as a CLI error."""
    # 0. Execute the operation
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--raft-peers", "not-json"],
    )

    # 1. Use resources within a scoped context
    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    # 2. Validate the expected condition
    assert excinfo.value.code == 2
    # 3. Validate the expected condition
    assert "valid JSON" in capsys.readouterr().err


def test_native_runtime_can_disable_the_cluster(monkeypatch):
    """Verify --raft-replicas=0 keeps the process on the local coordinator."""
    # 0. Execute the operation
    run_main(
        monkeypatch,
        ["--raft-replicas", "0"],
    )

    # 1. Validate the expected condition
    assert api.get_cluster() is None


def test_embedded_mode_keeps_the_local_coordinator(monkeypatch):
    """Verify --no-ray still starts without a Raft cluster."""
    # 0. Update or initialize state
    captured = run_main(monkeypatch, ["--no-ray", "--port", "8098"])

    # 1. Validate the expected condition
    assert api.get_cluster() is None
    # 2. Validate the expected condition
    assert captured["port"] == 8098


def test_embedded_alias_works_with_explicit_native_runtime(monkeypatch):
    """Verify --embedded keeps the local coordinator in the native runtime."""
    # 0. Execute the operation
    run_main(monkeypatch, ["--runtime", "native", "--embedded"])

    # 1. Validate the expected condition
    assert api.get_cluster() is None
