"""Tests sdcald behavior and its edge cases."""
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

    def fake_run(app, **kwargs):
        """Record the ASGI app and serve options instead of serving."""
        captured.update(app=app, **kwargs)

    monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
    monkeypatch.setattr(sys, "argv", ["sdcald", *argv])
    sdcald.main()
    return captured


def test_runtime_defaults_to_native_and_keeps_the_embedded_alias():
    """Verify native is the default runtime and embedded aliases stay valid."""
    parser = sdcald.build_parser()

    default = parser.parse_args([])
    assert default.runtime == "native"
    assert default.no_ray is False
    assert parser.parse_args(["--no-ray"]).no_ray is True
    assert parser.parse_args(["--embedded"]).no_ray is True
    assert parser.parse_args(["--runtime", "native"]).runtime == "native"
    with pytest.raises(SystemExit):
        parser.parse_args(["--runtime", "ray"])


def test_default_runtime_wires_the_native_cluster(monkeypatch):
    """Verify the default runtime attaches the HTTP cluster."""
    peers = {
        "n0": "http://127.0.0.1:9101",
        "n1": "http://127.0.0.1:9102",
        "n2": "http://127.0.0.1:9103",
    }

    captured = run_main(
        monkeypatch,
        [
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
    assert captured["host"] == "127.0.0.1"
    assert captured["port"] == 8099
    assert captured["timeout_graceful_shutdown"] == 5


def test_native_runtime_reads_peers_from_the_environment(monkeypatch):
    """Verify SDCAL_RAFT_PEERS supplies the native replica map."""
    monkeypatch.setenv(
        "SDCAL_RAFT_PEERS", json.dumps({"n0": "http://127.0.0.1:9101"})
    )

    run_main(monkeypatch, ["--runtime", "native"])

    cluster = api.get_cluster()
    assert isinstance(cluster, NativeRaftCluster)
    assert cluster.urls == {"n0": "http://127.0.0.1:9101"}


def test_native_runtime_requires_a_peer_map(monkeypatch, capsys):
    """Verify the default runtime refuses to start without replica addresses."""
    monkeypatch.delenv("SDCAL_RAFT_PEERS", raising=False)
    monkeypatch.setattr(sys, "argv", ["sdcald"])

    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    assert excinfo.value.code == 2
    assert "SDCAL_RAFT_PEERS" in capsys.readouterr().err


def test_native_runtime_rejects_invalid_peers(monkeypatch, capsys):
    """Verify malformed peer JSON is reported as a CLI error."""
    monkeypatch.setattr(
        sys,
        "argv",
        ["sdcald", "--raft-peers", "not-json"],
    )

    with pytest.raises(SystemExit) as excinfo:
        sdcald.main()

    assert excinfo.value.code == 2
    assert "valid JSON" in capsys.readouterr().err


def test_native_runtime_can_disable_the_cluster(monkeypatch):
    """Verify --raft-replicas=0 keeps the process on the local coordinator."""
    run_main(
        monkeypatch,
        ["--raft-replicas", "0"],
    )

    assert api.get_cluster() is None


def test_embedded_mode_keeps_the_local_coordinator(monkeypatch):
    """Verify --no-ray still starts without a Raft cluster."""
    captured = run_main(monkeypatch, ["--no-ray", "--port", "8098"])

    assert api.get_cluster() is None
    assert captured["port"] == 8098


def test_embedded_alias_works_with_explicit_native_runtime(monkeypatch):
    """Verify --embedded keeps the local coordinator in the native runtime."""
    run_main(monkeypatch, ["--runtime", "native", "--embedded"])

    assert api.get_cluster() is None
