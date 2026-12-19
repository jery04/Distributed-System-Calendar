"""Tests for Linux/Windows local deployment validation (T18)."""

import errno
import importlib.util
import json
import os
import platform
import socket
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from server.native import lock as lock_module
from server.native import tls as tls_module
from server.native.config import load_cluster_config
from server.native.lock import DatabaseLock, DatabaseLockError

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY = REPO_ROOT / "deploy"


def _load_deploy(name: str, filename: str):
    """Load a deploy Python script as a standalone module."""
    spec = importlib.util.spec_from_file_location(name, DEPLOY / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeMsvcrt:
    """Simulate the subset of msvcrt.locking used on Windows."""

    LK_NBLCK = 2
    LK_UNLCK = 0

    def __init__(self) -> None:
        """Create an empty fake lock table."""
        self.held = set()
        self.calls = []

    def locking(self, fd: int, mode: int, count: int) -> None:
        """Lock or unlock one byte keyed by the open file inode."""
        assert count == 1
        info = os.fstat(fd)
        key = (info.st_dev, info.st_ino)
        if mode == self.LK_NBLCK:
            if key in self.held:
                raise OSError(errno.EACCES, "file is locked")
            self.held.add(key)
        elif mode == self.LK_UNLCK:
            if key not in self.held:
                raise OSError(errno.EINVAL, "file is not locked")
            self.held.remove(key)
        else:
            raise AssertionError(f"unexpected msvcrt mode: {mode}")
        self.calls.append((fd, mode))


def test_database_lock_uses_msvcrt_when_fcntl_is_absent(
    monkeypatch, tmp_path
):
    """Verify the Windows branch refuses a second writer and releases."""
    fake = FakeMsvcrt()
    monkeypatch.setattr(lock_module, "fcntl", None)
    monkeypatch.setattr(lock_module, "msvcrt", fake)
    path = tmp_path / "n0.db.lock"

    first = DatabaseLock(path)
    first.acquire()
    try:
        assert first.locked is True
        assert path.stat().st_size == 1
        second = DatabaseLock(path)
        with pytest.raises(DatabaseLockError, match="locked"):
            second.acquire()
        assert second.locked is False
    finally:
        first.release()
    assert first.locked is False
    assert fake.held == set()

    with DatabaseLock(path):
        pass
    assert fake.held == set()
    assert any(mode == fake.LK_NBLCK for _, mode in fake.calls)
    assert any(mode == fake.LK_UNLCK for _, mode in fake.calls)


def test_database_lock_requires_a_platform_backend(monkeypatch, tmp_path):
    """Verify locking fails clearly if neither fcntl nor msvcrt exists."""
    monkeypatch.setattr(lock_module, "fcntl", None)
    monkeypatch.setattr(lock_module, "msvcrt", None)

    lock = DatabaseLock(tmp_path / "n0.db.lock")
    with pytest.raises(DatabaseLockError, match="requires"):
        lock.acquire()
    assert lock.locked is False


def test_tls_write_bytes_falls_back_without_fchmod(monkeypatch, tmp_path):
    """Verify certificate writing works where os.fchmod is absent."""
    path = tmp_path / "key.pem"
    monkeypatch.delattr(os, "fchmod", raising=False)

    tls_module._write_bytes(path, b"test-key-material", 0o600)

    assert path.read_bytes() == b"test-key-material"
    if os.name != "nt":
        assert path.stat().st_mode & 0o077 == 0


def test_write_local_cluster_uses_localhost_and_loopback_only(tmp_path):
    """Verify the T18 fixture is one shared localhost cluster.yaml."""
    module = _load_deploy("validate_local_under_test", "validate_local.py")

    path, cluster, token = module.write_local_cluster(tmp_path / "run")

    assert path.is_file()
    assert len(token) >= 32
    assert len(cluster.replicas) == 5
    assert len(cluster.apis) == 3
    for spec in cluster.replicas.values():
        assert spec.host == "localhost"
        assert spec.bind_host == "127.0.0.1"
        assert spec.advertise_url.startswith("https://127.0.0.1:")
        assert spec.tls_cert_file.is_file()
        assert spec.tls_key_file.is_file()
        if os.name != "nt":
            assert spec.tls_key_file.stat().st_mode & 0o077 == 0
    for spec in cluster.apis.values():
        assert spec.host == "localhost"
        assert spec.bind_host == "127.0.0.1"
        assert spec.advertise_url.startswith("https://127.0.0.1:")
        assert spec.tls_cert_file is not None and spec.tls_cert_file.is_file()
        assert spec.tls_key_file is not None and spec.tls_key_file.exists()
    loaded = load_cluster_config(path)
    assert loaded.profile == "local"
    assert loaded.source == path.resolve()
    assert cluster.internal_token_file.read_text().strip()
    tokens = json.loads(cluster.api_tokens_file.read_text())
    assert tokens["alice"] == token
    assert token not in path.read_text()


def test_verify_cluster_local_rejects_non_loopback_bind(
    monkeypatch, tmp_path
):
    """Verify verify_cluster --config refuses a local bind off loopback."""
    monkeypatch.delenv("SDCAL_RUNTIME", raising=False)
    module = _load_deploy(
        "verify_cluster_local_reject", "verify_cluster.py"
    )
    payload = {
        "profile": "local",
        "internal_token_file": "secrets/internal-token",
        "api_tokens_file": "secrets/api-tokens.json",
        "auth_secret_file": "secrets/auth-secret",
        "tls_ca_file": "certs/ca.crt",
        "replicas": [
            {
                "id": f"n{index}",
                "host": "localhost",
                "bind": (
                    f"0.0.0.0:{8090 + index}"
                    if index == 0
                    else f"127.0.0.1:{8090 + index}"
                ),
                "advertise_url": f"https://127.0.0.1:{8090 + index}",
                "data_dir": f"data/n{index}",
                "tls_cert_file": f"certs/n{index}.crt",
                "tls_key_file": f"certs/n{index}.key",
            }
            for index in range(5)
        ],
        "apis": [
            {
                "id": f"api-{index}",
                "host": "localhost",
                "bind": f"127.0.0.1:{8080 + index}",
                "advertise_url": f"https://127.0.0.1:{8080 + index}",
                "tls_cert_file": f"certs/api-{index}.crt",
                "tls_key_file": f"certs/api-{index}.key",
            }
            for index in range(1, 4)
        ],
    }
    path = tmp_path / "cluster.yaml"
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    with pytest.raises(SystemExit) as excinfo:
        module.main(["--config", str(path)])

    assert "127.0.0.1" in str(excinfo.value)


def test_leader_term_reads_api_replica_map_or_replica_status():
    """Verify leader term extraction works for API and replica payloads."""
    module = _load_deploy("validate_local_term_test", "validate_local.py")

    api_status = {
        "leader_id": "n2",
        "replicas": {"n2": {"role": "leader", "term": 7}},
    }
    assert module._leader_term(api_status) == 7
    assert module._leader_term({"leader_id": "n2", "term": 9}) == 9
    assert module._leader_term({"leader_id": None}) is None


@pytest.mark.integration
def test_local_validation_harness_passes_on_current_os(tmp_path):
    """Run the real localhost 5-replica + 3-API validation harness."""
    workdir = tmp_path / "run"
    output = tmp_path / "results.json"
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.upper().startswith("SDCAL_")
    }
    env["PYTHONIOENCODING"] = "utf-8"
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            str(DEPLOY / "validate_local.py"),
            "--workdir",
            str(workdir),
            "--output",
            str(output),
        ],
        cwd=REPO_ROOT,
        env=env,
        text=True,
        encoding="utf-8",
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=150,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["result"] == "passed"
    assert payload["task"] == "T18"
    assert payload["os"] == platform.system()
    checks = payload["checks"]
    assert checks["five_replicas_healthy"] is True
    assert checks["sqlite_lock_refusal"]["refused"] is True
    assert checks["three_apis_ready"] is True
    assert checks["five_replicas_elected_one_leader"]["alive_replicas"] == 5
    assert checks["five_replicas_elected_one_leader"]["term"] >= 1
    assert checks["leader_kill_election"]["alive_replicas"] == 4
    assert (
        checks["leader_kill_election"]["new_term"]
        > checks["five_replicas_elected_one_leader"]["term"]
    )
    assert checks["replica_kill_restart_recovery"]["sqlite_integrity"] == "ok"
    assert checks["verify_cluster_passed"]["returncode"] == 0
    for spec in checks["cluster_yaml_localhost"]["replicas"].values():
        assert spec["host"] == "localhost"
        assert spec["bind"].startswith("127.0.0.1:")
        assert spec["loopback_only"] is True
    if checks["loopback_bind_probe"]["checked"]:
        assert checks["loopback_bind_probe"]["bound_only_loopback"] is True
        assert all(
            probe["connected"] is False
            for probe in checks["loopback_bind_probe"]["probes"]
        )

    # The harness must leave no replica or API listening after cleanup.
    cluster = load_cluster_config(workdir / "cluster.yaml")
    for spec in [*cluster.replicas.values(), *cluster.apis.values()]:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.5)
            assert probe.connect_ex(
                ("127.0.0.1", spec.bind_port)
            ) != 0
    result_text = output.read_text(encoding="utf-8")
    assert "PRIVATE KEY" not in result_text
    assert "local-validation-internal-token" not in result_text
    assert "auth-secret" not in result.stdout
