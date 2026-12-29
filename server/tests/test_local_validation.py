"""Tests for Linux/Windows local deployment validation (T18)."""

import errno  # Imports errno for implementation support
import importlib.util  # Imports importlib.util for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import platform  # Imports platform for implementation support
import socket  # Imports socket for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support

import pytest  # Imports pytest for implementation support
import yaml  # Imports yaml for implementation support

from server.native import lock as lock_module  # Imports lock from server.native for implementation support
from server.native import tls as tls_module  # Imports tls from server.native for implementation support
from server.native.config import load_cluster_config  # Imports load_cluster_config from server.native.config for implementation support
from server.native.lock import DatabaseLock, DatabaseLockError  # Imports DatabaseLock, DatabaseLockError from server.native.lock for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY = REPO_ROOT / "deploy"


def _load_deploy(name: str, filename: str):
    """Load a deploy Python script as a standalone module."""
    # 0. Update or initialize state
    spec = importlib.util.spec_from_file_location(name, DEPLOY / filename)
    # 1. Update or initialize state
    module = importlib.util.module_from_spec(spec)
    # 2. Execute the operation
    spec.loader.exec_module(module)
    # 3. Return the prepared result
    return module


class FakeMsvcrt:
    """Simulate the subset of msvcrt.locking used on Windows."""

    # 0. Update or initialize state
    LK_NBLCK = 2
    # 1. Update or initialize state
    LK_UNLCK = 0

    # 2. Define a supporting implementation
    def __init__(self) -> None:
        """Create an empty fake lock table."""
        # 0. Update or initialize state
        self.held = set()
        # 1. Update or initialize state
        self.calls = []

    # 3. Define a supporting implementation
    def locking(self, fd: int, mode: int, count: int) -> None:
        """Lock or unlock one byte keyed by the open file inode."""
        # 0. Validate the expected condition
        assert count == 1
        # 1. Update or initialize state
        info = os.fstat(fd)
        # 2. Update or initialize state
        key = (info.st_dev, info.st_ino)
        # 3. Apply conditional handling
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
        # 4. Execute the operation
        self.calls.append((fd, mode))


def test_database_lock_uses_msvcrt_when_fcntl_is_absent(
    monkeypatch, tmp_path
):
    """Verify the Windows branch refuses a second writer and releases."""
    # 0. Update or initialize state
    fake = FakeMsvcrt()
    # 1. Execute the operation
    monkeypatch.setattr(lock_module, "fcntl", None)
    # 2. Execute the operation
    monkeypatch.setattr(lock_module, "msvcrt", fake)
    # 3. Update or initialize state
    path = tmp_path / "n0.db.lock"

    # 4. Update or initialize state
    first = DatabaseLock(path)
    # 5. Execute the operation
    first.acquire()
    # 6. Handle guarded operations and failures
    try:
        assert first.locked is True
        assert path.stat().st_size == 1
        second = DatabaseLock(path)
        with pytest.raises(DatabaseLockError, match="locked"):
            second.acquire()
        assert second.locked is False
    finally:
        first.release()
    # 7. Validate the expected condition
    assert first.locked is False
    # 8. Validate the expected condition
    assert fake.held == set()

    # 9. Use resources within a scoped context
    with DatabaseLock(path):
        pass
    # 10. Validate the expected condition
    assert fake.held == set()
    # 11. Validate the expected condition
    assert any(mode == fake.LK_NBLCK for _, mode in fake.calls)
    # 12. Validate the expected condition
    assert any(mode == fake.LK_UNLCK for _, mode in fake.calls)


def test_database_lock_requires_a_platform_backend(monkeypatch, tmp_path):
    """Verify locking fails clearly if neither fcntl nor msvcrt exists."""
    # 0. Execute the operation
    monkeypatch.setattr(lock_module, "fcntl", None)
    # 1. Execute the operation
    monkeypatch.setattr(lock_module, "msvcrt", None)

    # 2. Update or initialize state
    lock = DatabaseLock(tmp_path / "n0.db.lock")
    # 3. Use resources within a scoped context
    with pytest.raises(DatabaseLockError, match="requires"):
        lock.acquire()
    # 4. Validate the expected condition
    assert lock.locked is False


def test_tls_write_bytes_falls_back_without_fchmod(monkeypatch, tmp_path):
    """Verify certificate writing works where os.fchmod is absent."""
    # 0. Update or initialize state
    path = tmp_path / "key.pem"
    # 1. Execute the operation
    monkeypatch.delattr(os, "fchmod", raising=False)

    # 2. Execute the operation
    tls_module._write_bytes(path, b"test-key-material", 0o600)

    # 3. Validate the expected condition
    assert path.read_bytes() == b"test-key-material"
    # 4. Apply conditional handling
    if os.name != "nt":
        assert path.stat().st_mode & 0o077 == 0


def test_write_local_cluster_uses_localhost_and_loopback_only(tmp_path):
    """Verify the T18 fixture is one shared localhost cluster.yaml."""
    # 0. Update or initialize state
    module = _load_deploy("validate_local_under_test", "validate_local.py")

    # 1. Update or initialize state
    path, cluster, token = module.write_local_cluster(tmp_path / "run")

    # 2. Validate the expected condition
    assert path.is_file()
    # 3. Validate the expected condition
    assert len(token) >= 32
    # 4. Validate the expected condition
    assert len(cluster.replicas) == 5
    # 5. Validate the expected condition
    assert len(cluster.apis) == 3
    # 6. Iterate through the items
    for spec in cluster.replicas.values():
        assert spec.host == "localhost"
        assert spec.bind_host == "127.0.0.1"
        assert spec.advertise_url.startswith("https://127.0.0.1:")
        assert spec.tls_cert_file.is_file()
        assert spec.tls_key_file.is_file()
        if os.name != "nt":
            assert spec.tls_key_file.stat().st_mode & 0o077 == 0
    # 7. Iterate through the items
    for spec in cluster.apis.values():
        assert spec.host == "localhost"
        assert spec.bind_host == "127.0.0.1"
        assert spec.advertise_url.startswith("https://127.0.0.1:")
        assert spec.tls_cert_file is not None and spec.tls_cert_file.is_file()
        assert spec.tls_key_file is not None and spec.tls_key_file.exists()
    # 8. Update or initialize state
    loaded = load_cluster_config(path)
    # 9. Validate the expected condition
    assert loaded.profile == "local"
    # 10. Validate the expected condition
    assert loaded.source == path.resolve()
    # 11. Validate the expected condition
    assert cluster.internal_token_file.read_text().strip()
    # 12. Update or initialize state
    tokens = json.loads(cluster.api_tokens_file.read_text())
    # 13. Validate the expected condition
    assert tokens["alice"] == token
    # 14. Validate the expected condition
    assert token not in path.read_text()


def test_verify_cluster_local_rejects_non_loopback_bind(
    monkeypatch, tmp_path
):
    """Verify verify_cluster --config refuses a local bind off loopback."""
    # 0. Execute the operation
    monkeypatch.delenv("SDCAL_RUNTIME", raising=False)
    # 1. Update or initialize state
    module = _load_deploy(
        "verify_cluster_local_reject", "verify_cluster.py"
    )
    # 2. Update or initialize state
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
    # 3. Update or initialize state
    path = tmp_path / "cluster.yaml"
    # 4. Execute the operation
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    # 5. Use resources within a scoped context
    with pytest.raises(SystemExit) as excinfo:
        module.main(["--config", str(path)])

    # 6. Validate the expected condition
    assert "127.0.0.1" in str(excinfo.value)


def test_leader_term_reads_api_replica_map_or_replica_status():
    """Verify leader term extraction works for API and replica payloads."""
    # 0. Update or initialize state
    module = _load_deploy("validate_local_term_test", "validate_local.py")

    # 1. Update or initialize state
    api_status = {
        "leader_id": "n2",
        "replicas": {"n2": {"role": "leader", "term": 7}},
    }
    # 2. Validate the expected condition
    assert module._leader_term(api_status) == 7
    # 3. Validate the expected condition
    assert module._leader_term({"leader_id": "n2", "term": 9}) == 9
    # 4. Validate the expected condition
    assert module._leader_term({"leader_id": None}) is None


@pytest.mark.integration
def test_local_validation_harness_passes_on_current_os(tmp_path):
    """Run the real localhost 5-replica + 3-API validation harness."""
    # 0. Update or initialize state
    workdir = tmp_path / "run"
    # 1. Update or initialize state
    output = tmp_path / "results.json"
    # 2. Update or initialize state
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.upper().startswith("SDCAL_")
    }
    # 3. Update or initialize state
    env["PYTHONIOENCODING"] = "utf-8"
    # 4. Update or initialize state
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
    # 5. Validate the expected condition
    assert result.returncode == 0, result.stdout + result.stderr
    # 6. Update or initialize state
    payload = json.loads(output.read_text(encoding="utf-8"))
    # 7. Validate the expected condition
    assert payload["result"] == "passed"
    # 8. Validate the expected condition
    assert payload["task"] == "T18"
    # 9. Validate the expected condition
    assert payload["os"] == platform.system()
    # 10. Update or initialize state
    checks = payload["checks"]
    # 11. Validate the expected condition
    assert checks["five_replicas_healthy"] is True
    # 12. Validate the expected condition
    assert checks["sqlite_lock_refusal"]["refused"] is True
    # 13. Validate the expected condition
    assert checks["three_apis_ready"] is True
    # 14. Validate the expected condition
    assert checks["five_replicas_elected_one_leader"]["alive_replicas"] == 5
    # 15. Validate the expected condition
    assert checks["five_replicas_elected_one_leader"]["term"] >= 1
    # 16. Validate the expected condition
    assert checks["leader_kill_election"]["alive_replicas"] == 4
    # 17. Validate the expected condition
    assert (
        checks["leader_kill_election"]["new_term"]
        > checks["five_replicas_elected_one_leader"]["term"]
    )
    # 18. Validate the expected condition
    assert checks["replica_kill_restart_recovery"]["sqlite_integrity"] == "ok"
    # 19. Validate the expected condition
    assert checks["verify_cluster_passed"]["returncode"] == 0
    # 20. Iterate through the items
    for spec in checks["cluster_yaml_localhost"]["replicas"].values():
        assert spec["host"] == "localhost"
        assert spec["bind"].startswith("127.0.0.1:")
        assert spec["loopback_only"] is True
    # 21. Apply conditional handling
    if checks["loopback_bind_probe"]["checked"]:
        assert checks["loopback_bind_probe"]["bound_only_loopback"] is True
        assert all(
            probe["connected"] is False
            for probe in checks["loopback_bind_probe"]["probes"]
        )

    # The harness must leave no replica or API listening after cleanup.
    # 22. Update or initialize state
    cluster = load_cluster_config(workdir / "cluster.yaml")
    # 23. Iterate through the items
    for spec in [*cluster.replicas.values(), *cluster.apis.values()]:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(0.5)
            assert probe.connect_ex(
                ("127.0.0.1", spec.bind_port)
            ) != 0
    # 24. Update or initialize state
    result_text = output.read_text(encoding="utf-8")
    # 25. Validate the expected condition
    assert "PRIVATE KEY" not in result_text
    # 26. Validate the expected condition
    assert "local-validation-internal-token" not in result_text
    # 27. Validate the expected condition
    assert "auth-secret" not in result.stdout
