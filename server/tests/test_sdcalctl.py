"""Tests for the multi-host operator CLI behavior."""

import json  # Imports json for implementation support
import os  # Imports os for implementation support
import stat  # Imports stat for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
import time  # Imports time for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from types import SimpleNamespace  # Imports SimpleNamespace from types for implementation support

import pytest  # Imports pytest for implementation support
import yaml  # Imports yaml for implementation support

from server.native.config import load_cluster_config  # Imports load_cluster_config from server.native.config for implementation support
from server.native.ctl import (  # Imports CtlError, SystemRunner, docker_run_command, down_host, format_status, get_status, probe_cluster, rolling_restart, suggest_profile, systemd_unit, up_host, validate_cluster from server.native.ctl for implementation support
    CtlError,
    SystemRunner,
    docker_run_command,
    down_host,
    format_status,
    get_status,
    probe_cluster,
    rolling_restart,
    suggest_profile,
    systemd_unit,
    up_host,
    validate_cluster,
)
from server.native.tls import generate_certificates  # Imports generate_certificates from server.native.tls for implementation support


def write_cluster(
    tmp_path: Path, *, hosts=None, profile="local", api_hosts=None
) -> Path:
    """Write a valid cluster config with host assignments and secret files."""
    # 0. Update or initialize state
    hosts = hosts or {
        "n0": "host-a",
        "n1": "host-a",
        "n2": "host-b",
        "n3": "host-b",
        "n4": "host-b",
    }
    # 1. Update or initialize state
    api_hosts = api_hosts or {
        "api-1": "host-api",
        "api-2": "host-api",
        "api-3": "host-api",
    }
    # 2. Update or initialize state
    cluster_dir = tmp_path / "cluster"
    # 3. Execute the operation
    cluster_dir.mkdir(parents=True, exist_ok=True)
    # 4. Update or initialize state
    payload = {
        "profile": profile,
        "internal_token_file": str(cluster_dir / "secrets" / "internal-token"),
        "api_tokens_file": str(cluster_dir / "secrets" / "api-tokens.json"),
        "auth_secret_file": str(cluster_dir / "secrets" / "auth-secret"),
        "tls_ca_file": str(cluster_dir / "certs" / "ca.crt"),
        "replicas": [
            {
                "id": f"n{index}",
                "host": hosts[f"n{index}"],
                "bind": f"127.0.0.1:{8090 + index}",
                "advertise_url": f"http://127.0.0.1:{8090 + index}",
                "data_dir": str(cluster_dir / "data" / f"n{index}"),
                "tls_cert_file": str(
                    cluster_dir / "certs" / f"n{index}.crt"
                ),
                "tls_key_file": str(
                    cluster_dir / "certs" / f"n{index}.key"
                ),
            }
            for index in range(5)
        ],
        "apis": [
            {
                "id": f"api-{index}",
                "host": api_hosts[f"api-{index}"],
                "bind": f"127.0.0.1:{8080 + index}",
                "advertise_url": f"http://127.0.0.1:{8080 + index}",
            }
            for index in range(1, 4)
        ],
    }
    # 5. Update or initialize state
    path = cluster_dir / "cluster.yaml"
    # 6. Execute the operation
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    # 7. Update or initialize state
    cluster = load_cluster_config(path)
    # 8. Execute the operation
    generate_certificates(cluster)
    # 9. Update or initialize state
    secrets = cluster_dir / "secrets"
    # 10. Execute the operation
    secrets.mkdir(parents=True, exist_ok=True)
    # 11. Execute the operation
    (secrets / "internal-token").write_text(
        "ctl-internal-token-at-least-32-characters\n", encoding="utf-8"
    )
    # 12. Execute the operation
    (secrets / "api-tokens.json").write_text(
        json.dumps({"alice": "a" * 40}), encoding="utf-8"
    )
    # 13. Execute the operation
    (secrets / "auth-secret").write_text("s" * 48, encoding="utf-8")
    # 14. Return the prepared result
    return path


class FakeRunner:
    """Record process runner operations without touching the host."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize an empty call log."""
        # 0. Update or initialize state
        self.calls = []
        # 1. Update or initialize state
        self.pids = []

    # 1. Define a supporting implementation
    def run(self, argv, *, check=True):
        """Record a completed command invocation."""
        # 0. Remove state that is no longer needed
        del check
        # 1. Execute the operation
        self.calls.append(("run", list(argv)))
        # 2. Return the prepared result
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    # 2. Define a supporting implementation
    def spawn(self, argv, *, cwd=None, log_path=None):
        """Record a background process invocation and return a fake pid."""
        # 0. Remove state that is no longer needed
        del cwd, log_path
        # 1. Execute the operation
        self.calls.append(("spawn", list(argv)))
        # 2. Update or initialize state
        pid = 4000 + len(self.pids)
        # 3. Execute the operation
        self.pids.append(pid)
        # 4. Return the prepared result
        return pid

    # 3. Define a supporting implementation
    def terminate(self, pid):
        """Record a process termination."""
        # 0. Execute the operation
        self.calls.append(("terminate", pid))


class FakeStatusClient:
    """Return a fixed aggregate status and record the queried replica URLs."""

    # 0. Define a supporting implementation
    def __init__(self, payload):
        """Store the fixed status payload for this fake cluster."""
        # 0. Update or initialize state
        self.payload = payload
        # 1. Update or initialize state
        self.urls = None
        # 2. Update or initialize state
        self.closed = False

    # 1. Define a supporting implementation
    def __call__(self, urls, **kwargs):
        """Act as a client factory accepting NativeRaftCluster options."""
        # 0. Remove state that is no longer needed
        del kwargs
        # 1. Update or initialize state
        self.urls = dict(urls)
        # 2. Return the prepared result
        return self

    # 2. Define a supporting implementation
    def status(self):
        """Return the configured aggregate status payload."""
        # 0. Return the prepared result
        return self.payload

    # 3. Define a supporting implementation
    def close(self):
        """Mark the fake client as closed."""
        # 0. Update or initialize state
        self.closed = True


def healthy_statuses(count=5, leader="n0", term=4, applied=12):
    """Build a native status snapshot with ``count`` reachable replicas."""
    # 0. Update or initialize state
    replicas = {}
    # 1. Iterate through the items
    for index in range(5):
        node_id = f"n{index}"
        if index >= count:
            continue
        replicas[node_id] = {
            "node_id": node_id,
            "role": "leader" if node_id == leader else "follower",
            "term": term,
            "leader_id": leader,
            "last_applied": applied - index,
            "commit_index": applied,
            "last_log_index": applied,
            "quorum_confirmed": node_id == leader,
        }
    # 2. Return the prepared result
    return {
        "leader_id": leader,
        "replicas": replicas,
        "alive_replicas": len(replicas),
        "expected_replicas": 5,
        "quorum_size": 3,
        "quorum_available": count >= 3,
        "applied_index": applied,
    }


def test_validate_cluster_warns_on_bad_placement_and_missing_files(tmp_path):
    """Verify validate reports placement warnings and incomplete fixtures."""
    # 0. Update or initialize state
    path = write_cluster(
        tmp_path,
        hosts={
            "n0": "host-a",
            "n1": "host-a",
            "n2": "host-a",
            "n3": "host-b",
            "n4": "host-b",
        },
    )
    # 1. Update or initialize state
    cluster = load_cluster_config(path)

    # 2. Update or initialize state
    warnings = validate_cluster(cluster)

    # 3. Validate the expected condition
    assert any("host-a" in warning and "3" in warning for warning in warnings)

    # 4. Execute the operation
    cluster.replicas["n0"].tls_cert_file.unlink()
    # 5. Use resources within a scoped context
    with pytest.raises(CtlError, match="certificate"):
        validate_cluster(cluster)


def test_validate_cluster_rejects_colocated_replicas_in_production(tmp_path):
    """Verify production placement requires one replica on each node."""
    # 0. Update or initialize state
    path = write_cluster(
        tmp_path,
        profile="lan",
        hosts={
            "n0": "host-a",
            "n1": "host-a",
            "n2": "host-b",
            "n3": "host-c",
            "n4": "host-d",
        },
        api_hosts={
            "api-1": "api-a",
            "api-2": "api-b",
            "api-3": "api-c",
        },
    )
    # 1. Update or initialize state
    cluster = load_cluster_config(path)

    # 2. Use resources within a scoped context
    with pytest.raises(CtlError, match="one replica per node"):
        validate_cluster(cluster)


def test_validate_cluster_rejects_colocated_apis_in_production(tmp_path):
    """Verify production placement requires three distinct API nodes."""
    # 0. Update or initialize state
    path = write_cluster(
        tmp_path,
        profile="lan",
        hosts={
            "n0": "host-a",
            "n1": "host-b",
            "n2": "host-c",
            "n3": "host-d",
            "n4": "host-e",
        },
        api_hosts={
            "api-1": "api-a",
            "api-2": "api-a",
            "api-3": "api-b",
        },
    )
    # 1. Update or initialize state
    cluster = load_cluster_config(path)

    # 2. Use resources within a scoped context
    with pytest.raises(CtlError, match="3 distinct nodes"):
        validate_cluster(cluster)


def test_up_and_down_only_touch_replicas_assigned_to_the_host(tmp_path):
    """Verify host selection, dry-run output and Docker restart policy."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))
    # 1. Update or initialize state
    runner = FakeRunner()

    # 2. Update or initialize state
    lines = up_host(
        cluster,
        "host-a",
        runtime="docker",
        runner=runner,
        dry_run=True,
    )

    # 3. Validate the expected condition
    assert runner.calls == []
    # 4. Update or initialize state
    joined = "\n".join(lines)
    # 5. Validate the expected condition
    assert "sdcal-replica-n0" in joined
    # 6. Validate the expected condition
    assert "sdcal-replica-n1" in joined
    # 7. Validate the expected condition
    assert "sdcal-replica-n2" not in joined
    # 8. Validate the expected condition
    assert "--restart unless-stopped" in joined

    # 9. Update or initialize state
    executed = up_host(
        cluster,
        "host-a",
        runtime="docker",
        runner=runner,
        dry_run=False,
    )
    # 10. Validate the expected condition
    assert len(runner.calls) == 2
    # 11. Validate the expected condition
    assert all(call[0] == "run" for call in runner.calls)
    # 12. Validate the expected condition
    assert executed
    # 13. Validate the expected condition
    assert all("sdcal-replica-n0" in " ".join(line.split()) or
               "sdcal-replica-n1" in " ".join(line.split())
               for line in executed)

    # 14. Update or initialize state
    down = down_host(
        cluster,
        "host-a",
        runtime="docker",
        runner=runner,
        dry_run=True,
    )
    # 15. Validate the expected condition
    assert "-f" in " ".join(down)
    # 16. Validate the expected condition
    assert any("sdcal-replica-n0" in line for line in down)
    # 17. Validate the expected condition
    assert any("sdcal-replica-n1" in line for line in down)
    # 18. Validate the expected condition
    assert not any("sdcal-replica-n2" in line for line in down)

    # 19. Update or initialize state
    native = up_host(
        cluster,
        "host-a",
        runtime="native",
        runner=runner,
        dry_run=True,
    )
    # 20. Update or initialize state
    native_text = "\n".join(native)
    # 21. Validate the expected condition
    assert "server.cmd.sdcal_replica" in native_text
    # 22. Validate the expected condition
    assert "--id n0" in native_text
    # 23. Validate the expected condition
    assert "--id n2" not in native_text


def test_docker_and_systemd_render_commands_without_exposing_secrets(tmp_path):
    """Verify command renderers include identity and safe restart policy."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))

    # 1. Update or initialize state
    command = docker_run_command(cluster, "n0")
    # 2. Validate the expected condition
    assert command[:4] == ["docker", "run", "-d", "--restart"]
    # 3. Validate the expected condition
    assert command[4] == "unless-stopped"
    # 4. Validate the expected condition
    assert "--name" in command
    # 5. Validate the expected condition
    assert command[command.index("--name") + 1] == "sdcal-replica-n0"
    # 6. Validate the expected condition
    assert "-p" not in command and "--publish" not in command
    # 7. Validate the expected condition
    assert "--config" in command and "--id" in command
    # 8. Validate the expected condition
    assert command[-4:] == ["--config", str(cluster.source), "--id", "n0"]
    # 9. Validate the expected condition
    assert sys.executable not in command
    # 10. Validate the expected condition
    assert command[-2:] == ["--id", "n0"]
    # 11. Validate the expected condition
    assert "ctl-internal-token" not in " ".join(command)
    # 12. Validate the expected condition
    assert "PRIVATE KEY" not in " ".join(command)

    # 13. Update or initialize state
    unit = systemd_unit(cluster, "n0")
    # 14. Validate the expected condition
    assert "ExecStart=" in unit
    # 15. Validate the expected condition
    assert "server.cmd.sdcal_replica" in unit
    # 16. Validate the expected condition
    assert "--config" in unit and "--id n0" in unit
    # 17. Validate the expected condition
    assert "Restart=on-failure" in unit
    # 18. Validate the expected condition
    assert "ctl-internal-token" not in unit
    # 19. Validate the expected condition
    assert "PRIVATE KEY" not in unit


def test_status_reports_leader_term_applied_and_all_replica_views(tmp_path):
    """Verify status queries every replica and formats consensus facts."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))
    # 1. Update or initialize state
    payload = healthy_statuses(5, leader="n0", term=4, applied=12)
    # 2. Update or initialize state
    client = FakeStatusClient(payload)

    # 3. Update or initialize state
    snapshot = get_status(cluster, client_factory=client)

    # 4. Validate the expected condition
    assert client.closed is True
    # 5. Validate the expected condition
    assert set(client.urls) == set(cluster.replicas)
    # 6. Validate the expected condition
    assert snapshot["leader_id"] == "n0"
    # 7. Validate the expected condition
    assert snapshot["term"] == 4
    # 8. Validate the expected condition
    assert snapshot["applied_index"] == 12
    # 9. Validate the expected condition
    assert snapshot["alive_replicas"] == ["n0", "n1", "n2", "n3", "n4"]
    # 10. Validate the expected condition
    assert snapshot["expected_replicas"] == 5

    # 11. Update or initialize state
    text = format_status(snapshot)
    # 12. Validate the expected condition
    assert "leader=n0" in text
    # 13. Validate the expected condition
    assert "term=4" in text
    # 14. Validate the expected condition
    assert "applied_index=12" in text
    # 15. Validate the expected condition
    assert "alive=5/5" in text
    # 16. Iterate through the items
    for node_id in ("n0", "n1", "n2", "n3", "n4"):
        assert node_id in text


def test_rolling_restart_refuses_when_quorum_would_be_lost(tmp_path):
    """Verify a restart that would leave only two healthy replicas is refused."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))
    # 1. Update or initialize state
    runner = FakeRunner()
    # 2. Update or initialize state
    provider = lambda: healthy_statuses(3, leader="n0", term=4)

    # 3. Use resources within a scoped context
    with pytest.raises(CtlError, match="quorum|healthy"):
        rolling_restart(
            cluster,
            host="host-a",
            runtime="docker",
            runner=runner,
            status_provider=provider,
            dry_run=False,
        )

    # 4. Validate the expected condition
    assert runner.calls == []


def test_rolling_restart_dry_run_restarts_one_at_a_time_followers_first(
    tmp_path,
):
    """Verify rolling order avoids the leader first and prints each step."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))
    # 1. Update or initialize state
    runner = FakeRunner()
    # 2. Update or initialize state
    provider = lambda: healthy_statuses(5, leader="n0", term=4)

    # 3. Update or initialize state
    lines = rolling_restart(
        cluster,
        host="host-a",
        runtime="docker",
        runner=runner,
        status_provider=provider,
        dry_run=True,
    )

    # 4. Validate the expected condition
    assert runner.calls == []
    # 5. Validate the expected condition
    assert len(lines) == 2
    # 6. Validate the expected condition
    assert "sdcal-replica-n1" in lines[0]
    # 7. Validate the expected condition
    assert "sdcal-replica-n0" in lines[1]


def test_rolling_restart_executes_followers_then_leader(tmp_path):
    """Verify executed restarts call Docker in follower-first order."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))
    # 1. Update or initialize state
    runner = FakeRunner()
    # 2. Update or initialize state
    provider = lambda: healthy_statuses(5, leader="n0", term=4)

    # 3. Update or initialize state
    lines = rolling_restart(
        cluster,
        host="host-a",
        runtime="docker",
        runner=runner,
        status_provider=provider,
        dry_run=False,
        wait_timeout=0.5,
        poll_interval=0.01,
    )

    # 4. Validate the expected condition
    assert runner.calls == [
        ("run", ["docker", "restart", "sdcal-replica-n1"]),
        ("run", ["docker", "restart", "sdcal-replica-n0"]),
    ]
    # 5. Validate the expected condition
    assert "sdcal-replica-n1" in lines[0]
    # 6. Validate the expected condition
    assert "sdcal-replica-n0" in lines[1]


def test_probe_measures_rtt_and_suggests_profile(tmp_path):
    """Verify probe statistics and profile thresholds."""
    # 0. Update or initialize state
    cluster = load_cluster_config(write_cluster(tmp_path))
    # 1. Update or initialize state
    samples = iter([1.0, 2.0, 3.0])

    # 2. Update or initialize state
    result = probe_cluster(
        cluster,
        samples=3,
        timeout=0.5,
        rtt_func=lambda spec, timeout: next(samples),
    )

    # 3. Validate the expected condition
    assert result["samples"] == 3
    # 4. Validate the expected condition
    assert result["profile"] == "lan"
    # 5. Validate the expected condition
    assert result["p50_ms"] == 2.0
    # 6. Validate the expected condition
    assert result["p99_ms"] == 3.0
    # 7. Validate the expected condition
    assert suggest_profile([0.5, 0.6, 0.4]) == "local"
    # 8. Validate the expected condition
    assert suggest_profile([3.0, 5.0, 2.0]) == "lan"
    # 9. Validate the expected condition
    assert suggest_profile([80.0, 120.0, 60.0]) == "wan"


def run_cli(*args):
    """Run the operator CLI as a subprocess from the repository root."""
    # 0. Return the prepared result
    return subprocess.run(
        [sys.executable, "-m", "server.cmd.sdcalctl", *args],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        check=False,
    )


def test_validate_cluster_accepts_api_token_lists_and_rejects_short_secrets(
    tmp_path,
):
    """Verify validation accepts token lists and refuses weak secrets."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path)
    # 1. Update or initialize state
    cluster = load_cluster_config(path)
    # 2. Execute the operation
    cluster.api_tokens_file.write_text(
        json.dumps({"alice": ["b" * 40, "c" * 41]}), encoding="utf-8"
    )

    # 3. Update or initialize state
    warnings = validate_cluster(cluster)
    # 4. Validate the expected condition
    assert any("host-b" in warning for warning in warnings)

    # 5. Execute the operation
    cluster.auth_secret_file.write_text("too-short", encoding="utf-8")
    # 6. Use resources within a scoped context
    with pytest.raises(CtlError, match="auth secret"):
        validate_cluster(cluster)


def test_native_container_images_install_yaml_dependency():
    """Verify Docker commands can load cluster.yaml inside both images."""
    # 0. Update or initialize state
    repo_root = Path(__file__).resolve().parents[2]
    # 1. Iterate through the items
    for name in ("Dockerfile.replica", "Dockerfile.api-native"):
        text = (repo_root / "deploy" / name).read_text(encoding="utf-8")
        assert "PyYAML" in text


def test_cli_validate_reports_placement_warnings_and_missing_files(tmp_path):
    """Verify validate output and its non-zero exit for missing material."""
    # 0. Update or initialize state
    path = write_cluster(
        tmp_path,
        hosts={
            "n0": "host-a",
            "n1": "host-a",
            "n2": "host-a",
            "n3": "host-b",
            "n4": "host-b",
        },
    )
    # 1. Update or initialize state
    cluster = load_cluster_config(path)

    # 2. Update or initialize state
    result = run_cli("validate", "--config", str(path))

    # 3. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 4. Validate the expected condition
    assert "host-a" in result.stdout
    # 5. Validate the expected condition
    assert "3" in result.stdout
    # 6. Validate the expected condition
    assert "5 replicas" in result.stdout

    # 7. Execute the operation
    cluster.replicas["n0"].tls_cert_file.unlink()
    # 8. Update or initialize state
    failed = run_cli("validate", "--config", str(path))
    # 9. Validate the expected condition
    assert failed.returncode != 0
    # 10. Validate the expected condition
    assert "certificate" in (failed.stdout + failed.stderr)


def test_cli_dry_run_up_down_and_render_without_host_changes(tmp_path):
    """Verify the CLI renders safe commands and scopes dry-run host actions."""
    # 0. Update or initialize state
    path = write_cluster(tmp_path)
    # 1. Update or initialize state
    config = str(path)

    # 2. Update or initialize state
    up_docker = run_cli(
        "up", "--config", config, "--host", "host-a",
        "--runtime", "docker", "--dry-run",
    )
    # 3. Validate the expected condition
    assert up_docker.returncode == 0, up_docker.stderr
    # 4. Validate the expected condition
    assert "sdcal-replica-n0" in up_docker.stdout
    # 5. Validate the expected condition
    assert "sdcal-replica-n1" in up_docker.stdout
    # 6. Validate the expected condition
    assert "sdcal-replica-n2" not in up_docker.stdout
    # 7. Validate the expected condition
    assert "--restart unless-stopped" in up_docker.stdout

    # 8. Update or initialize state
    up_native = run_cli(
        "up", "--config", config, "--host", "host-a",
        "--runtime", "native", "--dry-run",
    )
    # 9. Validate the expected condition
    assert up_native.returncode == 0, up_native.stderr
    # 10. Validate the expected condition
    assert "server.cmd.sdcal_replica" in up_native.stdout
    # 11. Validate the expected condition
    assert "--id n0" in up_native.stdout
    # 12. Validate the expected condition
    assert "--id n2" not in up_native.stdout

    # 13. Update or initialize state
    down = run_cli(
        "down", "--config", config, "--host", "host-a",
        "--runtime", "docker", "--dry-run",
    )
    # 14. Validate the expected condition
    assert down.returncode == 0, down.stderr
    # 15. Validate the expected condition
    assert "docker rm -f sdcal-replica-n0" in down.stdout
    # 16. Validate the expected condition
    assert "sdcal-replica-n2" not in down.stdout

    # 17. Update or initialize state
    unit = run_cli(
        "render", "--config", config, "--id", "n2",
        "--format", "systemd",
    )
    # 18. Validate the expected condition
    assert unit.returncode == 0, unit.stderr
    # 19. Validate the expected condition
    assert "ExecStart=" in unit.stdout
    # 20. Validate the expected condition
    assert "server.cmd.sdcal_replica" in unit.stdout
    # 21. Validate the expected condition
    assert "--id n2" in unit.stdout

    # 22. Update or initialize state
    docker = run_cli(
        "render", "--config", config, "--id", "n2",
        "--format", "docker-run",
    )
    # 23. Validate the expected condition
    assert docker.returncode == 0, docker.stderr
    # 24. Validate the expected condition
    assert "docker run" in docker.stdout
    # 25. Validate the expected condition
    assert "sdcal-replica-n2" in docker.stdout
    # 26. Validate the expected condition
    assert "--restart unless-stopped" in docker.stdout
    # 27. Validate the expected condition
    assert "--id n2" in docker.stdout


def test_system_runner_terminate_waits_for_graceful_exit():
    """Verify down/restart return only after the replica process exits."""
    # 0. Update or initialize state
    script = (
        "import signal, sys, time\n"
        "def stop(*_):\n"
        "    time.sleep(0.3)\n"
        "    sys.exit(0)\n"
        "signal.signal(signal.SIGTERM, stop)\n"
        "print('ready', flush=True)\n"
        "while True:\n"
        "    time.sleep(0.05)\n"
    )
    # 1. Update or initialize state
    child = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        text=True,
    )
    # 2. Handle guarded operations and failures
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        started = time.monotonic()
        SystemRunner().terminate(child.pid)
        elapsed = time.monotonic() - started
        assert elapsed >= 0.25
        assert child.wait(timeout=2.0) == 0
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5.0)


def test_system_runner_terminate_reports_stuck_process():
    """Verify a process ignoring SIGTERM fails the bounded wait."""
    # 0. Update or initialize state
    script = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "print('ready', flush=True)\n"
        "while True:\n"
        "    time.sleep(0.05)\n"
    )
    # 1. Update or initialize state
    child = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        text=True,
    )
    # 2. Handle guarded operations and failures
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        with pytest.raises(CtlError, match="did not stop"):
            SystemRunner().terminate(child.pid, timeout=0.2)
    finally:
        child.kill()
        child.wait(timeout=5.0)
