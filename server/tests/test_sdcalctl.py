"""Tests for the multi-host operator CLI behavior."""

import json
import os
import stat
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from server.native.config import load_cluster_config
from server.native.ctl import (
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
from server.native.tls import generate_certificates


def write_cluster(
    tmp_path: Path, *, hosts=None, profile="local", api_hosts=None
) -> Path:
    """Write a valid cluster config with host assignments and secret files."""
    hosts = hosts or {
        "n0": "host-a",
        "n1": "host-a",
        "n2": "host-b",
        "n3": "host-b",
        "n4": "host-b",
    }
    api_hosts = api_hosts or {
        "api-1": "host-api",
        "api-2": "host-api",
        "api-3": "host-api",
    }
    cluster_dir = tmp_path / "cluster"
    cluster_dir.mkdir(parents=True, exist_ok=True)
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
    path = cluster_dir / "cluster.yaml"
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    cluster = load_cluster_config(path)
    generate_certificates(cluster)
    secrets = cluster_dir / "secrets"
    secrets.mkdir(parents=True, exist_ok=True)
    (secrets / "internal-token").write_text(
        "ctl-internal-token-at-least-32-characters\n", encoding="utf-8"
    )
    (secrets / "api-tokens.json").write_text(
        json.dumps({"alice": "a" * 40}), encoding="utf-8"
    )
    (secrets / "auth-secret").write_text("s" * 48, encoding="utf-8")
    return path


class FakeRunner:
    """Record process runner operations without touching the host."""

    def __init__(self):
        """Initialize an empty call log."""
        self.calls = []
        self.pids = []

    def run(self, argv, *, check=True):
        """Record a completed command invocation."""
        del check
        self.calls.append(("run", list(argv)))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    def spawn(self, argv, *, cwd=None, log_path=None):
        """Record a background process invocation and return a fake pid."""
        del cwd, log_path
        self.calls.append(("spawn", list(argv)))
        pid = 4000 + len(self.pids)
        self.pids.append(pid)
        return pid

    def terminate(self, pid):
        """Record a process termination."""
        self.calls.append(("terminate", pid))


class FakeStatusClient:
    """Return a fixed aggregate status and record the queried replica URLs."""

    def __init__(self, payload):
        """Store the fixed status payload for this fake cluster."""
        self.payload = payload
        self.urls = None
        self.closed = False

    def __call__(self, urls, **kwargs):
        """Act as a client factory accepting NativeRaftCluster options."""
        del kwargs
        self.urls = dict(urls)
        return self

    def status(self):
        """Return the configured aggregate status payload."""
        return self.payload

    def close(self):
        """Mark the fake client as closed."""
        self.closed = True


def healthy_statuses(count=5, leader="n0", term=4, applied=12):
    """Build a native status snapshot with ``count`` reachable replicas."""
    replicas = {}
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
    cluster = load_cluster_config(path)

    warnings = validate_cluster(cluster)

    assert any("host-a" in warning and "3" in warning for warning in warnings)

    cluster.replicas["n0"].tls_cert_file.unlink()
    with pytest.raises(CtlError, match="certificate"):
        validate_cluster(cluster)


def test_validate_cluster_rejects_colocated_replicas_in_production(tmp_path):
    """Verify production placement requires one replica on each node."""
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
    cluster = load_cluster_config(path)

    with pytest.raises(CtlError, match="one replica per node"):
        validate_cluster(cluster)


def test_validate_cluster_rejects_colocated_apis_in_production(tmp_path):
    """Verify production placement requires three distinct API nodes."""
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
    cluster = load_cluster_config(path)

    with pytest.raises(CtlError, match="3 distinct nodes"):
        validate_cluster(cluster)


def test_up_and_down_only_touch_replicas_assigned_to_the_host(tmp_path):
    """Verify host selection, dry-run output and Docker restart policy."""
    cluster = load_cluster_config(write_cluster(tmp_path))
    runner = FakeRunner()

    lines = up_host(
        cluster,
        "host-a",
        runtime="docker",
        runner=runner,
        dry_run=True,
    )

    assert runner.calls == []
    joined = "\n".join(lines)
    assert "sdcal-replica-n0" in joined
    assert "sdcal-replica-n1" in joined
    assert "sdcal-replica-n2" not in joined
    assert "--restart unless-stopped" in joined

    executed = up_host(
        cluster,
        "host-a",
        runtime="docker",
        runner=runner,
        dry_run=False,
    )
    assert len(runner.calls) == 2
    assert all(call[0] == "run" for call in runner.calls)
    assert executed
    assert all("sdcal-replica-n0" in " ".join(line.split()) or
               "sdcal-replica-n1" in " ".join(line.split())
               for line in executed)

    down = down_host(
        cluster,
        "host-a",
        runtime="docker",
        runner=runner,
        dry_run=True,
    )
    assert "-f" in " ".join(down)
    assert any("sdcal-replica-n0" in line for line in down)
    assert any("sdcal-replica-n1" in line for line in down)
    assert not any("sdcal-replica-n2" in line for line in down)

    native = up_host(
        cluster,
        "host-a",
        runtime="native",
        runner=runner,
        dry_run=True,
    )
    native_text = "\n".join(native)
    assert "server.cmd.sdcal_replica" in native_text
    assert "--id n0" in native_text
    assert "--id n2" not in native_text


def test_docker_and_systemd_render_commands_without_exposing_secrets(tmp_path):
    """Verify command renderers include identity and safe restart policy."""
    cluster = load_cluster_config(write_cluster(tmp_path))

    command = docker_run_command(cluster, "n0")
    assert command[:4] == ["docker", "run", "-d", "--restart"]
    assert command[4] == "unless-stopped"
    assert "--name" in command
    assert command[command.index("--name") + 1] == "sdcal-replica-n0"
    assert "-p" not in command and "--publish" not in command
    assert "--config" in command and "--id" in command
    assert command[-4:] == ["--config", str(cluster.source), "--id", "n0"]
    assert sys.executable not in command
    assert command[-2:] == ["--id", "n0"]
    assert "ctl-internal-token" not in " ".join(command)
    assert "PRIVATE KEY" not in " ".join(command)

    unit = systemd_unit(cluster, "n0")
    assert "ExecStart=" in unit
    assert "server.cmd.sdcal_replica" in unit
    assert "--config" in unit and "--id n0" in unit
    assert "Restart=on-failure" in unit
    assert "ctl-internal-token" not in unit
    assert "PRIVATE KEY" not in unit


def test_status_reports_leader_term_applied_and_all_replica_views(tmp_path):
    """Verify status queries every replica and formats consensus facts."""
    cluster = load_cluster_config(write_cluster(tmp_path))
    payload = healthy_statuses(5, leader="n0", term=4, applied=12)
    client = FakeStatusClient(payload)

    snapshot = get_status(cluster, client_factory=client)

    assert client.closed is True
    assert set(client.urls) == set(cluster.replicas)
    assert snapshot["leader_id"] == "n0"
    assert snapshot["term"] == 4
    assert snapshot["applied_index"] == 12
    assert snapshot["alive_replicas"] == ["n0", "n1", "n2", "n3", "n4"]
    assert snapshot["expected_replicas"] == 5

    text = format_status(snapshot)
    assert "leader=n0" in text
    assert "term=4" in text
    assert "applied_index=12" in text
    assert "alive=5/5" in text
    for node_id in ("n0", "n1", "n2", "n3", "n4"):
        assert node_id in text


def test_rolling_restart_refuses_when_quorum_would_be_lost(tmp_path):
    """Verify a restart that would leave only two healthy replicas is refused."""
    cluster = load_cluster_config(write_cluster(tmp_path))
    runner = FakeRunner()
    provider = lambda: healthy_statuses(3, leader="n0", term=4)

    with pytest.raises(CtlError, match="quorum|healthy"):
        rolling_restart(
            cluster,
            host="host-a",
            runtime="docker",
            runner=runner,
            status_provider=provider,
            dry_run=False,
        )

    assert runner.calls == []


def test_rolling_restart_dry_run_restarts_one_at_a_time_followers_first(
    tmp_path,
):
    """Verify rolling order avoids the leader first and prints each step."""
    cluster = load_cluster_config(write_cluster(tmp_path))
    runner = FakeRunner()
    provider = lambda: healthy_statuses(5, leader="n0", term=4)

    lines = rolling_restart(
        cluster,
        host="host-a",
        runtime="docker",
        runner=runner,
        status_provider=provider,
        dry_run=True,
    )

    assert runner.calls == []
    assert len(lines) == 2
    assert "sdcal-replica-n1" in lines[0]
    assert "sdcal-replica-n0" in lines[1]


def test_rolling_restart_executes_followers_then_leader(tmp_path):
    """Verify executed restarts call Docker in follower-first order."""
    cluster = load_cluster_config(write_cluster(tmp_path))
    runner = FakeRunner()
    provider = lambda: healthy_statuses(5, leader="n0", term=4)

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

    assert runner.calls == [
        ("run", ["docker", "restart", "sdcal-replica-n1"]),
        ("run", ["docker", "restart", "sdcal-replica-n0"]),
    ]
    assert "sdcal-replica-n1" in lines[0]
    assert "sdcal-replica-n0" in lines[1]


def test_probe_measures_rtt_and_suggests_profile(tmp_path):
    """Verify probe statistics and profile thresholds."""
    cluster = load_cluster_config(write_cluster(tmp_path))
    samples = iter([1.0, 2.0, 3.0])

    result = probe_cluster(
        cluster,
        samples=3,
        timeout=0.5,
        rtt_func=lambda spec, timeout: next(samples),
    )

    assert result["samples"] == 3
    assert result["profile"] == "lan"
    assert result["p50_ms"] == 2.0
    assert result["p99_ms"] == 3.0
    assert suggest_profile([0.5, 0.6, 0.4]) == "local"
    assert suggest_profile([3.0, 5.0, 2.0]) == "lan"
    assert suggest_profile([80.0, 120.0, 60.0]) == "wan"


def run_cli(*args):
    """Run the operator CLI as a subprocess from the repository root."""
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
    path = write_cluster(tmp_path)
    cluster = load_cluster_config(path)
    cluster.api_tokens_file.write_text(
        json.dumps({"alice": ["b" * 40, "c" * 41]}), encoding="utf-8"
    )

    warnings = validate_cluster(cluster)
    assert any("host-b" in warning for warning in warnings)

    cluster.auth_secret_file.write_text("too-short", encoding="utf-8")
    with pytest.raises(CtlError, match="auth secret"):
        validate_cluster(cluster)


def test_native_container_images_install_yaml_dependency():
    """Verify Docker commands can load cluster.yaml inside both images."""
    repo_root = Path(__file__).resolve().parents[2]
    for name in ("Dockerfile.replica", "Dockerfile.api-native"):
        text = (repo_root / "deploy" / name).read_text(encoding="utf-8")
        assert "PyYAML" in text


def test_cli_validate_reports_placement_warnings_and_missing_files(tmp_path):
    """Verify validate output and its non-zero exit for missing material."""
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
    cluster = load_cluster_config(path)

    result = run_cli("validate", "--config", str(path))

    assert result.returncode == 0, result.stderr
    assert "host-a" in result.stdout
    assert "3" in result.stdout
    assert "5 replicas" in result.stdout

    cluster.replicas["n0"].tls_cert_file.unlink()
    failed = run_cli("validate", "--config", str(path))
    assert failed.returncode != 0
    assert "certificate" in (failed.stdout + failed.stderr)


def test_cli_dry_run_up_down_and_render_without_host_changes(tmp_path):
    """Verify the CLI renders safe commands and scopes dry-run host actions."""
    path = write_cluster(tmp_path)
    config = str(path)

    up_docker = run_cli(
        "up", "--config", config, "--host", "host-a",
        "--runtime", "docker", "--dry-run",
    )
    assert up_docker.returncode == 0, up_docker.stderr
    assert "sdcal-replica-n0" in up_docker.stdout
    assert "sdcal-replica-n1" in up_docker.stdout
    assert "sdcal-replica-n2" not in up_docker.stdout
    assert "--restart unless-stopped" in up_docker.stdout

    up_native = run_cli(
        "up", "--config", config, "--host", "host-a",
        "--runtime", "native", "--dry-run",
    )
    assert up_native.returncode == 0, up_native.stderr
    assert "server.cmd.sdcal_replica" in up_native.stdout
    assert "--id n0" in up_native.stdout
    assert "--id n2" not in up_native.stdout

    down = run_cli(
        "down", "--config", config, "--host", "host-a",
        "--runtime", "docker", "--dry-run",
    )
    assert down.returncode == 0, down.stderr
    assert "docker rm -f sdcal-replica-n0" in down.stdout
    assert "sdcal-replica-n2" not in down.stdout

    unit = run_cli(
        "render", "--config", config, "--id", "n2",
        "--format", "systemd",
    )
    assert unit.returncode == 0, unit.stderr
    assert "ExecStart=" in unit.stdout
    assert "server.cmd.sdcal_replica" in unit.stdout
    assert "--id n2" in unit.stdout

    docker = run_cli(
        "render", "--config", config, "--id", "n2",
        "--format", "docker-run",
    )
    assert docker.returncode == 0, docker.stderr
    assert "docker run" in docker.stdout
    assert "sdcal-replica-n2" in docker.stdout
    assert "--restart unless-stopped" in docker.stdout
    assert "--id n2" in docker.stdout


def test_system_runner_terminate_waits_for_graceful_exit():
    """Verify down/restart return only after the replica process exits."""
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
    child = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        text=True,
    )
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
    script = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "print('ready', flush=True)\n"
        "while True:\n"
        "    time.sleep(0.05)\n"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        with pytest.raises(CtlError, match="did not stop"):
            SystemRunner().terminate(child.pid, timeout=0.2)
    finally:
        child.kill()
        child.wait(timeout=5.0)
