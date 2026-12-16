"""Tests for the native Docker deployment scripts and image definitions."""

import importlib.util
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY = REPO_ROOT / "deploy"


def _write_executable(path: Path, body: str) -> None:
    """Create a small executable helper script for a deployment test."""
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _docker_log(path: Path) -> list:
    """Read the JSON-lines command log written by the fake Docker binary."""
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


@pytest.fixture
def fake_bin(tmp_path: Path):
    """Install fake docker and curl executables that log their arguments."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker_log = tmp_path / "docker.log"
    curl_log = tmp_path / "curl.log"
    _write_executable(
        bin_dir / "docker",
        f"""#!{sys.executable}
import json
import os
import sys

args = sys.argv[1:]
with open({str(docker_log)!r}, "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\\n")
if args[:1] == ["inspect"] and "-f" in args:
    fmt = args[args.index("-f") + 1]
    if "State.Status" in fmt:
        print("running")
    elif "Health" in fmt:
        print("healthy")
    elif "State.Running" in fmt:
        print("true")
    sys.exit(0)
if args[:1] == ["ps"] and "--filter" in args:
    filt = args[args.index("--filter") + 1]
    if filt.startswith("name=^/") and filt.endswith("$"):
        print("id-" + filt[len("name=^/"):-1])
    sys.exit(0)
sys.exit(0)
""",
    )
    _write_executable(
        bin_dir / "curl",
        f"""#!/usr/bin/env bash
echo "$*" >> {str(curl_log)!r}
exit 0
""",
    )
    return bin_dir, docker_log, curl_log


def _script_env(bin_dir: Path, **overrides: str) -> dict:
    """Build an isolated environment for a deployment script test."""
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
        "SDCAL_AUTH_SECRET": "s" * 48,
        "SDCAL_INTERNAL_TOKEN": "t" * 48,
        "SDCAL_API_TOKENS": json.dumps({"alice": "a" * 40}),
        "SDCAL_SKIP_BUILD": "0",
    }
    env.update(overrides)
    return env


def _run_script(
    script: Path, bin_dir: Path, **overrides: str
) -> subprocess.CompletedProcess:
    """Run a deployment shell script with the fake Docker environment."""
    return subprocess.run(
        ["bash", str(script)],
        cwd=REPO_ROOT,
        env=_script_env(bin_dir, **overrides),
        capture_output=True,
        text=True,
        check=False,
    )


def _joined_options(command: list, option: str) -> list:
    """Return every value passed after an option to a docker command."""
    values = []
    for index, arg in enumerate(command):
        if arg == option and index + 1 < len(command):
            values.append(command[index + 1])
    return values


def test_native_dockerfiles_exclude_ray_and_define_native_healthchecks():
    """Verify native images install no Ray and start the native entrypoints."""
    replica = (DEPLOY / "Dockerfile.replica").read_text(encoding="utf-8")
    api = (DEPLOY / "Dockerfile.api-native").read_text(encoding="utf-8")

    for dockerfile in (replica, api):
        non_comment = "\n".join(
            line
            for line in dockerfile.splitlines()
            if not line.lstrip().startswith("#")
        )
        assert "ray[client]" not in non_comment
        assert "pip install" in non_comment
        assert "pip install -e" not in non_comment
        assert "HEALTHCHECK" in non_comment

    assert "server.cmd.sdcal_replica" in replica
    assert "--runtime=native" in api
    assert "server.cmd.sdcald" in api
    assert "EXPOSE 8090" in replica
    assert "EXPOSE 8080" in api


def test_up_native_provisions_five_replicas_and_three_apis_without_ray(
    fake_bin,
):
    """Verify the native deployment has the T8 topology and no Ray services."""
    bin_dir, docker_log, curl_log = fake_bin
    result = _run_script(DEPLOY / "up-native.sh", bin_dir)

    assert result.returncode == 0, result.stderr
    commands = _docker_log(docker_log)

    builds = [command for command in commands if command[:1] == ["build"]]
    assert any(
        any("Dockerfile.replica" in arg for arg in command)
        for command in builds
    )
    assert any(
        any("Dockerfile.api-native" in arg for arg in command)
        for command in builds
    )

    runs = [command for command in commands if command[:1] == ["run"]]
    assert len(runs) == 8
    by_name = {
        command[command.index("--name") + 1]: command for command in runs
    }
    expected_names = {
        *(f"sdcal-replica-{index}" for index in range(1, 6)),
        *(f"sdcal-api-{index}" for index in range(1, 4)),
    }
    assert set(by_name) == expected_names

    peers = {
        f"n{index}": f"http://sdcal-replica-{index + 1}:8090"
        for index in range(5)
    }
    peers_json = json.dumps(peers, sort_keys=True)

    for index in range(1, 6):
        command = by_name[f"sdcal-replica-{index}"]
        assert _joined_options(command, "--restart") == ["unless-stopped"]
        assert _joined_options(command, "--network") == ["sdcal"]
        assert "-p" not in command
        assert "--publish" not in command
        assert _joined_options(command, "-v") == [
            f"sdcal-data-{index}:/app/data"
        ]
        env = {
            value.split("=", 1)[0]: value.split("=", 1)[1]
            for value in _joined_options(command, "-e")
            if "=" in value
        }
        assert env["SDCAL_REPLICA_ID"] == f"n{index - 1}"
        assert env["SDCAL_REPLICA_HOST"] == "0.0.0.0"
        assert env["SDCAL_REPLICA_PORT"] == "8090"
        assert env["SDCAL_REPLICA_DATA_DIR"] == "/app/data/raft"
        assert env["SDCAL_REPLICA_PEERS"] == peers_json
        assert env["SDCAL_INTERNAL_TOKEN"] == "t" * 48
        assert command[-1] == "sdcal-native:local-replica"

    for index in range(1, 4):
        command = by_name[f"sdcal-api-{index}"]
        assert _joined_options(command, "--restart") == ["unless-stopped"]
        assert _joined_options(command, "--network") == ["sdcal"]
        assert _joined_options(command, "-p") == [f"{8080 + index}:8080"]
        env = {
            value.split("=", 1)[0]: value.split("=", 1)[1]
            for value in _joined_options(command, "-e")
            if "=" in value
        }
        assert env["SDCAL_RAFT_PEERS"] == peers_json
        assert env["SDCAL_INTERNAL_TOKEN"] == "t" * 48
        assert env["SDCAL_AUTH_SECRET"] == "s" * 48
        assert env["SDCAL_API_TOKENS"] == json.dumps({"alice": "a" * 40})
        assert command[-1] == "sdcal-native:local-api"

    flat = [" ".join(command) for command in commands]
    assert not any("ray-head" in line or "ray-worker" in line for line in flat)
    assert not any(token.startswith("RAY_") for line in flat for token in line.split())

    curls = curl_log.read_text(encoding="utf-8")
    for port in (8081, 8082, 8083):
        assert f"localhost:{port}/ready" in curls


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"SDCAL_AUTH_SECRET": ""}, "SDCAL_AUTH_SECRET"),
        ({"SDCAL_REPLICAS": "2"}, "SDCAL_REPLICAS"),
    ],
)
def test_up_native_validates_required_settings(
    fake_bin, overrides, message
):
    """Verify the native script rejects a missing secret or tiny quorum."""
    bin_dir, docker_log, _ = fake_bin
    result = _run_script(DEPLOY / "up-native.sh", bin_dir, **overrides)

    assert result.returncode != 0
    assert message in result.stderr
    assert not any(
        command[:1] == ["run"] for command in _docker_log(docker_log)
    )


def test_stop_removes_native_replicas_and_keeps_ray_cleanup(fake_bin):
    """Verify stop.sh also removes the native replica containers."""
    bin_dir, docker_log, _ = fake_bin
    result = _run_script(DEPLOY / "stop.sh", bin_dir)

    assert result.returncode == 0, result.stderr
    commands = _docker_log(docker_log)
    removed = {
        command[command.index("-f") + 1]
        for command in commands
        if command[:2] == ["rm", "-f"] and "-f" in command
    }
    for index in range(1, 6):
        assert f"id-sdcal-replica-{index}" in removed
        assert f"id-ray-worker-{index}" in removed
    for index in range(1, 4):
        assert f"id-sdcal-api-{index}" in removed
    assert "id-ray-head" in removed


def test_down_removes_native_replicas_and_volumes(fake_bin):
    """Verify down.sh includes native replicas while keeping data volumes."""
    bin_dir, docker_log, _ = fake_bin
    result = _run_script(DEPLOY / "down.sh", bin_dir)

    assert result.returncode == 0, result.stderr
    commands = _docker_log(docker_log)
    flat = [" ".join(command) for command in commands]
    for index in range(1, 6):
        assert any(
            command[:2] == ["rm", "-f"]
            and f"sdcal-replica-{index}" in command
            for command in commands
        ), flat
        assert any(
            command[:2] == ["volume", "rm"]
            and f"sdcal-data-{index}" in command
            for command in commands
        ), flat
    for index in range(1, 4):
        assert any(
            command[:2] == ["rm", "-f"]
            and f"sdcal-api-{index}" in command
            for command in commands
        ), flat
    assert any(
        command[:2] == ["network", "rm"] and "sdcal" in command
        for command in commands
    ), flat


def _load_verify_module(monkeypatch, runtime=None):
    """Load deploy/verify_cluster.py in isolation with a chosen runtime env."""
    monkeypatch.setenv("SDCAL_NETWORK", "sdcal")
    monkeypatch.setenv("SDCAL_WORKERS", "5")
    monkeypatch.setenv("SDCAL_APIS", "3")
    monkeypatch.setenv("SDCAL_REPLICAS", "5")
    if runtime is None:
        monkeypatch.delenv("SDCAL_RUNTIME", raising=False)
    else:
        monkeypatch.setenv("SDCAL_RUNTIME", runtime)
    spec = importlib.util.spec_from_file_location(
        "verify_cluster_under_test", DEPLOY / "verify_cluster.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _native_container(name, env=None, port_bindings=None):
    """Build a minimal docker-inspect document for a native container."""
    return {
        "Name": f"/{name}",
        "State": {"Running": True, "Health": {"Status": "healthy"}},
        "NetworkSettings": {"Networks": {"sdcal": {}}, "Ports": {}},
        "Config": {"Env": env or []},
        "HostConfig": {"PortBindings": port_bindings or {}},
    }


def _native_status():
    """Return a healthy native /v1/status payload."""
    replicas = {
        f"n{index}": {
            "role": "leader" if index == 0 else "follower",
            "term": 1,
            "leader_id": "n0",
            "last_applied": 3,
        }
        for index in range(5)
    }
    return {
        "service": "sdcal-calendario",
        "middleware": "native",
        "leader_id": "n0",
        "replicas": replicas,
        "expected_replicas": 5,
        "alive_replicas": 5,
        "quorum_size": 3,
        "quorum_available": True,
        "applied_index": 3,
    }


def test_verify_cluster_detects_and_verifies_the_native_topology(monkeypatch):
    """Verify plain verify_cluster.py accepts a running native deployment."""
    module = _load_verify_module(monkeypatch)
    monkeypatch.setattr(
        module,
        "container_exists",
        lambda name: name == "sdcal-replica-1",
    )
    containers = {}
    for index in range(1, 6):
        containers[f"sdcal-replica-{index}"] = _native_container(
            f"sdcal-replica-{index}"
        )
    env = ["SDCAL_API_TOKENS=" + json.dumps({"alice": "a" * 40})]
    for index in range(1, 4):
        containers[f"sdcal-api-{index}"] = _native_container(
            f"sdcal-api-{index}",
            env=env,
            port_bindings={
                "8080/tcp": [
                    {"HostIp": "", "HostPort": str(8080 + index)}
                ]
            },
        )

    docker_calls = []

    def fake_docker(*args):
        """Return inspect JSON and fail if the Ray CLI is invoked."""
        docker_calls.append(args)
        if args[0] == "inspect":
            names = args[1:]
            return json.dumps([containers[name] for name in names])
        raise AssertionError(f"unexpected docker call: {args}")

    api_calls = []

    def fake_api(port, path, token=None):
        """Return healthy native readiness and status responses."""
        api_calls.append((port, path, token))
        if path == "/ready":
            return {"status": "ready"}
        assert path == "/v1/status"
        assert token == "a" * 40
        return _native_status()

    monkeypatch.setattr(module, "docker", fake_docker)
    monkeypatch.setattr(module, "api_request", fake_api)

    module.main()

    assert {port for port, path, _ in api_calls if path == "/ready"} == {
        8081,
        8082,
        8083,
    }
    assert docker_calls[0][0] == "inspect"
    assert set(docker_calls[0][1:]) == set(containers)


def test_verify_cluster_rejects_published_replica_ports(monkeypatch):
    """Verify native replica ports must stay internal to the Docker network."""
    module = _load_verify_module(monkeypatch, runtime="native")
    containers = {}
    for index in range(1, 6):
        bindings = {}
        if index == 1:
            bindings = {
                "8090/tcp": [{"HostIp": "", "HostPort": "8090"}]
            }
        containers[f"sdcal-replica-{index}"] = _native_container(
            f"sdcal-replica-{index}", port_bindings=bindings
        )
    env = ["SDCAL_API_TOKENS=" + json.dumps({"alice": "a" * 40})]
    for index in range(1, 4):
        containers[f"sdcal-api-{index}"] = _native_container(
            f"sdcal-api-{index}", env=env
        )

    monkeypatch.setattr(module, "container_exists", lambda name: True)
    monkeypatch.setattr(
        module,
        "docker",
        lambda *args: json.dumps([containers[name] for name in args[1:]]),
    )
    monkeypatch.setattr(
        module,
        "api_request",
        lambda port, path, token=None: (
            {"status": "ready"} if path == "/ready" else _native_status()
        ),
    )

    with pytest.raises(SystemExit) as excinfo:
        module.main()

    assert "8090" in str(excinfo.value)


def test_verify_cluster_still_verifies_the_ray_topology(monkeypatch):
    """Verify the Ray deployment remains verifiable until it is removed."""
    module = _load_verify_module(monkeypatch, runtime="ray")
    names = [
        "ray-head",
        *[f"ray-worker-{index}" for index in range(1, 6)],
        *[f"sdcal-api-{index}" for index in range(1, 4)],
    ]
    containers = {}
    containers["ray-head"] = _native_container("ray-head")
    for index in range(1, 6):
        containers[f"ray-worker-{index}"] = _native_container(
            f"ray-worker-{index}"
        )
    env = ["SDCAL_API_TOKENS=" + json.dumps({"alice": "a" * 40})]
    for index in range(1, 4):
        containers[f"sdcal-api-{index}"] = _native_container(
            f"sdcal-api-{index}", env=env
        )

    ray_status = "\n".join(
        ["sdcal-node-head", *[f"sdcal-node-{i}" for i in range(1, 6)]]
    )

    def fake_docker(*args):
        """Return inspect JSON or the Ray resource listing."""
        if args[0] == "inspect":
            return json.dumps([containers[name] for name in args[1:]])
        if args[:2] == ("exec", "-e"):
            return ray_status
        raise AssertionError(f"unexpected docker call: {args}")

    def fake_api(port, path, token=None):
        """Return healthy Ray readiness and status responses."""
        if path == "/ready":
            return {"status": "ready"}
        replicas = {
            f"n{index}": {
                "role": "leader" if index == 0 else "follower",
                "term": 1,
                "leader_id": "n0",
                "last_applied": 3,
                "ray_node_id": f"node-{index}",
                "placement_key": f"resource:sdcal-node-{index + 1}",
            }
            for index in range(5)
        }
        return {
            "service": "sdcal-calendario",
            "middleware": "ray",
            "leader_id": "n0",
            "replicas": replicas,
            "expected_replicas": 5,
            "alive_replicas": 5,
            "quorum_size": 3,
            "quorum_available": True,
            "applied_index": 3,
        }

    monkeypatch.setattr(module, "container_exists", lambda name: True)
    monkeypatch.setattr(module, "docker", fake_docker)
    monkeypatch.setattr(module, "api_request", fake_api)

    module.main()

    assert names
