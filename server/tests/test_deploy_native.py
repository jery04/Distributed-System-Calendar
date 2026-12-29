"""Tests for the native Docker deployment scripts and image definitions."""

import importlib.util  # Imports importlib.util for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import re  # Imports re for implementation support
import stat  # Imports stat for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support

import pytest  # Imports pytest for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY = REPO_ROOT / "deploy"


def _write_executable(path: Path, body: str) -> None:
    """Create a small executable helper script for a deployment test."""
    # 0. Execute the operation
    path.write_text(body, encoding="utf-8")
    # 1. Execute the operation
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _docker_log(path: Path) -> list:
    """Read the JSON-lines command log written by the fake Docker binary."""
    # 0. Apply conditional handling
    if not path.exists():
        return []
    # 1. Return the prepared result
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


@pytest.fixture
def fake_bin(tmp_path: Path):
    """Install fake docker and curl executables that log their arguments."""
    # 0. Update or initialize state
    bin_dir = tmp_path / "bin"
    # 1. Execute the operation
    bin_dir.mkdir()
    # 2. Update or initialize state
    docker_log = tmp_path / "docker.log"
    # 3. Update or initialize state
    curl_log = tmp_path / "curl.log"
    # 4. Execute the operation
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
    # 5. Execute the operation
    _write_executable(
        bin_dir / "curl",
        f"""#!/usr/bin/env bash
echo "$*" >> {str(curl_log)!r}
exit 0
""",
    )
    # 6. Return the prepared result
    return bin_dir, docker_log, curl_log


def _script_env(bin_dir: Path, **overrides: str) -> dict:
    """Build an isolated environment for a deployment script test."""
    # 0. Update or initialize state
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
        "SDCAL_AUTH_SECRET": "s" * 48,
        "SDCAL_INTERNAL_TOKEN": "t" * 48,
        "SDCAL_API_TOKENS": json.dumps({"alice": "a" * 40}),
        "SDCAL_SECRETS_DIR": str(bin_dir.parent / "secrets"),
        "SDCAL_SKIP_BUILD": "0",
    }
    # 1. Execute the operation
    env.update(overrides)
    # 2. Return the prepared result
    return env


def _run_script(
    script: Path, bin_dir: Path, **overrides: str
) -> subprocess.CompletedProcess:
    """Run a deployment shell script with the fake Docker environment."""
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    values = []
    # 1. Iterate through the items
    for index, arg in enumerate(command):
        if arg == option and index + 1 < len(command):
            values.append(command[index + 1])
    # 2. Return the prepared result
    return values


def test_manual_documents_public_and_protected_http_endpoints():
    """Verify docs distinguish public probes from token-protected endpoints."""
    # 0. Update or initialize state
    manual = (DEPLOY / "manual-deployment.md").read_text(encoding="utf-8")

    # 1. Update or initialize state
    replica_start = manual.index("### Replica HTTP endpoints")
    # 2. Update or initialize state
    replica_end = manual.index("\n## ", replica_start)
    # 3. Update or initialize state
    replica_section = manual[replica_start:replica_end]
    # 4. Update or initialize state
    rows = [
        line for line in replica_section.splitlines() if line.startswith("|")
    ]

    # 5. Update or initialize state
    public_row = next(
        row for row in rows if "`GET /health`" in row
    )
    # 6. Validate the expected condition
    assert "`GET /status`" not in public_row
    # 7. Validate the expected condition
    assert "public" in public_row.lower()

    # 8. Update or initialize state
    protected_row = next(
        row for row in rows if "`POST /message`" in row
    )
    # 9. Iterate through the items
    for endpoint in (
        "GET /status",
        "GET /metrics",
        "POST /metrics/reset",
        "POST /message",
        "POST /propose",
        "POST /snapshot",
        "GET /state",
        "GET /accounts",
        "GET /keys",
        "GET /sync",
    ):
        assert f"`{endpoint}`" in protected_row, endpoint
    # 10. Validate the expected condition
    assert "X-SDCAL-Internal-Token" in protected_row
    # 11. Validate the expected condition
    assert "401" in protected_row and "403" in protected_row
    # 12. Validate the expected condition
    assert "SDCAL_INTERNAL_DEV_MODE" in replica_section

    # 13. Update or initialize state
    api_start = manual.index("### API HTTP endpoints")
    # 14. Update or initialize state
    api_end = manual.index("\n## ", api_start)
    # 15. Update or initialize state
    api_section = manual[api_start:api_end]
    # 16. Update or initialize state
    api_rows = [
        line for line in api_section.splitlines() if line.startswith("|")
    ]
    # 17. Update or initialize state
    api_public = next(row for row in api_rows if "`GET /health`" in row)
    # 18. Validate the expected condition
    assert "`GET /ready`" in api_public
    # 19. Validate the expected condition
    assert "`POST /v1/auth/register`" in api_public
    # 20. Validate the expected condition
    assert "`POST /v1/auth/login`" in api_public
    # 21. Update or initialize state
    auth_row = next(row for row in api_rows if "`GET /v1/status`" in row)
    # 22. Iterate through the items
    for path in (
        "GET /v1/auth/me",
        "POST /v1/users/validate",
        "POST /v1/keys",
        "POST /v1/commands",
        "POST /v1/command",
        "GET /v1/status",
        "GET /v1/kv/{key}",
        "GET /v1/availability",
        "GET /v1/conflicts",
        "GET /v1/sync",
    ):
        assert f"`{path}`" in auth_row, path
    # 23. Validate the expected condition
    assert "Bearer" in auth_row


def test_demo_command_works_when_only_alice_is_configured(monkeypatch):
    """Verify the documented alice-only setup can run demo.sh's command."""
    # 0. Load required implementation dependencies
    from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

    # 1. Load required implementation dependencies
    from server.ray_app import api  # Imports api from server.ray_app for implementation support
    # 2. Load required implementation dependencies
    from server.ray_app.coordinator import Coordinator  # Imports Coordinator from server.ray_app.coordinator for implementation support

    # 3. Update or initialize state
    script = (DEPLOY / "demo.sh").read_text(encoding="utf-8")
    # 4. Update or initialize state
    match = re.search(r"^COMMAND='([^']+)'$", script, re.MULTILINE)
    # 5. Validate the expected condition
    assert match, "demo.sh must define COMMAND"
    # 6. Update or initialize state
    command = json.loads(match.group(1))

    # 7. Execute the operation
    monkeypatch.setenv("SDCAL_AUTH_SECRET", "s" * 48)
    # 8. Execute the operation
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"alice": "a" * 40}))
    # 9. Execute the operation
    monkeypatch.setattr(api, "local_coordinator", Coordinator())
    # 10. Execute the operation
    api.set_cluster(None)
    # 11. Update or initialize state
    response = TestClient(api.app).post(
        "/v1/commands",
        json=command,
        headers={"Authorization": "Bearer " + "a" * 40},
    )

    # 12. Validate the expected condition
    assert response.status_code == 200, response.text


def test_ray_runtime_artifacts_and_dependency_are_removed():
    """Verify Ray deployment files and dependency are deleted."""
    # 0. Iterate through the items
    for name in (
        "Dockerfile",
        "Dockerfile.api",
        "Dockerfile.worker",
        "ray-head.sh",
        "ray-worker.sh",
        "up.sh",
    ):
        assert not (DEPLOY / name).exists(), name
    # 1. Update or initialize state
    pyproject = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    # 2. Validate the expected condition
    assert "ray[client]" not in pyproject
    # 3. Validate the expected condition
    assert not re.search(r'^\s*["\']ray', pyproject, re.M)
    # 4. Update or initialize state
    start = (REPO_ROOT / "start.ps1").read_text(encoding="utf-8")
    # 5. Validate the expected condition
    assert "deploy/up-native.sh" in start
    # 6. Validate the expected condition
    assert "deploy/up.sh" not in start
    # 7. Validate the expected condition
    assert "sdcal-ray" not in start
    # 8. Validate the expected condition
    assert 'sdcal-native:local' in start
    # 9. Validate the expected condition
    assert '"-replica", "-api"' in start


def test_native_dockerfiles_exclude_ray_and_define_native_healthchecks():
    """Verify native images install no Ray and start the native entrypoints."""
    # 0. Update or initialize state
    replica = (DEPLOY / "Dockerfile.replica").read_text(encoding="utf-8")
    # 1. Update or initialize state
    api = (DEPLOY / "Dockerfile.api-native").read_text(encoding="utf-8")

    # 2. Iterate through the items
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

    # 3. Validate the expected condition
    assert "server.cmd.sdcal_replica" in replica
    # 4. Validate the expected condition
    assert "--runtime=native" in api
    # 5. Validate the expected condition
    assert "server.cmd.sdcald" in api
    # 6. Validate the expected condition
    assert "EXPOSE 8090" in replica
    # 7. Validate the expected condition
    assert "EXPOSE 8080" in api


def test_up_native_provisions_five_replicas_and_three_apis_without_ray(
    fake_bin,
):
    """Verify the native deployment has the T8 topology and no Ray services."""
    # 0. Update or initialize state
    bin_dir, docker_log, curl_log = fake_bin
    # 1. Update or initialize state
    result = _run_script(DEPLOY / "up-native.sh", bin_dir)

    # 2. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 3. Update or initialize state
    commands = _docker_log(docker_log)

    # 4. Update or initialize state
    builds = [command for command in commands if command[:1] == ["build"]]
    # 5. Validate the expected condition
    assert any(
        any("Dockerfile.replica" in arg for arg in command)
        for command in builds
    )
    # 6. Validate the expected condition
    assert any(
        any("Dockerfile.api-native" in arg for arg in command)
        for command in builds
    )

    # 7. Update or initialize state
    runs = [command for command in commands if command[:1] == ["run"]]
    # 8. Validate the expected condition
    assert len(runs) == 8
    # 9. Update or initialize state
    by_name = {
        command[command.index("--name") + 1]: command for command in runs
    }
    # 10. Update or initialize state
    expected_names = {
        *(f"sdcal-replica-{index}" for index in range(1, 6)),
        *(f"sdcal-api-{index}" for index in range(1, 4)),
    }
    # 11. Validate the expected condition
    assert set(by_name) == expected_names

    # 12. Update or initialize state
    peers = {
        f"n{index}": f"http://sdcal-replica-{index + 1}:8090"
        for index in range(5)
    }
    # 13. Update or initialize state
    peers_json = json.dumps(peers, sort_keys=True)

    # 14. Iterate through the items
    for index in range(1, 6):
        command = by_name[f"sdcal-replica-{index}"]
        assert _joined_options(command, "--restart") == ["unless-stopped"]
        assert _joined_options(command, "--network") == ["sdcal"]
        assert "-p" not in command
        assert "--publish" not in command
        volumes = _joined_options(command, "-v")
        assert f"sdcal-data-{index}:/app/data" in volumes
        assert any(
            volume.endswith(":/run/secrets/data-encryption.key:ro")
            for volume in volumes
        )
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
        assert env["SDCAL_DATA_ENCRYPTION_KEY_FILE"] == (
            "/run/secrets/data-encryption.key"
        )
        assert command[-1] == "sdcal-native:local-replica"

    # 15. Update or initialize state
    key_file = bin_dir.parent / "secrets" / "data-encryption.key"
    # 16. Validate the expected condition
    assert key_file.exists()
    # 17. Validate the expected condition
    assert stat.S_IMODE(key_file.stat().st_mode) & 0o077 == 0

    # 18. Iterate through the items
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
        assert env["SDCAL_ALLOW_INSECURE_HTTP"] == "1"
        assert command[-1] == "sdcal-native:local-api"

    # 19. Update or initialize state
    flat = [" ".join(command) for command in commands]
    # 20. Validate the expected condition
    assert not any("ray-head" in line or "ray-worker" in line for line in flat)
    # 21. Validate the expected condition
    assert not any(token.startswith("RAY_") for line in flat for token in line.split())

    # 22. Update or initialize state
    curls = curl_log.read_text(encoding="utf-8")
    # 23. Iterate through the items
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
    # 0. Update or initialize state
    bin_dir, docker_log, _ = fake_bin
    # 1. Update or initialize state
    result = _run_script(DEPLOY / "up-native.sh", bin_dir, **overrides)

    # 2. Validate the expected condition
    assert result.returncode != 0
    # 3. Validate the expected condition
    assert message in result.stderr
    # 4. Validate the expected condition
    assert not any(
        command[:1] == ["run"] for command in _docker_log(docker_log)
    )


def test_stop_removes_native_replicas_and_apis(fake_bin):
    """Verify stop.sh removes native containers without legacy cleanup."""
    # 0. Update or initialize state
    bin_dir, docker_log, _ = fake_bin
    # 1. Update or initialize state
    result = _run_script(DEPLOY / "stop.sh", bin_dir)

    # 2. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 3. Update or initialize state
    commands = _docker_log(docker_log)
    # 4. Update or initialize state
    removed = {
        command[command.index("-f") + 1]
        for command in commands
        if command[:2] == ["rm", "-f"] and "-f" in command
    }
    # 5. Iterate through the items
    for index in range(1, 6):
        assert f"id-sdcal-replica-{index}" in removed
    # 6. Iterate through the items
    for index in range(1, 4):
        assert f"id-sdcal-api-{index}" in removed
    # 7. Validate the expected condition
    assert not any("ray" in name for name in removed)


def test_down_removes_native_replicas_and_volumes(fake_bin):
    """Verify down.sh includes native replicas while keeping data volumes."""
    # 0. Update or initialize state
    bin_dir, docker_log, _ = fake_bin
    # 1. Update or initialize state
    result = _run_script(DEPLOY / "down.sh", bin_dir)

    # 2. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 3. Update or initialize state
    commands = _docker_log(docker_log)
    # 4. Update or initialize state
    flat = [" ".join(command) for command in commands]
    # 5. Iterate through the items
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
    # 6. Iterate through the items
    for index in range(1, 4):
        assert any(
            command[:2] == ["rm", "-f"]
            and f"sdcal-api-{index}" in command
            for command in commands
        ), flat
    # 7. Validate the expected condition
    assert any(
        command[:2] == ["network", "rm"] and "sdcal" in command
        for command in commands
    ), flat
    # 8. Validate the expected condition
    assert not any("ray-" in line or "sdcal-gcs-data" in line for line in flat)


def _load_verify_module(monkeypatch, runtime=None):
    """Load deploy/verify_cluster.py in isolation with a chosen runtime env."""
    # 0. Execute the operation
    monkeypatch.setenv("SDCAL_NETWORK", "sdcal")
    # 1. Execute the operation
    monkeypatch.setenv("SDCAL_APIS", "3")
    # 2. Execute the operation
    monkeypatch.setenv("SDCAL_REPLICAS", "5")
    # 3. Apply conditional handling
    if runtime is None:
        monkeypatch.delenv("SDCAL_RUNTIME", raising=False)
    else:
        monkeypatch.setenv("SDCAL_RUNTIME", runtime)
    # 4. Update or initialize state
    spec = importlib.util.spec_from_file_location(
        "verify_cluster_under_test", DEPLOY / "verify_cluster.py"
    )
    # 5. Update or initialize state
    module = importlib.util.module_from_spec(spec)
    # 6. Execute the operation
    spec.loader.exec_module(module)
    # 7. Return the prepared result
    return module


def _native_container(name, env=None, port_bindings=None):
    """Build a minimal docker-inspect document for a native container."""
    # 0. Return the prepared result
    return {
        "Name": f"/{name}",
        "State": {"Running": True, "Health": {"Status": "healthy"}},
        "NetworkSettings": {"Networks": {"sdcal": {}}, "Ports": {}},
        "Config": {"Env": env or []},
        "HostConfig": {"PortBindings": port_bindings or {}},
    }


def _native_status():
    """Return a healthy native /v1/status payload."""
    # 0. Update or initialize state
    replicas = {
        f"n{index}": {
            "role": "leader" if index == 0 else "follower",
            "term": 1,
            "leader_id": "n0",
            "last_applied": 3,
        }
        for index in range(5)
    }
    # 1. Return the prepared result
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


def test_verify_cluster_verifies_the_native_topology(monkeypatch):
    """Verify plain verify_cluster.py accepts a running native deployment."""
    # 0. Update or initialize state
    module = _load_verify_module(monkeypatch)
    # 1. Update or initialize state
    containers = {}
    # 2. Iterate through the items
    for index in range(1, 6):
        containers[f"sdcal-replica-{index}"] = _native_container(
            f"sdcal-replica-{index}"
        )
    # 3. Update or initialize state
    env = ["SDCAL_API_TOKENS=" + json.dumps({"alice": "a" * 40})]
    # 4. Iterate through the items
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

    # 5. Update or initialize state
    docker_calls = []

    # 6. Define a supporting implementation
    def fake_docker(*args):
        """Return inspect JSON and reject unexpected Docker commands."""
        # 0. Execute the operation
        docker_calls.append(args)
        # 1. Apply conditional handling
        if args[0] == "inspect":
            names = args[1:]
            return json.dumps([containers[name] for name in names])
        # 2. Report the error condition
        raise AssertionError(f"unexpected docker call: {args}")

    # 7. Update or initialize state
    api_calls = []

    # 8. Define a supporting implementation
    def fake_api(port, path, token=None):
        """Return healthy native readiness and status responses."""
        # 0. Execute the operation
        api_calls.append((port, path, token))
        # 1. Apply conditional handling
        if path == "/ready":
            return {"status": "ready"}
        # 2. Validate the expected condition
        assert path == "/v1/status"
        # 3. Validate the expected condition
        assert token == "a" * 40
        # 4. Return the prepared result
        return _native_status()

    # 9. Execute the operation
    monkeypatch.setattr(module, "docker", fake_docker)
    # 10. Execute the operation
    monkeypatch.setattr(module, "api_request", fake_api)

    # 11. Execute the operation
    module.main()

    # 12. Validate the expected condition
    assert {port for port, path, _ in api_calls if path == "/ready"} == {
        8081,
        8082,
        8083,
    }
    # 13. Validate the expected condition
    assert docker_calls[0][0] == "inspect"
    # 14. Validate the expected condition
    assert set(docker_calls[0][1:]) == set(containers)


def test_verify_cluster_rejects_published_replica_ports(monkeypatch):
    """Verify native replica ports must stay internal to the Docker network."""
    # 0. Update or initialize state
    module = _load_verify_module(monkeypatch, runtime="native")
    # 1. Update or initialize state
    containers = {}
    # 2. Iterate through the items
    for index in range(1, 6):
        bindings = {}
        if index == 1:
            bindings = {
                "8090/tcp": [{"HostIp": "", "HostPort": "8090"}]
            }
        containers[f"sdcal-replica-{index}"] = _native_container(
            f"sdcal-replica-{index}", port_bindings=bindings
        )
    # 3. Update or initialize state
    env = ["SDCAL_API_TOKENS=" + json.dumps({"alice": "a" * 40})]
    # 4. Iterate through the items
    for index in range(1, 4):
        containers[f"sdcal-api-{index}"] = _native_container(
            f"sdcal-api-{index}", env=env
        )

    # 5. Execute the operation
    monkeypatch.setattr(
        module,
        "docker",
        lambda *args: json.dumps([containers[name] for name in args[1:]]),
    )
    # 6. Execute the operation
    monkeypatch.setattr(
        module,
        "api_request",
        lambda port, path, token=None: (
            {"status": "ready"} if path == "/ready" else _native_status()
        ),
    )

    # 7. Use resources within a scoped context
    with pytest.raises(SystemExit) as excinfo:
        module.main()

    # 8. Validate the expected condition
    assert "8090" in str(excinfo.value)


def test_verify_cluster_rejects_the_removed_ray_runtime(monkeypatch):
    """Verify the removed Ray runtime cannot be selected for verification."""
    # 0. Update or initialize state
    module = _load_verify_module(monkeypatch, runtime="ray")

    # 1. Validate the expected condition
    assert not hasattr(module, "verify_ray")
    # 2. Use resources within a scoped context
    with pytest.raises(SystemExit) as excinfo:
        module.detect_runtime()

    # 3. Validate the expected condition
    assert "SDCAL_RUNTIME" in str(excinfo.value)
