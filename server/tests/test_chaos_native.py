"""Tests for the chaos scripts adapted to the native eight-container topology."""

import json  # Imports json for implementation support
import os  # Imports os for implementation support
import stat  # Imports stat for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support

import pytest  # Imports pytest for implementation support

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY = REPO_ROOT / "deploy"


def _write_executable(path: Path, body: str) -> None:
    """Describe what _write_executable function does.
    """
    # 0. Execute the operation
    path.write_text(body, encoding="utf-8")
    # 1. Execute the operation
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _fake_cluster(tmp_path: Path):
    """Install fake docker and curl binaries backed by one shared JSON state."""
    # 0. Update or initialize state
    bin_dir = tmp_path / "bin"
    # 1. Execute the operation
    bin_dir.mkdir()
    # 2. Update or initialize state
    state_file = tmp_path / "cluster-state.json"
    # 3. Update or initialize state
    docker_log = tmp_path / "docker.log"
    # 4. Update or initialize state
    curl_log = tmp_path / "curl.log"
    # 5. Execute the operation
    state_file.write_text(
        json.dumps(
            {
                "containers": {},
                "seen_msg_ids": [],
                "seen_uids": [],
            }
        ),
        encoding="utf-8",
    )

    # 6. Execute the operation
    _write_executable(
        bin_dir / "docker",
        f"""#!{sys.executable}
import json
import os
import sys

STATE = {str(state_file)!r}
LOG = {str(docker_log)!r}
args = sys.argv[1:]
with open(LOG, "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\\n")
with open(STATE, encoding="utf-8") as handle:
    state = json.load(handle)
containers = state["containers"]

def save():
    with open(STATE, "w", encoding="utf-8") as handle:
        json.dump(state, handle)

if not args:
    sys.exit(0)
command = args[0]
if command in ("network", "build"):
    sys.exit(0)
if command == "rm":
    for arg in args[1:]:
        if arg == "-f":
            continue
        name = arg[4:] if arg.startswith("id-") else arg
        containers.pop(name, None)
    save()
    sys.exit(0)
if command == "run":
    if "--name" not in args:
        sys.exit(1)
    name = args[args.index("--name") + 1]
    containers[name] = {{"running": True}}
    save()
    sys.exit(0)
if command == "stop":
    for name in args[1:]:
        if name in containers:
            containers[name]["running"] = False
    save()
    sys.exit(0)
if command == "start":
    for name in args[1:]:
        containers.setdefault(name, {{}})["running"] = True
    save()
    sys.exit(0)
if command == "ps":
    name = None
    for index, arg in enumerate(args):
        if arg == "--filter" and index + 1 < len(args):
            value = args[index + 1]
            if value.startswith("name=^/") and value.endswith("$"):
                name = value[len("name=^/"):-1]
    if name is not None:
        if name in containers:
            print("id-" + name)
    else:
        for name in containers:
            print("id-" + name)
    sys.exit(0)
if command == "inspect":
    if "-f" not in args:
        sys.exit(1)
    fmt = args[args.index("-f") + 1]
    names = [arg for arg in args[args.index("-f") + 2:] if not arg.startswith("-")]
    if not names:
        sys.exit(1)
    name = names[-1]
    container = containers.get(name)
    if container is None:
        sys.exit(1)
    running = bool(container.get("running"))
    if "Health" in fmt:
        print("healthy" if running else "unhealthy")
    elif "Status" in fmt:
        print("running" if running else "exited")
    elif "Running" in fmt:
        print("true" if running else "false")
    else:
        print("")
    sys.exit(0)
if command == "logs":
    sys.exit(0)
sys.exit(0)
""",
    )
    # 7. Execute the operation
    _write_executable(
        bin_dir / "curl",
        f"""#!{sys.executable}
import json
import sys
import urllib.parse

STATE = {str(state_file)!r}
LOG = {str(curl_log)!r}
args = sys.argv[1:]
with open(LOG, "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\\n")
output_path = None
write_out = None
method = "GET"
body = None
url = None
index = 0
while index < len(args):
    arg = args[index]
    if arg in ("-o", "--output"):
        output_path = args[index + 1]
        index += 2
    elif arg in ("-w", "--write-out"):
        write_out = args[index + 1]
        index += 2
    elif arg in ("-X", "--request"):
        method = args[index + 1]
        index += 2
    elif arg in ("-H", "--header"):
        index += 2
    elif arg in ("-d", "--data", "--data-raw"):
        body = args[index + 1]
        index += 2
    elif arg in ("--max-time", "--connect-timeout"):
        index += 2
    elif arg.startswith("http"):
        url = arg
        index += 1
    else:
        index += 1

if url is None:
    sys.exit(2)
parsed = urllib.parse.urlsplit(url)
port = parsed.port or 80
with open(STATE, encoding="utf-8") as handle:
    state = json.load(handle)
containers = state["containers"]
api_name = f"sdcal-api-{{port - 8080}}"
api_running = bool(containers.get(api_name, {{}}).get("running"))

def save():
    with open(STATE, "w", encoding="utf-8") as handle:
        json.dump(state, handle)

def emit(payload, status=200):
    text = json.dumps(payload)
    if output_path:
        with open(output_path, "w", encoding="utf-8") as handle:
            handle.write(text)
    if write_out:
        print(write_out.replace("%{{http_code}}", str(status)))
    elif not output_path:
        print(text)
    save()
    sys.exit(0)

if not api_running:
    sys.exit(7)
path = parsed.path
if path == "/ready":
    emit({{"status": "ready"}})
if path == "/health":
    emit({{"status": "ok"}})
if path == "/v1/status":
    replicas = {{}}
    for number in range(1, 6):
        if containers.get(f"sdcal-replica-{{number}}", {{}}).get("running"):
            replicas[f"n{{number - 1}}"] = {{"role": "follower"}}
    alive = list(replicas)
    leader = alive[0] if alive else None
    if leader is not None:
        replicas[leader]["role"] = "leader"
    for node_id in replicas:
        replicas[node_id]["leader_id"] = leader
        replicas[node_id]["last_applied"] = max(len(state["seen_msg_ids"]), 2)
    emit(
        {{
            "service": "sd-calendario",
            "middleware": "native",
            "leader_id": leader,
            "replicas": replicas,
            "expected_replicas": 5,
            "alive_replicas": len(alive),
            "quorum_size": 3,
            "quorum_available": len(alive) >= 3,
            "applied_index": len(state["seen_msg_ids"]),
        }}
    )
if path == "/v1/auth/me":
    emit({{"user_id": "alice"}})
if path == "/v1/users/validate":
    emit({{"exists": True}})
if path == "/v1/availability":
    emit({{"users": {{"alice": "busy"}}, "as_of": len(state["seen_msg_ids"])}})
if path == "/v1/conflicts":
    emit(
        {{
            "user": "alice",
            "conflicts": [{{"availability": "busy"}}],
            "as_of": len(state["seen_msg_ids"]),
        }}
    )
if path.startswith("/v1/kv/"):
    uid = urllib.parse.unquote(path[len("/v1/kv/"):])
    emit({{"found": uid in state["seen_uids"]}})
if path == "/v1/sync":
    emit(
        {{
            "snapshot": {{
                "events": {{uid: {{}} for uid in state["seen_uids"]}}
            }}
        }}
    )
if path == "/v1/commands" and method == "POST":
    payload = json.loads(body or "{{}}")
    msg_id = payload.get("msg_id")
    uid = payload.get("uid")
    duplicate = msg_id in state["seen_msg_ids"]
    if not duplicate:
        state["seen_msg_ids"].append(msg_id)
        if (
            payload.get("type") == "REQUEST"
            and uid
            and uid not in state["seen_uids"]
        ):
            state["seen_uids"].append(uid)
    emit(
        {{
            "code": 200,
            "deduplicated": duplicate,
            "applied": not duplicate,
        }}
    )
sys.exit(22)
""",
    )
    # 8. Return the prepared result
    return bin_dir, state_file, docker_log, curl_log


def _environment(bin_dir: Path, **overrides) -> dict:
    """Build an isolated environment that points docker/curl at the fakes."""
    # 0. Update or initialize state
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "HOME": os.environ.get("HOME", "/tmp"),
        "LANG": "C.UTF-8",
        "SDCAL_AUTH_SECRET": "s" * 48,
        "SDCAL_INTERNAL_TOKEN": "t" * 48,
        "SDCAL_API_TOKENS": json.dumps({"alice": "a" * 40}),
        "SDCAL_SKIP_BUILD": "1",
    }
    # 1. Execute the operation
    env.update(overrides)
    # 2. Return the prepared result
    return env


def _run(script: Path, env: dict, timeout: int = 120):
    """Run one chaos script against the fake cluster."""
    # 0. Return the prepared result
    return subprocess.run(
        ["bash", str(script)],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def _docker_commands(path: Path) -> list:
    """Read the JSON-lines docker invocations recorded by the fake binary."""
    # 0. Apply conditional handling
    if not path.exists():
        return []
    # 1. Return the prepared result
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def test_chaos_scripts_use_the_native_eight_container_topology():
    """Verify both scripts target native replicas and the current topology."""
    # 0. Update or initialize state
    nivel2 = (DEPLOY / "caos-nivel2.sh").read_text(encoding="utf-8")
    # 1. Update or initialize state
    any_two = (DEPLOY / "caos-any-two.sh").read_text(encoding="utf-8")

    # 2. Iterate through the items
    for script in (nivel2, any_two):
        assert "deploy/up-native.sh" in script
        assert "deploy/up.sh" not in script
        assert "ray-head" not in script.lower()
        assert "ray-worker" not in script.lower()
        assert "placement_key" not in script
        assert 'REPLICAS="${SDCAL_REPLICAS:-5}"' in script
        assert 'APIS="${SDCAL_APIS:-3}"' in script

    # 3. Validate the expected condition
    assert "sdcal-replica-4" in nivel2
    # 4. Validate the expected condition
    assert "sdcal-replica-5" in nivel2
    # 5. Validate the expected condition
    assert 'CONTAINERS+=(ray-head)' not in any_two
    # 6. Validate the expected condition
    assert 'for index in $(seq 1 "$REPLICAS")' in any_two
    # 7. Validate the expected condition
    assert "pair_number/28" in any_two
    # 8. Validate the expected condition
    assert "28 combinaciones" in any_two


def test_caos_nivel2_quorum_write_recovery_and_dedupe(tmp_path):
    """Run the level-2 chaos flow against a simulated native cluster."""
    # 0. Update or initialize state
    script = DEPLOY / "caos-nivel2.sh"
    # 1. Update or initialize state
    text = script.read_text(encoding="utf-8")
    # 2. Validate the expected condition
    assert "deploy/up-native.sh" in text, "script still targets the Ray topology"
    # 3. Update or initialize state
    bin_dir, state_file, docker_log, _ = _fake_cluster(tmp_path)
    # 4. Update or initialize state
    env = _environment(
        bin_dir,
        SDCAL_REPLICAS="5",
        SDCAL_APIS="3",
    )

    # 5. Update or initialize state
    result = _run(script, env, timeout=60)

    # 6. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 7. Validate the expected condition
    assert "caos de nivel 2 completado" in result.stdout
    # 8. Update or initialize state
    commands = _docker_commands(docker_log)
    # 9. Update or initialize state
    runs = [command for command in commands if command[:1] == ["run"]]
    # 10. Update or initialize state
    names = {command[command.index("--name") + 1] for command in runs}
    # 11. Validate the expected condition
    assert names == {
        *(f"sdcal-replica-{index}" for index in range(1, 6)),
        *(f"sdcal-api-{index}" for index in range(1, 4)),
    }
    # 12. Update or initialize state
    stopped = {
        name
        for command in commands
        if command[:1] == ["stop"]
        for name in command[1:]
    }
    # 13. Validate the expected condition
    assert {
        "sdcal-api-2",
        "sdcal-api-3",
        "sdcal-replica-4",
        "sdcal-replica-5",
    } <= stopped
    # 14. Update or initialize state
    state = json.loads(state_file.read_text(encoding="utf-8"))
    # 15. Validate the expected condition
    assert len(state["seen_msg_ids"]) == 2
    # 16. Validate the expected condition
    assert all(
        container["running"] for container in state["containers"].values()
    )


def test_caos_any_two_exercises_all_28_pairs_of_the_eight_containers(tmp_path):
    """Run the all-pairs chaos flow against a simulated native cluster."""
    # 0. Update or initialize state
    script = DEPLOY / "caos-any-two.sh"
    # 1. Update or initialize state
    text = script.read_text(encoding="utf-8")
    # 2. Validate the expected condition
    assert "deploy/up-native.sh" in text, "script still targets the Ray topology"
    # 3. Update or initialize state
    bin_dir, state_file, docker_log, _ = _fake_cluster(tmp_path)
    # 4. Update or initialize state
    env = _environment(
        bin_dir,
        SDCAL_REPLICAS="5",
        SDCAL_APIS="3",
    )

    # 5. Update or initialize state
    result = _run(script, env, timeout=120)

    # 6. Validate the expected condition
    assert result.returncode == 0, result.stderr
    # 7. Validate the expected condition
    assert "par 28/28" in result.stdout
    # 8. Validate the expected condition
    assert "completadas las 28 combinaciones" in result.stdout
    # 9. Update or initialize state
    commands = _docker_commands(docker_log)
    # 10. Update or initialize state
    runs = [command for command in commands if command[:1] == ["run"]]
    # 11. Update or initialize state
    names = {command[command.index("--name") + 1] for command in runs}
    # 12. Update or initialize state
    expected_containers = {
        *(f"sdcal-replica-{index}" for index in range(1, 6)),
        *(f"sdcal-api-{index}" for index in range(1, 4)),
    }
    # 13. Validate the expected condition
    assert names == expected_containers
    # 14. Update or initialize state
    stopped = [
        command[1]
        for command in commands
        if command[:1] == ["stop"] and len(command) == 2
    ]
    # 15. Validate the expected condition
    assert len(stopped) == 56
    # 16. Update or initialize state
    stop_pairs = {
        tuple(sorted((stopped[index], stopped[index + 1])))
        for index in range(0, len(stopped), 2)
    }
    # 17. Update or initialize state
    expected_pairs = {
        tuple(sorted((first, second)))
        for first in expected_containers
        for second in expected_containers
        if first < second
    }
    # 18. Validate the expected condition
    assert stop_pairs == expected_pairs
    # 19. Update or initialize state
    state = json.loads(state_file.read_text(encoding="utf-8"))
    # Every pair confirms 12 distinct commands (personal create/edit, group
    # create/counter/decline-counter/counter/reanchor/reply/close/reopen/cancel
    # and a BUSY_UPDATE) and creates two REQUEST events.
    # 20. Validate the expected condition
    assert len(state["seen_msg_ids"]) == 28 * 12
    # 21. Validate the expected condition
    assert len(state["seen_uids"]) == 28 * 2
    # 22. Validate the expected condition
    assert all(
        container["running"] for container in state["containers"].values()
    )


@pytest.mark.parametrize(
    ("script_name", "overrides", "message"),
    [
        ("caos-nivel2.sh", {"SDCAL_REPLICAS": "4"}, "5 réplicas"),
        ("caos-nivel2.sh", {"SDCAL_APIS": "2"}, "3 APIs"),
        ("caos-any-two.sh", {"SDCAL_REPLICAS": "4"}, "5 réplicas"),
        ("caos-any-two.sh", {"SDCAL_APIS": "2"}, "3 APIs"),
    ],
)
def test_chaos_scripts_validate_the_eight_container_topology(
    tmp_path, script_name, overrides, message
):
    """Verify both scripts reject a topology that is not 5 replicas + 3 APIs."""
    # 0. Update or initialize state
    script = DEPLOY / script_name
    # 1. Update or initialize state
    text = script.read_text(encoding="utf-8")
    # 2. Validate the expected condition
    assert "deploy/up-native.sh" in text, "script still targets the Ray topology"
    # 3. Update or initialize state
    bin_dir, _, docker_log, _ = _fake_cluster(tmp_path)
    # 4. Update or initialize state
    result = _run(script, _environment(bin_dir, **overrides), timeout=10)

    # 5. Validate the expected condition
    assert result.returncode != 0
    # 6. Validate the expected condition
    assert message in result.stderr
    # 7. Validate the expected condition
    assert not any(
        command[:1] == ["run"] for command in _docker_commands(docker_log)
    )
