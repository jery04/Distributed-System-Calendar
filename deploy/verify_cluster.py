#!/usr/bin/env python3
"""Verify container networking, Ray/native replicas, and Raft replication."""

import json
import os
import subprocess
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


NETWORK = os.environ.get("SDCAL_NETWORK", "sdcal")
RUNTIME = os.environ.get("SDCAL_RUNTIME", "auto")
# The API image starts five Raft replicas; extra workers only host Ray tasks.


def fail(message: str) -> None:
    """Report failure for."""
    raise SystemExit(f"FALLO: {message}")


def env_count(name: str, default: int) -> int:
    """Read a positive container count from the environment."""
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        fail(f"{name} debe ser un entero positivo (recibido {raw!r})")
    if value < 1:
        fail(f"{name} debe ser un entero positivo (recibido {raw!r})")
    return value


WORKERS = env_count("SDCAL_WORKERS", 5)
APIS = env_count("SDCAL_APIS", 3)
REPLICAS = env_count("SDCAL_REPLICAS", 5)


def container_exists(name: str) -> bool:
    """Return whether Docker knows about a container with this name."""
    result = subprocess.run(
        ["docker", "inspect", name],
        check=False,
        capture_output=True,
        text=True,
    )
    return result.returncode == 0


def detect_runtime() -> str:
    """Resolve the deployment runtime from SDCAL_RUNTIME or live containers."""
    if RUNTIME != "auto":
        if RUNTIME not in ("ray", "native"):
            fail(f"SDCAL_RUNTIME debe ser auto, ray o native (recibido {RUNTIME!r})")
        return RUNTIME
    if container_exists("sdcal-replica-1"):
        return "native"
    if container_exists("ray-head"):
        return "ray"
    fail("no se encontró un despliegue Ray ni nativo en Docker")


def docker(*args: str) -> str:
    """Run a Docker command and report its result."""
    result = subprocess.run(
        ["docker", *args],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        fail(result.stderr.strip() or f"docker {' '.join(args)} falló")
    return result.stdout


def api_request(port: int, path: str, token: str | None = None) -> dict:
    """Send an HTTP request to the calendar API and validate the response."""
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = Request(f"http://localhost:{port}{path}", headers=headers)
    try:
        with urlopen(request, timeout=15) as response:
            return json.load(response)
    except (HTTPError, URLError, TimeoutError) as exc:
        fail(f"API en puerto {port}, ruta {path}: {exc}")


def _check_containers(names: list[str]) -> dict[str, dict]:
    """Inspect named containers and verify they are running on the network."""
    containers = json.loads(docker("inspect", *names))
    by_name = {}
    for container in containers:
        name = container["Name"].lstrip("/")
        if not container["State"]["Running"]:
            fail(f"{name} no está ejecutándose")
        if NETWORK not in container["NetworkSettings"]["Networks"]:
            fail(f"{name} no está conectado a la red {NETWORK}")
        by_name[name] = container
    print(f"OK: {len(names)} contenedores activos en la red {NETWORK}")
    return by_name


def _port_bindings(container: dict) -> dict:
    """Return host port bindings declared for a container."""
    bindings = (container.get("HostConfig") or {}).get("PortBindings") or {}
    if bindings:
        return bindings
    ports = (container.get("NetworkSettings") or {}).get("Ports") or {}
    return {key: value for key, value in ports.items() if value}


def _api_token(container: dict) -> str:
    """Extract one bearer token from an API container's environment."""
    env = (container.get("Config") or {}).get("Env") or []
    for value in env:
        if value.startswith("SDCAL_API_TOKENS="):
            raw = value.split("=", 1)[1].strip()
            if not raw:
                break
            try:
                users_to_tokens = json.loads(raw)
                return next(
                    token
                    for configured in users_to_tokens.values()
                    for token in (
                        [configured]
                        if isinstance(configured, str)
                        else configured
                    )
                )
            except (json.JSONDecodeError, StopIteration, AttributeError):
                break
    fail("la API no tiene SDCAL_API_TOKENS; configura tokens para verificar")


def _verify_common_status(port: int, status: dict) -> tuple[str, dict]:
    """Check the transport-independent fields of one API status payload."""
    replicas = status.get("replicas", {})
    if status.get("alive_replicas") != REPLICAS:
        fail(f"API en puerto {port} no ve las {REPLICAS} réplicas")
    if status.get("expected_replicas") != REPLICAS:
        fail(f"API en puerto {port} espera un número inesperado de réplicas")
    if not status.get("quorum_available"):
        fail(f"API en puerto {port} no tiene quórum")
    expected_replicas = {f"n{index}" for index in range(REPLICAS)}
    if set(replicas) != expected_replicas:
        fail(
            f"API en puerto {port} no ve exactamente las réplicas "
            f"{expected_replicas}"
        )

    leader = status.get("leader_id")
    if (
        not leader
        or leader not in replicas
        or replicas[leader].get("role") != "leader"
        or sum(replica.get("role") == "leader" for replica in replicas.values())
        != 1
    ):
        fail(f"API en puerto {port} no informa un líder válido")
    if any(
        replica.get("role") == "follower"
        and replica.get("leader_id") != leader
        for replica in replicas.values()
    ):
        fail(f"Las réplicas no reconocen al mismo líder desde la API {port}")
    return leader, replicas


def verify_native() -> None:
    """Verify the native topology: replicas, internal ports, APIs and Raft."""
    names = [
        *[f"sdcal-replica-{index}" for index in range(1, REPLICAS + 1)],
        *[f"sdcal-api-{index}" for index in range(1, APIS + 1)],
    ]
    by_name = _check_containers(names)

    for index in range(1, REPLICAS + 1):
        name = f"sdcal-replica-{index}"
        bindings = _port_bindings(by_name[name])
        if bindings:
            fail(
                f"{name} no debe publicar puertos al host: "
                f"{sorted(bindings)}"
            )
    print(f"OK: los puertos de las {REPLICAS} réplicas son internos")

    token = _api_token(by_name["sdcal-api-1"])
    leader_ids = set()
    for index in range(1, APIS + 1):
        port = 8080 + index
        ready = api_request(port, "/ready")
        if ready.get("status") != "ready":
            fail(f"API en puerto {port} no está lista: {ready}")

        status = api_request(port, "/v1/status", token)
        if status.get("middleware") != "native":
            fail(f"API en puerto {port} no está usando el runtime nativo")
        leader, replicas = _verify_common_status(port, status)
        leader_ids.add(leader)
        print(
            f"OK: API {port}, líder {leader}, {len(replicas)} réplicas "
            "nativas y quórum disponible"
        )

    if len(leader_ids) != 1:
        fail("las APIs no coinciden en el líder Raft")
    print("OK: réplicas nativas y APIs están comunicándose")


def verify_ray() -> None:
    """Verify the Ray topology remains working until T10 removes it."""
    names = ["ray-head"]
    names.extend(f"ray-worker-{index}" for index in range(1, WORKERS + 1))
    names.extend(f"sdcal-api-{index}" for index in range(1, APIS + 1))
    by_name = _check_containers(names)

    # Temporal: se elimina junto con Ray en T10.
    # `docker exec` no hereda el entorno del entrypoint, así que el CLI de Ray
    # necesita el mismo RAY_AUTH_MODE=disabled que los contenedores.
    ray_status = docker(
        "exec", "-e", "RAY_AUTH_MODE=disabled", "ray-head",
        "ray", "status", "--address=127.0.0.1:6379",
    )
    for resource in ["sdcal-node-head"] + [
        f"sdcal-node-{index}" for index in range(1, WORKERS + 1)
    ]:
        if resource not in ray_status:
            fail(f"Ray no registra el recurso {resource}")
    print(f"OK: Ray registra el head y los {WORKERS} workers")

    token = _api_token(by_name["sdcal-api-1"])
    leader_ids = set()
    for index in range(1, APIS + 1):
        port = 8080 + index
        ready = api_request(port, "/ready")
        if ready.get("status") != "ready":
            fail(f"API en puerto {port} no está lista: {ready}")

        status = api_request(port, "/v1/status", token)
        if status.get("middleware") != "ray":
            fail(f"API en puerto {port} no está usando Ray")
        leader, replicas = _verify_common_status(port, status)

        ray_node_ids = {
            replica.get("ray_node_id") for replica in replicas.values()
        }
        placement_keys = {
            replica.get("placement_key") for replica in replicas.values()
        }
        if len(ray_node_ids) != REPLICAS or None in ray_node_ids:
            fail(
                "Las réplicas no están comunicándose desde nodos Ray distintos "
                f"(API {port})"
            )
        declared_placements = {
            f"resource:sdcal-node-{index}" for index in range(1, WORKERS + 1)
        }
        if (
            len(placement_keys) != REPLICAS
            or None in placement_keys
            or not placement_keys <= declared_placements
        ):
            fail(
                "Las réplicas no están colocadas en workers distintos "
                f"(API {port})"
            )

        leader_ids.add(leader)
        print(
            f"OK: API {port}, líder {leader}, {len(replicas)} réplicas "
            "en nodos distintos y quórum disponible"
        )

    if len(leader_ids) != 1:
        fail("las APIs no coinciden en el líder Raft")
    print("OK: head, workers, réplicas Raft y APIs están comunicándose")


def main() -> None:
    """Run the configured cluster and API verification checks."""
    runtime = detect_runtime()
    if runtime == "native":
        verify_native()
    else:
        verify_ray()


if __name__ == "__main__":
    main()
