#!/usr/bin/env python3
"""Verify container networking, native replicas, and Raft replication.

Without arguments this verifies the Docker topology (``sdcal-replica-*`` and
``sdcal-api-*``). With ``--config cluster.yaml`` it verifies a local native
deployment whose placements use ``host: localhost`` and loopback binds.
"""

import argparse
import ipaddress
import json
import os
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from typing import Any, Optional


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


NETWORK = os.environ.get("SDCAL_NETWORK", "sdcal")
RUNTIME = os.environ.get("SDCAL_RUNTIME", "native")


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


APIS = env_count("SDCAL_APIS", 3)
REPLICAS = env_count("SDCAL_REPLICAS", 5)


def detect_runtime() -> str:
    """Reject the removed runtime and return the only supported one."""
    if RUNTIME != "native":
        fail(
            "SDCAL_RUNTIME debe ser native; el runtime Ray fue eliminado "
            f"(recibido {RUNTIME!r})"
        )
    return "native"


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


def _verify_common_status(
    port: int,
    status: dict,
    *,
    expected_replicas: Optional[int] = None,
) -> tuple[str, dict]:
    """Check the transport-independent fields of one API status payload."""
    expected_count = (
        REPLICAS if expected_replicas is None else expected_replicas
    )
    replicas = status.get("replicas", {})
    if status.get("alive_replicas") != expected_count:
        fail(
            f"API en puerto {port} no ve las {expected_count} réplicas"
        )
    if status.get("expected_replicas") != expected_count:
        fail(
            f"API en puerto {port} espera un número inesperado de réplicas"
        )
    if not status.get("quorum_available"):
        fail(f"API en puerto {port} no tiene quórum")
    expected_replicas = {f"n{index}" for index in range(expected_count)}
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


def _is_loopback(host: str) -> bool:
    """Return whether a host name or IP is loopback."""
    if host.strip().lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _advertise_host(url: str) -> str:
    """Return the hostname part of a validated http(s) base URL."""
    from urllib.parse import urlsplit

    host = urlsplit(url).hostname
    return host or ""


def _local_ssl_context(
    cluster: Any, url: str, *, replica_client: bool
) -> Optional[ssl.SSLContext]:
    """Build an SSL context for one local URL, or None for plain HTTP."""
    if not url.startswith("https://"):
        return None
    if replica_client:
        from server.native.tls import create_client_ssl_context

        spec = cluster.replicas["n0"]
        return create_client_ssl_context(
            cluster.tls_ca_file,
            spec.tls_cert_file,
            spec.tls_key_file,
        )
    return ssl.create_default_context(cafile=str(cluster.tls_ca_file))


def _local_request_json(
    url: str,
    *,
    context: Optional[ssl.SSLContext] = None,
    token: Optional[str] = None,
    internal_token: Optional[str] = None,
    timeout: float = 10.0,
) -> dict:
    """Request one local JSON endpoint without ambient proxy settings."""
    headers = {"Accept": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if internal_token is not None:
        headers["X-SDCAL-Internal-Token"] = internal_token
    handlers: list[Any] = [urllib.request.ProxyHandler({})]
    if context is not None:
        handlers.append(urllib.request.HTTPSHandler(context=context))
    opener = urllib.request.build_opener(*handlers)
    request = urllib.request.Request(url, headers=headers)
    try:
        with opener.open(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, OSError, ValueError) as exc:
        fail(f"URL local {url}: {exc}")
    if not isinstance(payload, dict):
        fail(f"URL local {url} no devolvió un objeto JSON")
    return payload


def _api_token_from_file(path: Any) -> str:
    """Read one bearer token from ``api_tokens_file``."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        fail(f"no se pudo leer api_tokens_file {path}: {exc}")
    if not isinstance(payload, dict) or not payload:
        fail("api_tokens_file debe contener un objeto JSON no vacío")
    for configured in payload.values():
        tokens = [configured] if isinstance(configured, str) else configured
        if isinstance(tokens, list):
            for token in tokens:
                if isinstance(token, str) and token:
                    return token
    fail("api_tokens_file no contiene ningún token utilizable")


def _assert_local_topology(cluster: Any) -> None:
    """Require localhost placement with loopback bind and advertise hosts."""
    if len(cluster.replicas) != 5:
        fail("cluster.yaml local debe definir exactamente 5 réplicas")
    if set(cluster.replicas) != {f"n{index}" for index in range(5)}:
        fail("cluster.yaml local debe definir replicas n0..n4")
    if len(cluster.apis) != 3:
        fail("cluster.yaml local debe definir exactamente 3 APIs")
    for kind, entries in (
        ("réplica", cluster.replicas),
        ("API", cluster.apis),
    ):
        for entry_id, spec in sorted(entries.items()):
            if spec.host != "localhost":
                fail(
                    f"{kind} {entry_id} debe usar host: localhost "
                    f"(recibido {spec.host!r})"
                )
            if spec.bind_host != "127.0.0.1":
                fail(
                    f"{kind} {entry_id} debe escuchar en 127.0.0.1 "
                    f"(recibido {spec.bind_host!r})"
                )
            advertise_host = _advertise_host(spec.advertise_url)
            if not _is_loopback(advertise_host):
                fail(
                    f"{kind} {entry_id} advertise_url debe ser loopback: "
                    f"{spec.advertise_url}"
                )
    print("OK: 5 réplicas y 3 APIs locales usan host: localhost y 127.0.0.1")


def verify_local(config_path: str) -> None:
    """Verify a localhost native deployment from ``cluster.yaml``."""
    from server.native.config import load_cluster_config

    try:
        cluster = load_cluster_config(config_path)
    except (ValueError, OSError) as exc:
        fail(f"cluster.yaml inválido: {exc}")
    _assert_local_topology(cluster)

    try:
        internal_token = cluster.internal_token_file.read_text(
            encoding="utf-8"
        ).strip()
    except OSError as exc:
        fail(f"no se pudo leer internal_token_file: {exc}")
    if not internal_token:
        fail("internal_token_file está vacío")
    token = _api_token_from_file(cluster.api_tokens_file)

    replica_statuses: dict[str, dict] = {}
    for node_id in sorted(cluster.replicas):
        spec = cluster.replicas[node_id]
        try:
            context = _local_ssl_context(
                cluster, spec.advertise_url, replica_client=True
            )
        except (ValueError, OSError, ssl.SSLError) as exc:
            fail(f"TLS de réplica {node_id} inválido: {exc}")
        health = _local_request_json(
            f"{spec.advertise_url}/health", context=context
        )
        if health.get("status") != "ok" or health.get("replica_id") != node_id:
            fail(f"réplica {node_id} /health inesperado: {health}")
        status = _local_request_json(
            f"{spec.advertise_url}/status", context=context, internal_token=internal_token
        )
        if status.get("node_id") != node_id:
            fail(f"réplica {node_id} /status no corresponde a su id")
        metrics = _local_request_json(
            f"{spec.advertise_url}/metrics",
            context=context,
            internal_token=internal_token,
        )
        if "tick" not in metrics:
            fail(f"réplica {node_id} /metrics sin datos de tick")
        replica_statuses[node_id] = status

    leaders = [
        node_id
        for node_id, status in replica_statuses.items()
        if status.get("role") == "leader"
    ]
    if len(leaders) != 1:
        fail(f"las réplicas locales no tienen exactamente un líder: {leaders}")
    leader = leaders[0]
    leader_term = replica_statuses[leader].get("term")
    for node_id, status in replica_statuses.items():
        if status.get("term") != leader_term:
            fail(
                f"réplica {node_id} tiene term {status.get('term')} y el "
                f"líder {leader} tiene {leader_term}"
            )
        if (
            node_id != leader
            and status.get("leader_id") != leader
        ):
            fail(
                f"réplica {node_id} no reconoce al líder {leader}: "
                f"{status.get('leader_id')}"
            )
    print(
        f"OK: 5 réplicas locales activas con mTLS, líder {leader}, "
        f"term {leader_term} y quórum 3/5"
    )

    api_leaders = set()
    for api_id in sorted(cluster.apis):
        spec = cluster.apis[api_id]
        try:
            context = _local_ssl_context(
                cluster, spec.advertise_url, replica_client=False
            )
        except (ValueError, OSError, ssl.SSLError) as exc:
            fail(f"TLS de API {api_id} inválido: {exc}")
        ready = _local_request_json(
            f"{spec.advertise_url}/ready", context=context
        )
        if ready.get("status") != "ready":
            fail(f"API {api_id} no está lista: {ready}")
        status = _local_request_json(
            f"{spec.advertise_url}/v1/status",
            context=context,
            token=token,
        )
        if status.get("middleware") != "native":
            fail(f"API {api_id} no está usando el runtime nativo")
        api_leader, replicas = _verify_common_status(
            spec.bind_port,
            status,
            expected_replicas=len(cluster.replicas),
        )
        api_leaders.add(api_leader)
        print(
            f"OK: API {api_id}, líder {api_leader}, {len(replicas)} réplicas "
            "nativas y quórum disponible"
        )

    if len(api_leaders) != 1:
        fail("las APIs locales no coinciden en el líder Raft")
    if next(iter(api_leaders)) != leader:
        fail(
            f"las APIs locales informan líder {next(iter(api_leaders))} "
            f"pero las réplicas informan {leader}"
        )
    print("OK: réplicas locales, mTLS, tokens y APIs están comunicándose")


def main(argv: Optional[list[str]] = None) -> None:
    """Run the native cluster and API verification checks."""
    parser = argparse.ArgumentParser(
        description="Verify the native SD Calendario topology"
    )
    parser.add_argument(
        "--config",
        default=None,
        help="verify a localhost native deployment from cluster.yaml",
    )
    args = parser.parse_args([] if argv is None else argv)
    detect_runtime()
    if args.config:
        verify_local(args.config)
    else:
        verify_native()


if __name__ == "__main__":
    main(sys.argv[1:])
