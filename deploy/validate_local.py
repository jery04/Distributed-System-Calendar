#!/usr/bin/env python3
"""Validate the localhost local deployment on Linux or Windows.

The harness writes one ``cluster.yaml`` with ``host: localhost``, starts the
five replicas through ``sdcalctl up --runtime native`` and three HTTPS APIs,
then verifies exclusive SQLite locking, leader election, a real replica kill
and restart from its database, and ``deploy/verify_cluster.py --config``.
"""

import argparse
import ipaddress
import json
import os
import platform
import secrets
import signal
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from server.native.config import ClusterConfig, load_cluster_config  # noqa: E402
from server.native.tls import (  # noqa: E402
    create_client_ssl_context,
    generate_certificates,
)

REPLICA_IDS = tuple(f"n{index}" for index in range(5))
API_IDS = tuple(f"api-{index}" for index in range(1, 4))


class LocalValidationError(RuntimeError):
    """Raised when one local validation prerequisite or check fails."""


def sanitized_environment() -> Dict[str, str]:
    """Return a copy of the environment without ambient SDCAL overrides."""
    env = dict(os.environ)
    for name in list(env):
        if name.upper().startswith("SDCAL_"):
            env.pop(name, None)
    env["PYTHONUNBUFFERED"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def free_port(used: Optional[set] = None) -> int:
    """Return an unused TCP port on the loopback interface."""
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            port = int(listener.getsockname()[1])
        if used is None or port not in used:
            if used is not None:
                used.add(port)
            return port


def _write_secret(path: Path, content: str) -> None:
    """Write one generated secret file and restrict it to the current user."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content.rstrip("\n") + "\n", encoding="utf-8")
    try:
        path.chmod(0o600)
    except OSError:
        pass


def write_local_cluster(
    workdir: Path,
) -> Tuple[Path, ClusterConfig, str]:
    """Write ``host: localhost`` cluster.yaml, certificates and secrets."""
    workdir.mkdir(parents=True, exist_ok=True)
    path = workdir / "cluster.yaml"
    if path.exists():
        raise LocalValidationError(
            f"workdir already contains cluster.yaml: {workdir}"
        )
    used: set = set()
    replica_ports = {node_id: free_port(used) for node_id in REPLICA_IDS}
    api_ports = {api_id: free_port(used) for api_id in API_IDS}
    secrets_dir = workdir / "secrets"
    certs_dir = workdir / "certs"
    certs_dir.mkdir(parents=True, exist_ok=True)
    payload: Dict[str, Any] = {
        "profile": "local",
        "internal_token_file": str(secrets_dir / "internal-token"),
        "api_tokens_file": str(secrets_dir / "api-tokens.json"),
        "auth_secret_file": str(secrets_dir / "auth-secret"),
        "tls_ca_file": str(certs_dir / "ca.crt"),
        "replicas": [],
        "apis": [],
    }
    for node_id in REPLICA_IDS:
        port = replica_ports[node_id]
        payload["replicas"].append(
            {
                "id": node_id,
                "host": "localhost",
                "bind": f"127.0.0.1:{port}",
                "advertise_url": f"https://127.0.0.1:{port}",
                "data_dir": str(workdir / "data" / node_id),
                "tls_cert_file": str(certs_dir / f"{node_id}.crt"),
                "tls_key_file": str(certs_dir / f"{node_id}.key"),
            }
        )
    for api_id in API_IDS:
        port = api_ports[api_id]
        payload["apis"].append(
            {
                "id": api_id,
                "host": "localhost",
                "bind": f"127.0.0.1:{port}",
                "advertise_url": f"https://127.0.0.1:{port}",
                "tls_cert_file": str(certs_dir / f"{api_id}.crt"),
                "tls_key_file": str(certs_dir / f"{api_id}.key"),
            }
        )
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    cluster = load_cluster_config(path)
    generate_certificates(cluster)
    _write_secret(
        cluster.internal_token_file,
        "local-validation-internal-token-at-least-32-chars",
    )
    token = secrets.token_urlsafe(32)
    _write_secret(
        cluster.api_tokens_file,
        json.dumps({"alice": token}, sort_keys=True),
    )
    _write_secret(cluster.auth_secret_file, secrets.token_urlsafe(48))
    return path, cluster, token


class CommandRecorder:
    """Record sanitized command argv, exit codes and short output tails."""

    def __init__(self) -> None:
        """Initialize an empty command list."""
        self.records: List[Dict[str, Any]] = []

    def add(
        self,
        argv: Sequence[str],
        *,
        returncode: Optional[int],
        duration_s: float,
        stdout: str = "",
        stderr: str = "",
        label: Optional[str] = None,
    ) -> None:
        """Append one sanitized command record."""
        entry: Dict[str, Any] = {
            "argv": list(argv),
            "returncode": returncode,
            "duration_s": round(duration_s, 3),
        }
        if label:
            entry["label"] = label
        if stdout.strip():
            entry["stdout_tail"] = stdout.strip()[-2000:]
        if stderr.strip():
            entry["stderr_tail"] = stderr.strip()[-2000:]
        self.records.append(entry)

    def run(
        self,
        argv: Sequence[str],
        env: Dict[str, str],
        *,
        timeout: float = 30.0,
        label: Optional[str] = None,
    ) -> subprocess.CompletedProcess:
        """Run a command and record its result."""
        started = time.monotonic()
        result = subprocess.run(
            list(argv),
            cwd=REPO_ROOT,
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
        )
        self.add(
            argv,
            returncode=result.returncode,
            duration_s=time.monotonic() - started,
            stdout=result.stdout,
            stderr=result.stderr,
            label=label,
        )
        return result


class JsonHttp:
    """Small stdlib JSON client with explicit TLS and no ambient proxy."""

    def __init__(self, context: Optional[ssl.SSLContext]) -> None:
        """Build an opener using ``context`` for HTTPS requests."""
        handlers: List[Any] = [urllib.request.ProxyHandler({})]
        if context is not None:
            handlers.append(urllib.request.HTTPSHandler(context=context))
        self.opener = urllib.request.build_opener(*handlers)

    def request(
        self,
        url: str,
        *,
        method: str = "GET",
        payload: Optional[Dict[str, Any]] = None,
        token: Optional[str] = None,
        internal_token: Optional[str] = None,
        timeout: float = 3.0,
    ) -> Tuple[int, Dict[str, Any]]:
        """Send one request and decode the JSON response object."""
        headers: Dict[str, str] = {"Accept": "application/json"}
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        if internal_token is not None:
            headers["X-SDCAL-Internal-Token"] = internal_token
        request = urllib.request.Request(
            url, data=data, headers=headers, method=method
        )
        with self.opener.open(request, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            parsed = json.loads(body) if body else {}
            return int(response.status), parsed

    def get(self, url: str, **kwargs: Any) -> Tuple[int, Dict[str, Any]]:
        """Send a GET request."""
        return self.request(url, method="GET", **kwargs)

    def post(
        self, url: str, payload: Dict[str, Any], **kwargs: Any
    ) -> Tuple[int, Dict[str, Any]]:
        """Send a POST request with a JSON body."""
        return self.request(url, method="POST", payload=payload, **kwargs)


def wait_until(
    predicate: Callable[[], Any],
    *,
    timeout: float,
    description: str,
    interval: float = 0.1,
) -> Any:
    """Poll ``predicate`` until it returns truthy or the timeout expires."""
    deadline = time.monotonic() + timeout
    last_error: Optional[BaseException] = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
        except Exception as exc:
            last_error = exc
        else:
            if value:
                return value
        time.sleep(interval)
    raise LocalValidationError(
        f"timed out waiting for {description}; last_error={last_error!r}"
    )


def _log_tail(path: Path, lines: int = 30) -> str:
    """Return the last lines of a process log for failure diagnostics."""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    return "\n".join(text.splitlines()[-lines:])


def request_command(index: int) -> Dict[str, Any]:
    """Build one valid calendar command with a unique uid/msg_id."""
    token = f"01J000000000000000000000{index:02d}"
    return {
        "deployment_id": "dep-local",
        "group_id": "team",
        "msg_id": token,
        "type": "REQUEST",
        "uid": f"alice:{token}",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"title": f"Local validation {index}"},
    }


def _loopback_bind(host: str) -> bool:
    """Return whether a bind host is a loopback address or localhost."""
    if host.strip().lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _assert_local_topology(cluster: ClusterConfig) -> None:
    """Require the same cluster.yaml format with localhost placements."""
    if set(cluster.replicas) != set(REPLICA_IDS):
        raise LocalValidationError("cluster must define replicas n0..n4")
    if set(cluster.apis) != set(API_IDS):
        raise LocalValidationError("cluster must define APIs api-1..api-3")
    for kind, entries in (
        ("replica", cluster.replicas),
        ("API", cluster.apis),
    ):
        for entry_id, spec in sorted(entries.items()):
            if spec.host != "localhost":
                raise LocalValidationError(
                    f"{kind} {entry_id} must use host: localhost"
                )
            if spec.bind_host != "127.0.0.1":
                raise LocalValidationError(
                    f"{kind} {entry_id} must bind to 127.0.0.1, "
                    f"not {spec.bind_host!r}"
                )
            parsed_host = spec.advertise_url.split("://", 1)[-1].split(
                ":", 1
            )[0]
            if not _loopback_bind(parsed_host):
                raise LocalValidationError(
                    f"{kind} {entry_id} advertise_url must be loopback: "
                    f"{spec.advertise_url}"
                )


def _non_loopback_addresses() -> List[str]:
    """Best-effort list of this host's non-loopback IPv4 addresses."""
    found: set = set()
    try:
        for info in socket.getaddrinfo(
            socket.gethostname(), None, socket.AF_INET
        ):
            address = str(info[4][0])
            try:
                parsed = ipaddress.ip_address(address)
            except ValueError:
                continue
            if not parsed.is_loopback and not parsed.is_unspecified:
                found.add(address)
    except OSError:
        pass
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("192.0.2.1", 9))
            address = probe.getsockname()[0]
        parsed = ipaddress.ip_address(address)
        if not parsed.is_loopback and not parsed.is_unspecified:
            found.add(str(parsed))
    except OSError:
        pass
    return sorted(found)


def _probe_non_loopback_bind(
    cluster: ClusterConfig,
) -> Dict[str, Any]:
    """Verify no replica or API listener accepts connections off loopback."""
    addresses = _non_loopback_addresses()
    if not addresses:
        return {
            "checked": False,
            "addresses": [],
            "reason": "no non-loopback IPv4 address found",
        }
    targets = [
        (spec.id, spec.bind_port)
        for spec in cluster.replicas.values()
    ] + [
        (spec.id, spec.bind_port)
        for spec in cluster.apis.values()
    ]
    probes = []
    for address in addresses:
        for entry_id, port in targets:
            connected = False
            error = None
            try:
                with socket.create_connection(
                    (address, port), timeout=0.5
                ):
                    connected = True
            except OSError as exc:
                error = type(exc).__name__
            if connected:
                raise LocalValidationError(
                    f"{entry_id} accepted a connection on non-loopback "
                    f"{address}:{port}"
                )
            probes.append(
                {
                    "address": address,
                    "port": port,
                    "entry_id": entry_id,
                    "connected": False,
                    "error": error,
                }
            )
    return {
        "checked": True,
        "addresses": addresses,
        "probes": probes,
        "bound_only_loopback": True,
    }


def _leader_term(status: Dict[str, Any]) -> Optional[int]:
    """Read the leader term from a replica or API status payload."""
    leader = status.get("leader_id")
    replicas = status.get("replicas")
    if isinstance(leader, str) and isinstance(replicas, dict):
        leader_status = replicas.get(leader)
        if (
            isinstance(leader_status, dict)
            and leader_status.get("term") is not None
        ):
            return int(leader_status["term"])
    term = status.get("term")
    if isinstance(term, int) and not isinstance(term, bool):
        return term
    return None


def _api_status(
    api_http: JsonHttp,
    cluster: ClusterConfig,
    token: str,
) -> Tuple[str, Dict[str, Any]]:
    """Query one API's /v1/status until it returns a JSON payload."""
    for api_id in sorted(cluster.apis):
        url = cluster.apis[api_id].advertise_url
        try:
            status_code, payload = api_http.get(
                f"{url}/v1/status", token=token
            )
        except (urllib.error.URLError, OSError, ValueError):
            continue
        if status_code == 200:
            return api_id, payload
    raise LocalValidationError("no API returned /v1/status")


def _api_kv(
    api_http: JsonHttp,
    cluster: ClusterConfig,
    token: str,
    api_id: str,
) -> Dict[str, Any]:
    """Read the authorized key/value snapshot from one API."""
    url = cluster.apis[api_id].advertise_url
    status_code, payload = api_http.get(f"{url}/v1/kv/*", token=token)
    if status_code != 200:
        raise LocalValidationError(
            f"API {api_id} /v1/kv/* returned HTTP {status_code}"
        )
    return payload


def _post_command(
    api_http: JsonHttp,
    cluster: ClusterConfig,
    token: str,
    command: Dict[str, Any],
    api_id: str = "api-1",
) -> Dict[str, Any]:
    """Write one calendar command through an API."""
    url = cluster.apis[api_id].advertise_url
    status_code, payload = api_http.post(
        f"{url}/v1/commands", command, token=token
    )
    if status_code != 200:
        raise LocalValidationError(
            f"API {api_id} /v1/commands returned HTTP {status_code}: {payload}"
        )
    return payload


def _wait_all_apis_see(
    api_http: JsonHttp,
    cluster: ClusterConfig,
    token: str,
    uid: str,
    *,
    timeout: float = 20.0,
) -> None:
    """Wait until every API serves a snapshot containing ``uid``."""

    def visible() -> bool:
        for api_id in sorted(cluster.apis):
            snapshot = _api_kv(api_http, cluster, token, api_id)
            if uid not in snapshot.get("events", {}):
                return False
        return True

    wait_until(
        visible,
        timeout=timeout,
        description=f"all APIs to serve event {uid}",
    )


def _terminate_pid(pid: int, *, force: bool) -> None:
    """Terminate one process by PID on POSIX or Windows."""
    if os.name == "nt":
        os.kill(int(pid), signal.SIGTERM)
    else:
        os.kill(int(pid), signal.SIGKILL if force else signal.SIGTERM)


def _stop_apis(
    api_processes: List[Dict[str, Any]],
) -> None:
    """Terminate all API child processes and close their log handles."""
    for entry in api_processes:
        process = entry["process"]
        if process.poll() is None:
            process.terminate()
    for entry in api_processes:
        process = entry["process"]
        if process.poll() is None:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        handle = entry.get("handle")
        if handle is not None:
            handle.close()
            entry["handle"] = None


def _cleanup_replicas(
    cluster_path: Optional[Path],
    workdir: Path,
    env: Dict[str, str],
    recorder: CommandRecorder,
    restarted: Optional[subprocess.Popen] = None,
) -> None:
    """Stop detached replicas through sdcalctl and fall back to PID files."""
    stopped = False
    if cluster_path is not None and cluster_path.is_file():
        try:
            result = recorder.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "server.cmd.sdcalctl",
                    "down",
                    "--config",
                    str(cluster_path),
                    "--host",
                    "localhost",
                    "--runtime",
                    "native",
                ],
                env,
                timeout=20.0,
                label="cleanup-down",
            )
            stopped = result.returncode == 0
        except Exception:
            stopped = False
    pid_dir = workdir / ".sdcalctl" / "pids"
    if pid_dir.is_dir():
        for node_id in REPLICA_IDS:
            pid_path = pid_dir / f"{node_id}.pid"
            if pid_path.is_file():
                try:
                    pid = int(pid_path.read_text(encoding="utf-8").strip())
                    _terminate_pid(pid, force=not stopped)
                except (OSError, ValueError):
                    pass
                try:
                    pid_path.unlink(missing_ok=True)
                except OSError:
                    pass
    if restarted is not None:
        if restarted.poll() is None:
            try:
                restarted.wait(timeout=5)
            except subprocess.TimeoutExpired:
                restarted.terminate()
                try:
                    restarted.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    restarted.kill()
                    restarted.wait(timeout=5)


def _topology_checks(cluster: ClusterConfig) -> Dict[str, Any]:
    """Return static loopback/localhost assertions as a result record."""
    replicas = {}
    for node_id, spec in sorted(cluster.replicas.items()):
        replicas[node_id] = {
            "host": spec.host,
            "bind": f"{spec.bind_host}:{spec.bind_port}",
            "advertise_url": spec.advertise_url,
            "loopback_only": (
                spec.host == "localhost"
                and spec.bind_host == "127.0.0.1"
                and _loopback_bind(
                    spec.advertise_url.split("://", 1)[-1].split(":", 1)[0]
                )
            ),
        }
    apis = {}
    for api_id, spec in sorted(cluster.apis.items()):
        apis[api_id] = {
            "host": spec.host,
            "bind": f"{spec.bind_host}:{spec.bind_port}",
            "advertise_url": spec.advertise_url,
            "loopback_only": (
                spec.host == "localhost"
                and spec.bind_host == "127.0.0.1"
                and _loopback_bind(
                    spec.advertise_url.split("://", 1)[-1].split(":", 1)[0]
                )
            ),
        }
    return {"replicas": replicas, "apis": apis}


def validate_local(
    workdir: Path,
    output: Optional[Path] = None,
) -> Dict[str, Any]:
    """Run every local deployment validation check and write a result JSON."""
    started = time.time()
    started_at = datetime.now(timezone.utc).isoformat()
    workdir = Path(workdir).expanduser().resolve()
    result_path = (
        Path(output).expanduser().resolve()
        if output is not None
        else workdir / "results.json"
    )
    env = sanitized_environment()
    recorder = CommandRecorder()
    checks: Dict[str, Any] = {}
    cluster_path: Optional[Path] = None
    cluster: Optional[ClusterConfig] = None
    api_processes: List[Dict[str, Any]] = []
    restarted: Optional[subprocess.Popen] = None
    error: Optional[str] = None

    try:
        cluster_path, cluster, token = write_local_cluster(workdir)
        _assert_local_topology(cluster)
        checks["cluster_yaml_localhost"] = _topology_checks(cluster)

        validate_result = recorder.run(
            [
                sys.executable,
                "-B",
                "-m",
                "server.cmd.sdcalctl",
                "validate",
                "--config",
                str(cluster_path),
            ],
            env,
            label="sdcalctl-validate",
        )
        if validate_result.returncode != 0:
            raise LocalValidationError(
                "sdcalctl validate failed: "
                + (validate_result.stderr or validate_result.stdout)
            )
        checks["sdcalctl_validate"] = {
            "returncode": validate_result.returncode,
            "warnings": [
                line.strip()
                for line in validate_result.stdout.splitlines()
                if line.strip().lower().startswith("warning")
            ],
        }

        up_result = recorder.run(
            [
                sys.executable,
                "-B",
                "-m",
                "server.cmd.sdcalctl",
                "up",
                "--config",
                str(cluster_path),
                "--host",
                "localhost",
                "--runtime",
                "native",
            ],
            env,
            label="sdcalctl-up",
        )
        if up_result.returncode != 0:
            raise LocalValidationError(
                "sdcalctl up failed: "
                + (up_result.stderr or up_result.stdout)
            )

        cant_ssl = ssl.create_default_context(
            cafile=str(cluster.tls_ca_file)
        )
        cert_spec = cluster.replicas["n0"]
        replica_ssl = create_client_ssl_context(
            cluster.tls_ca_file,
            cert_spec.tls_cert_file,
            cert_spec.tls_key_file,
        )
        api_http = JsonHttp(cant_ssl)
        replica_http = JsonHttp(replica_ssl)
        internal_token = cluster.internal_token_file.read_text(
            encoding="utf-8"
        ).strip()

        def replica_healthy(node_id: str) -> bool:
            try:
                status, payload = replica_http.get(
                    f"{cluster.replicas[node_id].advertise_url}/health",
                    timeout=1.5,
                )
                return (
                    status == 200
                    and payload.get("status") == "ok"
                    and payload.get("replica_id") == node_id
                )
            except (urllib.error.URLError, OSError, ValueError):
                return False

        try:
            wait_until(
                lambda: all(replica_healthy(n) for n in REPLICA_IDS),
                timeout=40.0,
                description="5 native replicas to answer /health",
            )
        except LocalValidationError as exc:
            logs = {
                node_id: _log_tail(
                    workdir / ".sdcalctl" / "logs" / f"{node_id}.log"
                )
                for node_id in REPLICA_IDS
            }
            raise LocalValidationError(
                f"{exc}; replica logs: {logs}"
            ) from exc
        checks["five_replicas_healthy"] = True

        lock_failure = recorder.run(
            [
                sys.executable,
                "-B",
                "-m",
                "server.cmd.sdcal_replica",
                "--config",
                str(cluster_path),
                "--id",
                "n0",
            ],
            env,
            timeout=20.0,
            label="second-writer-lock-refusal",
        )
        lock_text = (
            (lock_failure.stdout or "") + (lock_failure.stderr or "")
        ).lower()
        if lock_failure.returncode == 0 or "locked" not in lock_text:
            raise LocalValidationError(
                "second replica process was not refused by the DB lock: "
                f"returncode={lock_failure.returncode} output={lock_text!r}"
            )
        checks["sqlite_lock_refusal"] = {
            "returncode": lock_failure.returncode,
            "refused": True,
            "reason_contains_locked": True,
        }

        checks["loopback_bind_probe"] = _probe_non_loopback_bind(cluster)

        for api_id in API_IDS:
            log_path = workdir / "logs" / f"{api_id}.log"
            log_path.parent.mkdir(parents=True, exist_ok=True)
            handle = log_path.open("wb")
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "server.cmd.sdcald",
                    "--config",
                    str(cluster_path),
                    "--api-id",
                    api_id,
                ],
                cwd=REPO_ROOT,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=handle,
                stderr=subprocess.STDOUT,
            )
            api_processes.append(
                {
                    "api_id": api_id,
                    "process": process,
                    "handle": handle,
                    "log_path": log_path,
                }
            )

        def all_apis_ready() -> bool:
            for api_id in API_IDS:
                try:
                    status, payload = api_http.get(
                        f"{cluster.apis[api_id].advertise_url}/ready",
                        timeout=2.0,
                    )
                except (urllib.error.URLError, OSError, ValueError):
                    return False
                if status != 200 or payload.get("status") != "ready":
                    return False
            return True

        try:
            wait_until(
                all_apis_ready,
                timeout=45.0,
                description="3 HTTPS APIs to answer /ready",
            )
        except LocalValidationError as exc:
            logs = {
                entry["api_id"]: _log_tail(entry["log_path"])
                for entry in api_processes
            }
            raise LocalValidationError(f"{exc}; API logs: {logs}") from exc
        checks["three_apis_ready"] = True

        api_id, leader_status = _api_status(api_http, cluster, token)
        leader = leader_status.get("leader_id")
        if (
            not leader
            or leader_status.get("alive_replicas") != 5
            or leader_status.get("quorum_available") is not True
        ):
            raise LocalValidationError(
                f"initial status from {api_id} is not a healthy 5/5 quorum: "
                f"{leader_status}"
            )
        roles = {
            node_id: bool(status.get("role") == "leader")
            for node_id, status in leader_status.get("replicas", {}).items()
        }
        if sum(roles.values()) != 1 or not roles.get(leader):
            raise LocalValidationError(
                f"expected one leader, got {leader_status.get('replicas')}"
            )
        leader_term = _leader_term(leader_status)
        if leader_term is None:
            raise LocalValidationError(
                f"initial leader {leader} has no reported term: "
                f"{leader_status}"
            )
        checks["five_replicas_elected_one_leader"] = {
            "leader_id": leader,
            "term": leader_term,
            "alive_replicas": leader_status.get("alive_replicas"),
            "quorum_available": leader_status.get("quorum_available"),
            "roles": roles,
        }

        first = request_command(1)
        first_response = _post_command(api_http, cluster, token, first)
        _wait_all_apis_see(api_http, cluster, token, first["uid"])
        checks["write_before_failure"] = {
            "uid": first["uid"],
            "response_code": first_response.get("code"),
        }

        leader_pid_path = (
            workdir / ".sdcalctl" / "pids" / f"{leader}.pid"
        )
        if not leader_pid_path.is_file():
            raise LocalValidationError(
                f"missing PID file for leader {leader}: {leader_pid_path}"
            )
        leader_pid = int(
            leader_pid_path.read_text(encoding="utf-8").strip()
        )
        old_term = leader_term
        _terminate_pid(leader_pid, force=True)

        def new_leader_ready() -> Optional[Dict[str, Any]]:
            try:
                _, status = _api_status(api_http, cluster, token)
            except (LocalValidationError, OSError):
                return None
            new_leader = status.get("leader_id")
            new_term = _leader_term(status)
            if (
                not new_leader
                or new_leader == leader
                or status.get("quorum_available") is not True
                or status.get("alive_replicas") != 4
                or new_term is None
                or new_term <= old_term
            ):
                return None
            return status

        after_kill = wait_until(
            new_leader_ready,
            timeout=20.0,
            description="election of a new leader after leader kill",
        )
        new_leader = after_kill["leader_id"]
        if replica_healthy(leader):
            raise LocalValidationError(
                f"killed leader {leader} still answers /health"
            )
        checks["leader_kill_election"] = {
            "killed_leader": leader,
            "killed_pid": leader_pid,
            "new_leader": new_leader,
            "new_term": _leader_term(after_kill),
            "alive_replicas": after_kill.get("alive_replicas"),
            "quorum_available": after_kill.get("quorum_available"),
        }

        second = request_command(2)
        second_response = _post_command(
            api_http, cluster, token, second, api_id="api-2"
        )
        _wait_all_apis_see(api_http, cluster, token, second["uid"])
        _, new_leader_direct = replica_http.get(
            f"{cluster.replicas[new_leader].advertise_url}/status",
            internal_token=internal_token,
        )
        target_commit = int(new_leader_direct.get("commit_index") or 0)

        log_path = workdir / "logs" / f"{leader}-restart.log"
        log_handle = log_path.open("wb")
        restarted_argv = [
            sys.executable,
            "-B",
            "-m",
            "server.cmd.sdcal_replica",
            "--config",
            str(cluster_path),
            "--id",
            leader,
        ]
        restarted_started = time.monotonic()
        restarted = subprocess.Popen(
            restarted_argv,
            cwd=REPO_ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_until(
                lambda: replica_healthy(leader),
                timeout=30.0,
                description=f"restarted replica {leader} /health",
            )
        except LocalValidationError as exc:
            if restarted.poll() is not None:
                raise LocalValidationError(
                    f"restarted replica {leader} exited with "
                    f"{restarted.returncode}: {_log_tail(log_path)}"
                ) from exc
            raise LocalValidationError(
                f"{exc}: {_log_tail(log_path)}"
            ) from exc
        recorder.add(
            restarted_argv,
            returncode=0,
            duration_s=time.monotonic() - restarted_started,
            stdout=_log_tail(log_path),
            label="restart-killed-replica",
        )

        def restarted_caught_up() -> Optional[Dict[str, Any]]:
            if restarted.poll() is not None:
                return None
            try:
                status_code, payload = replica_http.get(
                    f"{cluster.replicas[leader].advertise_url}/status",
                    timeout=2.0,
                    internal_token=internal_token,
                )
            except (urllib.error.URLError, OSError, ValueError):
                return None
            if (
                status_code == 200
                and payload.get("role") == "follower"
                and payload.get("leader_id") == new_leader
                and int(payload.get("last_applied") or 0) >= target_commit
            ):
                return payload
            return None

        try:
            recovered = wait_until(
                restarted_caught_up,
                timeout=30.0,
                description=(
                    f"restarted replica {leader} to follow {new_leader} "
                    f"and apply through {target_commit}"
                ),
            )
        except LocalValidationError as exc:
            if restarted.poll() is not None:
                raise LocalValidationError(
                    f"restarted replica {leader} exited with "
                    f"{restarted.returncode}: {_log_tail(log_path)}"
                ) from exc
            raise LocalValidationError(f"{exc}: {_log_tail(log_path)}") from exc

        # Keep sdcalctl's PID file accurate for cleanup after the manual restart.
        leader_pid_path.write_text(
            f"{restarted.pid}\n", encoding="utf-8"
        )
        log_handle.close()

        _wait_all_apis_see(api_http, cluster, token, first["uid"])
        _wait_all_apis_see(api_http, cluster, token, second["uid"])
        db_path = (
            cluster.replicas[leader].data_dir / f"{leader}.db"
        )
        with sqlite3.connect(str(db_path)) as connection:
            integrity = connection.execute(
                "PRAGMA integrity_check"
            ).fetchone()[0]
        if integrity != "ok":
            raise LocalValidationError(
                f"SQLite integrity check for {leader} failed: {integrity}"
            )
        checks["replica_kill_restart_recovery"] = {
            "replica": leader,
            "restarted_pid": restarted.pid,
            "role": recovered.get("role"),
            "leader_id": recovered.get("leader_id"),
            "term": recovered.get("term"),
            "last_applied": recovered.get("last_applied"),
            "target_commit_index": target_commit,
            "sqlite_integrity": integrity,
            "events_visible": [first["uid"], second["uid"]],
        }
        checks["write_after_recovery"] = {
            "uid": second["uid"],
            "response_code": second_response.get("code"),
        }

        status_result = recorder.run(
            [
                sys.executable,
                "-B",
                "-m",
                "server.cmd.sdcalctl",
                "status",
                "--config",
                str(cluster_path),
            ],
            env,
            timeout=30.0,
            label="sdcalctl-status",
        )
        if status_result.returncode != 0:
            raise LocalValidationError(
                "sdcalctl status failed: "
                + (status_result.stderr or status_result.stdout)
            )
        if "alive=5/5" not in status_result.stdout or "quorum=yes" not in status_result.stdout:
            raise LocalValidationError(
                "sdcalctl status did not report 5/5 quorum: "
                + status_result.stdout
            )
        checks["sdcalctl_status_after_recovery"] = {
            "returncode": status_result.returncode,
            "quorum": "5/5",
        }

        verify_result = recorder.run(
            [
                sys.executable,
                "-B",
                str(REPO_ROOT / "deploy" / "verify_cluster.py"),
                "--config",
                str(cluster_path),
            ],
            env,
            timeout=45.0,
            label="verify_cluster-local",
        )
        if verify_result.returncode != 0:
            raise LocalValidationError(
                "verify_cluster.py --config failed: "
                + (verify_result.stderr or verify_result.stdout)
            )
        checks["verify_cluster_passed"] = {
            "returncode": verify_result.returncode,
            "output": verify_result.stdout.strip().splitlines(),
        }
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        print(f"FAILED: {error}", file=sys.stderr)

    finally:
        _stop_apis(api_processes)
        _cleanup_replicas(
            cluster_path,
            workdir,
            env,
            recorder,
            restarted=restarted,
        )

    passed = error is None
    result: Dict[str, Any] = {
        "task": "T18",
        "result": "passed" if passed else "failed",
        "os": platform.system(),
        "platform": sys.platform,
        "os_name": os.name,
        "python_version": platform.python_version(),
        "machine": platform.machine(),
        "workdir": str(workdir),
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "duration_s": round(time.time() - started, 3),
        "checks": checks,
        "commands": recorder.records,
    }
    if error is not None:
        result["error"] = error
    result_path.parent.mkdir(parents=True, exist_ok=True)
    result_path.write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    result["result_path"] = str(result_path)
    return result


def build_parser() -> argparse.ArgumentParser:
    """Create the local validation command-line parser."""
    parser = argparse.ArgumentParser(
        description="Validate localhost cluster.yaml on Linux or Windows"
    )
    parser.add_argument(
        "--workdir",
        default=None,
        help="directory for generated config, certs, logs and databases",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="path for the result JSON (default WORKDIR/results.json)",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run local validation and report the result path."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.workdir:
        workdir = Path(args.workdir)
    else:
        workdir = Path(tempfile.mkdtemp(prefix="sdcal-local-"))
    result = validate_local(workdir, Path(args.output) if args.output else None)
    print(f"{result['result'].upper()}: {result['os']} local validation")
    if result.get("error"):
        print(result["error"])
    print(f"results: {result['result_path']}")
    return 0 if result["result"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
