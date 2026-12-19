"""Operator actions over a validated multi-host ``cluster.yaml``."""

import ipaddress
import json
import math
import os
import shlex
import signal
import socket
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence

from cryptography import x509
from cryptography.x509.oid import ExtensionOID

from .cluster import DEFAULT_CLIENT_TIMEOUT, NativeRaftCluster
from .config import (
    CLUSTER_API_COUNT,
    CLUSTER_REPLICA_IDS,
    ClusterConfig,
    ReplicaSpec,
)
from .tls import ca_key_path

DEFAULT_RUNTIME = "docker"
DEFAULT_IMAGE = "sdcal-native:local"
DEFAULT_PROBE_SAMPLES = 10
DEFAULT_PROBE_TIMEOUT = 2.0
MIN_SECRET_LENGTH = 32
STOP_TIMEOUT = 15.0
STOP_POLL_INTERVAL = 0.05


class CtlError(RuntimeError):
    """Raised when an operator action would be unsafe or invalid."""


class SystemRunner:
    """Run, spawn and terminate local processes for the operator CLI."""

    def run(
        self, argv: Sequence[str], *, check: bool = True
    ) -> subprocess.CompletedProcess:
        """Run one command and raise ``CtlError`` on a non-zero exit."""
        result = subprocess.run(
            list(argv),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        if check and result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()
            if len(detail) > 500:
                detail = detail[-500:]
            raise CtlError(
                f"command failed ({result.returncode}): {shlex.join(argv)}: "
                f"{detail}"
            )
        return result

    def spawn(
        self,
        argv: Sequence[str],
        *,
        cwd: Optional[str] = None,
        log_path: Optional[str] = None,
    ) -> int:
        """Start one background process and return its PID."""
        log_handle = None
        try:
            if log_path is not None:
                path = Path(log_path)
                path.parent.mkdir(parents=True, exist_ok=True)
                log_handle = path.open("ab")
            else:
                log_handle = subprocess.DEVNULL
            options: Dict[str, Any] = {}
            if os.name == "nt":
                options["creationflags"] = getattr(
                    subprocess, "CREATE_NEW_PROCESS_GROUP", 0
                )
            else:
                options["start_new_session"] = True
            process = subprocess.Popen(
                list(argv),
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                close_fds=True,
                **options,
            )
            return int(process.pid)
        except OSError as exc:
            raise CtlError(
                f"could not start {shlex.join(argv)}: {exc}"
            ) from exc
        finally:
            if log_handle not in (None, subprocess.DEVNULL):
                log_handle.close()

    def terminate(self, pid: int, *, timeout: float = STOP_TIMEOUT) -> None:
        """Request graceful termination and wait until the process exits."""
        target = int(pid)
        try:
            os.kill(target, signal.SIGTERM)
        except OSError as exc:
            raise CtlError(f"could not terminate process {pid}: {exc}") from exc
        deadline = time.monotonic() + timeout
        while _process_alive(target):
            if time.monotonic() >= deadline:
                raise CtlError(
                    f"process {pid} did not stop within {timeout:g}s"
                )
            time.sleep(STOP_POLL_INTERVAL)


def _process_alive(pid: int) -> bool:
    """Return whether ``pid`` is still a running process."""
    if os.name == "nt":  # pragma: no cover - exercised on Windows only
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [
            wintypes.DWORD,
            wintypes.BOOL,
            wintypes.DWORD,
        ]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.DWORD),
        ]
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.OpenProcess(0x1000, False, int(pid))
        if not handle:
            return False
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259
        finally:
            kernel32.CloseHandle(handle)
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        contents = stat_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return False
    except OSError:
        pass
    else:
        try:
            state = contents.rsplit(")", 1)[1].split()[0]
        except (IndexError, ValueError):
            return True
        return state != "Z"
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def validate_cluster(cluster: ClusterConfig) -> List[str]:
    """Validate deployment files and return non-fatal placement warnings."""
    if len(cluster.replicas) != len(CLUSTER_REPLICA_IDS):
        raise CtlError(
            "raft: cluster must define exactly 5 replicas "
            f"(found {len(cluster.replicas)})"
        )
    if set(cluster.replicas) != set(CLUSTER_REPLICA_IDS):
        raise CtlError("raft: cluster replicas must be n0, n1, n2, n3, n4")
    if len(cluster.apis) != CLUSTER_API_COUNT:
        raise CtlError(
            "raft: cluster must define exactly 3 APIs "
            f"(found {len(cluster.apis)})"
        )

    _validate_certificate(cluster.tls_ca_file, "CA certificate")
    ca_key = ca_key_path(cluster.tls_ca_file)
    _require_file(ca_key, "CA private key")
    _validate_secret_file(cluster.internal_token_file, "internal token file")
    _validate_api_tokens(cluster.api_tokens_file)
    _validate_secret_file(cluster.auth_secret_file, "auth secret file")
    for replica_id in sorted(cluster.replicas):
        spec = cluster.replicas[replica_id]
        _validate_certificate(
            spec.tls_cert_file,
            f"replica {replica_id} certificate",
            advertise_url=spec.advertise_url,
        )
        _require_file(
            spec.tls_key_file, f"replica {replica_id} private key"
        )
    for api_id in sorted(cluster.apis):
        api = cluster.apis[api_id]
        if api.tls_cert_file is None and api.tls_key_file is None:
            continue
        if api.tls_cert_file is None or api.tls_key_file is None:
            raise CtlError(
                f"raft: API {api_id} must set both certificate and key"
            )
        _validate_certificate(
            api.tls_cert_file,
            f"API {api_id} certificate",
            advertise_url=api.advertise_url,
        )
        _require_file(api.tls_key_file, f"API {api_id} private key")
    return list(cluster.placement_warnings())


def docker_run_command(
    cluster: ClusterConfig, replica_id: str
) -> List[str]:
    """Render the ``docker run`` command for one replica."""
    spec = _replica_spec(cluster, replica_id)
    image = f"{os.environ.get('SDCAL_NATIVE_IMAGE', DEFAULT_IMAGE)}-replica"
    command = [
        "docker",
        "run",
        "-d",
        "--restart",
        "unless-stopped",
        "--name",
        f"sdcal-replica-{spec.id}",
        "--network",
        "host",
        "--no-healthcheck",
    ]
    readonly_paths = [
        cluster.source,
        cluster.tls_ca_file,
        spec.tls_cert_file,
        spec.tls_key_file,
        cluster.internal_token_file,
        cluster.api_tokens_file,
        cluster.auth_secret_file,
    ]
    for path in readonly_paths:
        command.extend(["-v", f"{path}:{path}:ro"])
    command.extend(["-v", f"{spec.data_dir}:{spec.data_dir}"])
    command.extend(
        [
            image,
            "--config",
            str(cluster.source),
            "--id",
            spec.id,
        ]
    )
    return command


def native_replica_command(
    cluster: ClusterConfig, replica_id: str
) -> List[str]:
    """Render the native Python command for one replica."""
    spec = _replica_spec(cluster, replica_id)
    return [
        sys.executable,
        "-m",
        "server.cmd.sdcal_replica",
        "--config",
        str(cluster.source),
        "--id",
        spec.id,
    ]


def systemd_unit(cluster: ClusterConfig, replica_id: str) -> str:
    """Render a systemd unit that supervises one replica on failure."""
    spec = _replica_spec(cluster, replica_id)
    exec_start = shlex.join(native_replica_command(cluster, spec.id))
    return (
        "[Unit]\n"
        f"Description=SD Calendario native Raft replica {spec.id}\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n"
        "\n"
        "[Service]\n"
        "Type=simple\n"
        f"WorkingDirectory={_quote_unit_path(_repo_root())}\n"
        f"ExecStart={exec_start}\n"
        "Restart=on-failure\n"
        "RestartSec=2\n"
        "\n"
        "[Install]\n"
        "WantedBy=multi-user.target\n"
    )


def haproxy_config(cluster: ClusterConfig) -> str:
    """Render plain HAProxy load-balancing plumbing for the API entries."""
    lines = [
        "# Plain load-balancing plumbing; stop replicas or APIs independently.",
        "frontend sdcal_apis",
        "  bind *:8080",
        "  default_backend sdcal_apis",
        "",
        "backend sdcal_apis",
        "  balance roundrobin",
    ]
    for api_id in sorted(cluster.apis):
        api = cluster.apis[api_id]
        lines.append(
            f"  server {api.id} {api.bind_host}:{api.bind_port} check"
        )
    return "\n".join(lines) + "\n"


def caddy_config(cluster: ClusterConfig) -> str:
    """Render plain Caddy reverse-proxy plumbing for the API entries."""
    upstreams = " ".join(
        cluster.apis[api_id].advertise_url for api_id in sorted(cluster.apis)
    )
    return (
        "# Plain load-balancing plumbing; stop replicas or APIs independently.\n"
        ":8080 {\n"
        f"  reverse_proxy {upstreams}\n"
        "}\n"
    )


def up_host(
    cluster: ClusterConfig,
    host: str,
    *,
    runtime: str = DEFAULT_RUNTIME,
    runner: Optional[Any] = None,
    dry_run: bool = False,
) -> List[str]:
    """Start only the replicas assigned to ``host`` and return commands run."""
    runtime_name = _normalize_runtime(runtime)
    targets = _replicas_for_host(cluster, host)
    process_runner = runner if runner is not None else SystemRunner()
    lines: List[str] = []
    for spec in targets:
        if runtime_name == "docker":
            command = docker_run_command(cluster, spec.id)
            line = shlex.join(command)
            lines.append(line)
            if not dry_run:
                _run_checked(process_runner, command)
        else:
            command = native_replica_command(cluster, spec.id)
            line = shlex.join(command)
            lines.append(line)
            if not dry_run:
                log_path = _log_dir(cluster) / f"{spec.id}.log"
                pid = process_runner.spawn(
                    command,
                    cwd=str(_repo_root()),
                    log_path=str(log_path),
                )
                if pid is not None:
                    _write_pid(cluster, spec.id, int(pid))
    return lines


def down_host(
    cluster: ClusterConfig,
    host: str,
    *,
    runtime: str = DEFAULT_RUNTIME,
    runner: Optional[Any] = None,
    dry_run: bool = False,
) -> List[str]:
    """Stop only the replicas assigned to ``host``."""
    runtime_name = _normalize_runtime(runtime)
    targets = _replicas_for_host(cluster, host)
    process_runner = runner if runner is not None else SystemRunner()
    lines: List[str] = []
    for spec in targets:
        if runtime_name == "docker":
            command = ["docker", "rm", "-f", f"sdcal-replica-{spec.id}"]
            lines.append(shlex.join(command))
            if not dry_run:
                _run_checked(process_runner, command)
        else:
            pid_path = _pid_path(cluster, spec.id)
            if dry_run:
                lines.append(
                    f"terminate native replica {spec.id} "
                    f"(pid file {pid_path})"
                )
                continue
            if not pid_path.is_file():
                raise CtlError(
                    f"raft: no PID file for native replica {spec.id}: "
                    f"{pid_path}"
                )
            try:
                pid = int(pid_path.read_text(encoding="utf-8").strip())
            except (OSError, ValueError) as exc:
                raise CtlError(
                    f"raft: invalid PID file for replica {spec.id}: {pid_path}"
                ) from exc
            process_runner.terminate(pid)
            pid_path.unlink(missing_ok=True)
            lines.append(f"terminated native replica {spec.id} pid={pid}")
    return lines


def get_status(
    cluster: ClusterConfig,
    *,
    client_factory: Optional[Callable[..., Any]] = None,
    timeout: float = DEFAULT_CLIENT_TIMEOUT,
) -> Dict[str, Any]:
    """Query every replica and normalize the aggregate consensus view."""
    urls = {
        replica_id: spec.advertise_url
        for replica_id, spec in cluster.replicas.items()
    }
    kwargs = _status_client_options(cluster, timeout)
    factory = client_factory if client_factory is not None else NativeRaftCluster
    client = None
    try:
        client = factory(urls, **kwargs)
        payload = client.status()
    except CtlError:
        raise
    except Exception as exc:
        raise CtlError(f"raft: could not read cluster status: {exc}") from exc
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
    return _normalize_status(cluster, payload)


def format_status(snapshot: Mapping[str, Any]) -> str:
    """Render consensus and per-replica status as stable text lines."""
    replicas = snapshot.get("replicas")
    if not isinstance(replicas, Mapping):
        replicas = {}
    expected_ids = list(
        snapshot.get("expected_ids")
        or snapshot.get("expected_replicas_ids")
        or replicas.keys()
    )
    raw_alive = snapshot.get("alive_replicas")
    if isinstance(raw_alive, (list, tuple, set)):
        alive_ids = [str(node_id) for node_id in raw_alive]
    elif isinstance(raw_alive, int) and not isinstance(raw_alive, bool):
        alive_ids = [
            str(node_id)
            for node_id in expected_ids
            if str(node_id) in replicas
        ]
    else:
        alive_ids = [str(node_id) for node_id in replicas.keys()]
    expected = int(
        snapshot.get("expected_replicas")
        or len(expected_ids)
        or len(replicas)
    )
    alive_set = set(alive_ids)
    leader = snapshot.get("leader_id")
    if leader is None:
        for node_id, status in replicas.items():
            if isinstance(status, Mapping) and status.get("role") == "leader":
                leader = node_id
                break
    term = snapshot.get("term")
    if term is None:
        term = _leader_value(replicas, leader, "term", 0)
    applied = snapshot.get("applied_index")
    if applied is None:
        applied = _leader_value(
            replicas,
            leader,
            ("last_applied", "applied_index", "commit_index"),
            0,
        )
    quorum = bool(
        snapshot.get("quorum_available")
        if "quorum_available" in snapshot
        else len(alive_ids) >= (expected // 2 + 1)
    )
    leader_text = str(leader) if leader is not None else "none"
    lines = [
        f"leader={leader_text} term={term} applied_index={applied} "
        f"alive={len(alive_ids)}/{expected} "
        f"quorum={'yes' if quorum else 'no'}"
    ]
    ordered_ids = [str(node_id) for node_id in expected_ids]
    for node_id in sorted(replicas):
        if str(node_id) not in ordered_ids:
            ordered_ids.append(str(node_id))
    for node_id in ordered_ids:
        status = replicas.get(node_id)
        if not isinstance(status, Mapping):
            lines.append(f"{node_id} reachable=no")
            continue
        role = status.get("role", "unknown")
        node_term = status.get("term", 0)
        node_applied = status.get(
            "last_applied", status.get("applied_index", 0)
        )
        node_commit = status.get("commit_index", "unknown")
        reachable = "yes" if node_id in alive_set else "no"
        lines.append(
            f"{node_id} reachable={reachable} role={role} "
            f"term={node_term} applied_index={node_applied} "
            f"commit_index={node_commit}"
        )
    return "\n".join(lines)


def rolling_restart(
    cluster: ClusterConfig,
    host: str,
    *,
    runtime: str = DEFAULT_RUNTIME,
    runner: Optional[Any] = None,
    status_provider: Optional[Callable[[], Mapping[str, Any]]] = None,
    dry_run: bool = False,
    wait_timeout: float = 30.0,
    poll_interval: float = 0.25,
) -> List[str]:
    """Restart host replicas one at a time while preserving Raft quorum."""
    if (
        not isinstance(wait_timeout, (int, float))
        or isinstance(wait_timeout, bool)
        or not math.isfinite(wait_timeout)
        or wait_timeout < 0
    ):
        raise CtlError("raft: wait_timeout must be non-negative")
    if (
        not isinstance(poll_interval, (int, float))
        or isinstance(poll_interval, bool)
        or not math.isfinite(poll_interval)
        or poll_interval <= 0
    ):
        raise CtlError("raft: poll_interval must be positive")
    runtime_name = _normalize_runtime(runtime)
    targets = _replicas_for_host(cluster, host)
    process_runner = runner if runner is not None else SystemRunner()
    provider = (
        status_provider
        if status_provider is not None
        else (lambda: get_status(cluster))
    )
    quorum_size = len(cluster.replicas) // 2 + 1
    initial = _current_status(cluster, provider)
    leader_id = initial.get("leader_id")
    if leader_id is None:
        for node_id, status in initial["replicas"].items():
            if isinstance(status, Mapping) and status.get("role") == "leader":
                leader_id = node_id
                break
    ordered = [spec for spec in targets if spec.id != leader_id]
    ordered.extend(spec for spec in targets if spec.id == leader_id)
    lines: List[str] = []
    for spec in ordered:
        snapshot = _current_status(cluster, provider)
        healthy = list(snapshot.get("alive_replicas") or [])
        if spec.id in healthy and len(healthy) - 1 < quorum_size:
            raise CtlError(
                f"raft: refusing to restart {spec.id}: only "
                f"{len(healthy)} healthy replica(s), losing one would leave "
                f"fewer than quorum {quorum_size}"
            )
        if runtime_name == "docker":
            command = [
                "docker",
                "restart",
                f"sdcal-replica-{spec.id}",
            ]
            line = shlex.join(command)
        else:
            command = native_replica_command(cluster, spec.id)
            line = f"restart native replica {spec.id}: {shlex.join(command)}"
        lines.append(line)
        if dry_run:
            continue
        if runtime_name == "docker":
            _run_checked(process_runner, command)
        else:
            _restart_native_replica(cluster, spec, process_runner)
        _wait_for_replica_recovery(
            cluster,
            provider,
            spec.id,
            quorum_size,
            wait_timeout=float(wait_timeout),
            poll_interval=float(poll_interval),
        )
    return lines


def probe_cluster(
    cluster: ClusterConfig,
    *,
    samples: int = DEFAULT_PROBE_SAMPLES,
    timeout: float = DEFAULT_PROBE_TIMEOUT,
    rtt_func: Optional[Callable[[ReplicaSpec, float], float]] = None,
) -> Dict[str, Any]:
    """Measure replica RTT samples and suggest a timeout profile."""
    if (
        not isinstance(samples, int)
        or isinstance(samples, bool)
        or samples < 1
    ):
        raise CtlError("raft: probe samples must be a positive integer")
    if (
        not isinstance(timeout, (int, float))
        or isinstance(timeout, bool)
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        raise CtlError("raft: probe timeout must be positive")
    specs = [
        cluster.replicas[replica_id]
        for replica_id in sorted(cluster.replicas)
    ]
    if not specs:
        raise CtlError("raft: cluster has no replica to probe")
    measurer = rtt_func if rtt_func is not None else _measure_rtt
    measurements: List[float] = []
    for index in range(samples):
        spec = specs[index % len(specs)]
        try:
            value = measurer(spec, float(timeout))
        except CtlError:
            raise
        except Exception as exc:
            raise CtlError(
                f"raft: RTT probe to {spec.id} failed: {exc}"
            ) from exc
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not math.isfinite(value)
            or value < 0
        ):
            raise CtlError(
                f"raft: RTT probe to {spec.id} returned invalid value "
                f"{value!r}"
            )
        measurements.append(float(value))
    p50 = _percentile(measurements, 50.0)
    p99 = _percentile(measurements, 99.0)
    return {
        "samples": len(measurements),
        "profile": suggest_profile(measurements),
        "p50_ms": p50,
        "p99_ms": p99,
        "min_ms": min(measurements),
        "max_ms": max(measurements),
        "rtts_ms": measurements,
    }


def suggest_profile(rtts_ms: Iterable[float]) -> str:
    """Map measured RTT distribution to local, lan or wan profile."""
    values = []
    for value in rtts_ms:
        if (
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not math.isfinite(value)
            or value < 0
        ):
            raise CtlError(f"raft: invalid RTT sample {value!r}")
        values.append(float(value))
    if not values:
        raise CtlError("raft: at least one RTT sample is required")
    p50 = _percentile(values, 50.0)
    p99 = _percentile(values, 99.0)
    if p50 <= 1.0:
        return "local"
    if p99 <= 10.0:
        return "lan"
    return "wan"


def _validate_certificate(
    path: Path,
    kind: str,
    *,
    advertise_url: Optional[str] = None,
) -> None:
    _require_file(path, kind)
    try:
        certificate = x509.load_pem_x509_certificate(
            Path(path).read_bytes()
        )
    except (OSError, ValueError) as exc:
        raise CtlError(
            f"raft: invalid {kind} file {path}: {exc}"
        ) from exc
    now = datetime.now(timezone.utc)
    if (
        certificate.not_valid_after_utc < now
        or certificate.not_valid_before_utc > now
    ):
        raise CtlError(f"raft: {kind} is expired or not yet valid: {path}")
    if advertise_url is None:
        return
    host = urllib.parse.urlsplit(advertise_url).hostname
    if not host:
        raise CtlError(
            f"raft: cannot check {kind} against {advertise_url!r}"
        )
    try:
        san = certificate.extensions.get_extension_for_oid(
            ExtensionOID.SUBJECT_ALTERNATIVE_NAME
        ).value
    except x509.ExtensionNotFound as exc:
        raise CtlError(f"raft: {kind} has no SAN for {host}") from exc
    matched = False
    for name in san:
        if isinstance(name, x509.IPAddress):
            try:
                if name.value == ipaddress.ip_address(host):
                    matched = True
                    break
            except ValueError:
                continue
        elif isinstance(name, x509.DNSName) and name.value == host:
            matched = True
            break
    if not matched:
        raise CtlError(
            f"raft: {kind} SAN does not match advertised host {host!r}"
        )


def _validate_secret_file(path: Path, kind: str) -> None:
    _require_file(path, kind)
    try:
        value = Path(path).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise CtlError(f"raft: cannot read {kind} {path}: {exc}") from exc
    if not value:
        raise CtlError(f"raft: {kind} is empty: {path}")
    if len(value) < MIN_SECRET_LENGTH:
        raise CtlError(
            f"raft: {kind} must be at least {MIN_SECRET_LENGTH} "
            f"characters: {path}"
        )


def _validate_api_tokens(path: Path) -> None:
    _require_file(path, "API tokens file")
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CtlError(f"raft: invalid API tokens file {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise CtlError("raft: API tokens file must contain a JSON object")
    for user, tokens in payload.items():
        token_list = tokens if isinstance(tokens, list) else [tokens]
        if (
            not isinstance(user, str)
            or not user.strip()
            or not token_list
            or any(
                not isinstance(token, str)
                or len(token) < MIN_SECRET_LENGTH
                for token in token_list
            )
        ):
            raise CtlError(
                "raft: API tokens file entries must map non-empty users "
                "to token(s) of at least "
                f"{MIN_SECRET_LENGTH} characters: {path}"
            )


def _require_file(path: Path, kind: str) -> None:
    if not Path(path).is_file():
        raise CtlError(f"raft: missing {kind}: {path}")


def _replica_spec(cluster: ClusterConfig, replica_id: str) -> ReplicaSpec:
    try:
        return cluster.replicas[replica_id]
    except KeyError as exc:
        raise CtlError(
            f"raft: unknown replica {replica_id!r} in cluster config"
        ) from exc


def _replicas_for_host(
    cluster: ClusterConfig, host: str
) -> List[ReplicaSpec]:
    if not isinstance(host, str) or not host.strip():
        raise CtlError("raft: host name is required")
    targets = [
        cluster.replicas[replica_id]
        for replica_id in sorted(cluster.replicas)
        if cluster.replicas[replica_id].host == host
    ]
    if not targets:
        raise CtlError(f"raft: no replicas assigned to host {host!r}")
    return targets


def _normalize_runtime(runtime: str) -> str:
    if not isinstance(runtime, str):
        raise CtlError("raft: runtime must be docker or native")
    name = runtime.strip().lower()
    if name not in ("docker", "native"):
        raise CtlError("raft: runtime must be docker or native")
    return name


def _run_checked(runner: Any, argv: Sequence[str]) -> Any:
    try:
        return runner.run(argv, check=True)
    except CtlError:
        raise
    except Exception as exc:
        raise CtlError(
            f"command failed: {shlex.join(argv)}: {exc}"
        ) from exc


def _log_dir(cluster: ClusterConfig) -> Path:
    return cluster.source.parent / ".sdcalctl" / "logs"


def _state_dir(cluster: ClusterConfig) -> Path:
    return cluster.source.parent / ".sdcalctl" / "pids"


def _pid_path(cluster: ClusterConfig, replica_id: str) -> Path:
    return _state_dir(cluster) / f"{replica_id}.pid"


def _write_pid(cluster: ClusterConfig, replica_id: str, pid: int) -> None:
    path = _pid_path(cluster, replica_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{pid}\n", encoding="utf-8")


def _restart_native_replica(
    cluster: ClusterConfig, spec: ReplicaSpec, runner: Any
) -> None:
    pid_path = _pid_path(cluster, spec.id)
    if pid_path.is_file():
        try:
            pid = int(pid_path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError) as exc:
            raise CtlError(
                f"raft: invalid PID file for replica {spec.id}: {pid_path}"
            ) from exc
        runner.terminate(pid)
        pid_path.unlink(missing_ok=True)
    command = native_replica_command(cluster, spec.id)
    pid = runner.spawn(
        command,
        cwd=str(_repo_root()),
        log_path=str(_log_dir(cluster) / f"{spec.id}.log"),
    )
    if pid is not None:
        _write_pid(cluster, spec.id, int(pid))


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _quote_unit_path(path: Path) -> str:
    text = str(path)
    if any(character.isspace() for character in text):
        escaped = text.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    return text


def _status_client_options(
    cluster: ClusterConfig, timeout: float
) -> Dict[str, Any]:
    options: Dict[str, Any] = {"timeout": timeout}
    token_file = cluster.internal_token_file
    if token_file.is_file():
        try:
            token = token_file.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise CtlError(
                f"raft: cannot read internal token file {token_file}: {exc}"
            ) from exc
        if token:
            options["internal_token"] = token
    ca_file = cluster.tls_ca_file
    if ca_file.is_file():
        cert_path = None
        key_path = None
        for replica_id in sorted(cluster.replicas):
            spec = cluster.replicas[replica_id]
            if spec.tls_cert_file.is_file() and spec.tls_key_file.is_file():
                cert_path = spec.tls_cert_file
                key_path = spec.tls_key_file
                break
        if cert_path is not None and key_path is not None:
            options["ca_file"] = str(ca_file)
            options["cert_file"] = str(cert_path)
            options["key_file"] = str(key_path)
    return options


def _current_status(
    cluster: ClusterConfig,
    provider: Callable[[], Mapping[str, Any]],
) -> Dict[str, Any]:
    try:
        payload = provider()
    except CtlError:
        raise
    except Exception as exc:
        raise CtlError(f"raft: could not read cluster status: {exc}") from exc
    return _normalize_status(cluster, payload)


def _wait_for_replica_recovery(
    cluster: ClusterConfig,
    provider: Callable[[], Mapping[str, Any]],
    replica_id: str,
    quorum_size: int,
    *,
    wait_timeout: float,
    poll_interval: float,
) -> None:
    deadline = time.monotonic() + wait_timeout
    last_error: Optional[BaseException] = None
    last_alive: List[str] = []
    while True:
        try:
            after = _current_status(cluster, provider)
            alive_after = list(after.get("alive_replicas") or [])
            last_alive = alive_after
            last_error = None
            if replica_id in alive_after and len(alive_after) >= quorum_size:
                return
        except CtlError as exc:
            last_error = exc
        if time.monotonic() >= deadline:
            break
        time.sleep(poll_interval)
    detail = (
        f"last error: {last_error}"
        if last_error is not None
        else f"{len(last_alive)} healthy"
    )
    raise CtlError(
        f"raft: replica {replica_id} did not recover healthy quorum "
        f"after restart (quorum {quorum_size}, {detail})"
    )


def _normalize_status(
    cluster: ClusterConfig, payload: Any
) -> Dict[str, Any]:
    if not isinstance(payload, Mapping):
        raise CtlError("raft: cluster status response must be a mapping")
    raw_replicas = payload.get("replicas")
    replicas: Dict[str, Any] = {}
    if isinstance(raw_replicas, Mapping):
        replicas = {
            str(node_id): status
            for node_id, status in raw_replicas.items()
        }
    expected_ids = sorted(cluster.replicas)
    alive_ids = [
        node_id
        for node_id in expected_ids
        if isinstance(replicas.get(node_id), Mapping)
    ]
    leader_id = payload.get("leader_id")
    if leader_id is not None:
        leader_id = str(leader_id)
    if leader_id is None:
        for node_id, status in replicas.items():
            if isinstance(status, Mapping) and status.get("role") == "leader":
                leader_id = node_id
                break
    term = payload.get("term")
    if term is None:
        term = _leader_value(replicas, leader_id, "term", 0)
    applied = payload.get("applied_index")
    if applied is None:
        applied = _leader_value(
            replicas,
            leader_id,
            ("last_applied", "applied_index", "commit_index"),
            0,
        )
    quorum_size = int(
        payload.get("quorum_size") or (len(expected_ids) // 2 + 1)
    )
    if "quorum_available" in payload:
        quorum_available = bool(payload.get("quorum_available"))
    else:
        quorum_available = len(alive_ids) >= quorum_size
    result = dict(payload)
    result.update(
        {
            "leader_id": leader_id,
            "term": term,
            "applied_index": applied,
            "replicas": replicas,
            "alive_replicas": alive_ids,
            "unreachable_replicas": [
                node_id
                for node_id in expected_ids
                if node_id not in alive_ids
            ],
            "expected_ids": expected_ids,
            "expected_replicas": len(expected_ids),
            "quorum_size": quorum_size,
            "quorum_available": quorum_available,
        }
    )
    return result


def _leader_value(
    replicas: Mapping[str, Any],
    leader_id: Optional[str],
    field: Any,
    default: Any,
) -> Any:
    status = replicas.get(leader_id) if leader_id is not None else None
    if isinstance(status, Mapping):
        names = (
            field if isinstance(field, (tuple, list)) else (field,)
        )
        for name in names:
            if name in status and status[name] is not None:
                return status[name]
    values = []
    if isinstance(field, (tuple, list)):
        names = field
    else:
        names = (field,)
    for candidate in replicas.values():
        if not isinstance(candidate, Mapping):
            continue
        for name in names:
            value = candidate.get(name)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                values.append(value)
                break
    if values:
        return max(values)
    return default


def _percentile(values: Sequence[float], percentile: float) -> float:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        raise CtlError("raft: at least one sample is required")
    rank = math.ceil((percentile / 100.0) * len(ordered))
    index = max(0, min(len(ordered) - 1, rank - 1))
    return float(ordered[index])


def _measure_rtt(spec: ReplicaSpec, timeout: float) -> float:
    parsed = urllib.parse.urlsplit(spec.advertise_url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise CtlError(
            f"raft: invalid advertise_url for RTT probe: {spec.advertise_url}"
        )
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    started = time.monotonic()
    try:
        with socket.create_connection(
            (parsed.hostname, port), timeout=timeout
        ):
            pass
    except OSError as exc:
        raise CtlError(
            f"raft: RTT probe to {spec.advertise_url} failed: {exc}"
        ) from exc
    return (time.monotonic() - started) * 1000.0
