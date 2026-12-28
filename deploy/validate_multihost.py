#!/usr/bin/env python3
"""Validate the native cluster on Linux across LAN/WAN network faults.

The harness models several Linux hosts with network namespaces connected by a
bridge. Each replica binds only inside its assigned host namespace and uses
mutual TLS plus the shared internal token. ``tc netem`` applies LAN/WAN
latency, jitter and loss; ``iptables`` drops host traffic for partitions.

Run it as a privileged Linux user, or let it re-enter a rootless user+network
namespace with ``unshare -Urnm`` on hosts that allow unprivileged user
namespaces. All changes are scoped to temporary namespaces/config directories.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import http.client
import json
import os
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import yaml

from server.native.auth import INTERNAL_TOKEN_HEADER
from server.native.cluster import PooledHttpClient
from server.native.config import ClusterConfig, load_cluster_config
from server.native.ctl import CtlError, validate_cluster
from server.native.profiles import get_timeout_profile
from server.native.tls import (
    create_client_ssl_context,
    generate_certificates,
)


BRIDGE_NAME = "sdcal17br"
BRIDGE_IP = "10.200.0.1"
HOST_IP_BASE = 11
HOST_NETMASK = 24
REPLICA_BASE_PORT = 8090
API_BASE_PORT = 8081
DEFAULT_WINDOWS = 5
DEFAULT_WINDOW_SECONDS = 5.0
DEFAULT_LEADER_TIMEOUT = 35.0
DEFAULT_WRITE_TIMEOUT = 15.0
MULTIHOST_DISTRIBUTIONS = ("1-1-1-1-1",)

ALL_SCENARIOS = (
    "host-loss",
    "two-host-loss",
    "minority-partition",
    "isolated-leader",
    "packet-loss",
    "high-latency",
    "rolling-restart",
    "replica-restart",
    "empty-data-replacement",
    "no-duplicate-writes",
    "one-leader-per-term",
)

SCENARIO_DESCRIPTIONS = {
    "host-loss": (
        "Lose the host holding the current leader: kill its replicas and "
        "bring its link down; remaining quorum elects, writes, then the "
        "host recovers from disk and catches up."
    ),
    "two-host-loss": (
        "Lose the host holding the current leader and a second distinct "
        "host at the same time: three replicas remain, elect a leader, "
        "commit writes, then both hosts recover and catch up."
    ),
    "minority-partition": (
        "Isolate a non-leader host with iptables DROP (connection timeouts, "
        "not SIGSTOP); majority continues and the minority catches up."
    ),
    "isolated-leader": (
        "Isolate the current leader's host with iptables DROP; majority "
        "elects a new leader and the old leader steps down after healing."
    ),
    "packet-loss": (
        "Apply 1% netem packet loss to every host, run workloads and a "
        "quiet stability window, and assert no term/leader churn."
    ),
    "high-latency": (
        "WAN profile only: apply 100ms +/- 50ms one-way latency with 1% loss "
        "and verify stable leadership and committed writes."
    ),
    "rolling-restart": (
        "Restart followers first and the leader last, one replica at a "
        "time, while preserving healthy quorum and applied data."
    ),
    "replica-restart": (
        "Restart one replica from its own SQLite file and verify state, "
        "term and applied data do not regress."
    ),
    "empty-data-replacement": (
        "Delete one follower's data directory, restart it empty and verify "
        "InstallSnapshot catches it up to the leader's compacted state."
    ),
    "no-duplicate-writes": (
        "Retry one msg_id after a follower recovery; it must deduplicate and "
        "appear once in the leader's replicated history."
    ),
    "one-leader-per-term": (
        "Assert no two observed replicas ever claimed leadership in the same "
        "term across every scenario."
    ),
}

SCENARIO_PROFILES = {
    "host-loss": ("lan", "wan"),
    "two-host-loss": ("lan", "wan"),
    "minority-partition": ("lan", "wan"),
    "isolated-leader": ("lan", "wan"),
    "packet-loss": ("lan", "wan"),
    "high-latency": ("wan",),
    "rolling-restart": ("lan", "wan"),
    "replica-restart": ("lan", "wan"),
    "empty-data-replacement": ("lan", "wan"),
    "no-duplicate-writes": ("lan", "wan"),
    "one-leader-per-term": ("lan", "wan"),
}


class ValidationFailure(RuntimeError):
    """Raised when a scenario assertion fails."""


@dataclass(frozen=True)
class Topology:
    """Placement of the five replicas across logical Linux hosts."""

    name: str
    hosts: Tuple[str, ...]
    placements: Mapping[str, str]

    def ip(self, host: str) -> str:
        """Return the private bridge IP assigned to one logical host."""
        index = self.hosts.index(host)
        return f"10.200.0.{HOST_IP_BASE + index}"

    def replicas_for_host(self, host: str) -> List[str]:
        """Return replica IDs placed on one host, in stable order."""
        return sorted(
            node_id
            for node_id, placed in self.placements.items()
            if placed == host
        )

    def host_for_replica(self, node_id: str) -> str:
        """Return the logical host holding one replica."""
        return self.placements[node_id]


def build_topology(name: str) -> Topology:
    """Build the strict one-replica-per-node distribution."""
    if name == "1-1-1-1-1":
        return Topology(
            name=name,
            hosts=("host-a", "host-b", "host-c", "host-d", "host-e"),
            placements={f"n{i}": f"host-{chr(ord('a') + i)}" for i in range(5)},
        )
    raise ValueError(
        "distribution must be one of: " + ", ".join(MULTIHOST_DISTRIBUTIONS)
    )


def namespace_prefix() -> str:
    """Return a per-process prefix keeping host netns names collision-free."""
    return f"sdcal17-{os.getpid()}"


def namespace_for(host: str) -> str:
    """Return the network namespace name for one logical host."""
    return f"{namespace_prefix()}-{host}"


def root_veth(host: str) -> str:
    """Return the bridge-side veth name for a logical host (<=15 chars)."""
    topology = build_topology("1-1-1-1-1")
    index = topology.hosts.index(host) if host in topology.hosts else 0
    return f"sdv17{index}"


def network_setup_commands(topology: Topology) -> List[List[str]]:
    """Return the netns/bridge/veth setup commands for a topology."""
    commands: List[List[str]] = [
        ["ip", "link", "add", BRIDGE_NAME, "type", "bridge"],
        [
            "ip",
            "addr",
            "add",
            f"{BRIDGE_IP}/{HOST_NETMASK}",
            "dev",
            BRIDGE_NAME,
        ],
        ["ip", "link", "set", BRIDGE_NAME, "up"],
    ]
    for index, host in enumerate(topology.hosts):
        ns = namespace_for(host)
        veth = f"sdv17{index}"
        commands.extend(
            [
                ["ip", "netns", "add", ns],
                [
                    "ip",
                    "link",
                    "add",
                    veth,
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "eth0",
                ],
                ["ip", "link", "set", "eth0", "netns", ns],
                ["ip", "link", "set", veth, "master", BRIDGE_NAME],
                ["ip", "link", "set", veth, "up"],
                [
                    "ip",
                    "netns",
                    "exec",
                    ns,
                    "ip",
                    "addr",
                    "add",
                    f"{topology.ip(host)}/{HOST_NETMASK}",
                    "dev",
                    "eth0",
                ],
                ["ip", "netns", "exec", ns, "ip", "link", "set", "lo", "up"],
                [
                    "ip",
                    "netns",
                    "exec",
                    ns,
                    "ip",
                    "link",
                    "set",
                    "eth0",
                    "up",
                ],
            ]
        )
    return commands


def network_teardown_commands(topology: Topology) -> List[List[str]]:
    """Return cleanup commands in reverse dependency order."""
    commands: List[List[str]] = []
    for index in range(len(topology.hosts) - 1, -1, -1):
        host = topology.hosts[index]
        ns = namespace_for(host)
        commands.append(["ip", "link", "del", f"sdv17{index}"])
        commands.append(["ip", "netns", "del", ns])
    commands.append(["ip", "link", "del", BRIDGE_NAME])
    return commands


def netem_args(profile: str, mode: str = "base") -> List[str]:
    """Return `tc netem` arguments for base, loss, or high-latency mode.

    LAN uses 1 ms +/- 1 ms per direction (about 1-5 ms RTT). WAN uses
    50 ms +/- 25 ms per direction with 1% loss (about 50-150 ms RTT).
    The high-latency stress mode doubles the delay while keeping the WAN
    profile's 1 s transport timeout and 3-6 s election range.
    """
    if mode == "base":
        if profile == "lan":
            return ["delay", "1ms", "1ms"]
        if profile == "wan":
            return ["delay", "50ms", "25ms", "loss", "1%"]
    elif mode == "loss":
        if profile == "lan":
            return ["delay", "1ms", "1ms", "loss", "1%"]
        if profile == "wan":
            return ["delay", "50ms", "25ms", "loss", "1%"]
    elif mode == "high-latency":
        if profile == "wan":
            return ["delay", "100ms", "50ms", "loss", "1%"]
    raise ValueError(f"unsupported netem mode/profile: {mode}/{profile}")


def apply_netem_commands(
    topology: Topology, profile: str, mode: str = "base"
) -> List[List[str]]:
    """Build `tc qdisc replace` commands on every host namespace."""
    args = netem_args(profile, mode)
    return [
        [
            "ip",
            "netns",
            "exec",
            namespace_for(host),
            "tc",
            "qdisc",
            "replace",
            "dev",
            "eth0",
            "root",
            "netem",
            *args,
        ]
        for host in topology.hosts
    ]


def partition_commands(host: str, *, enabled: bool = True) -> List[List[str]]:
    """Build iptables DROP/undo rules isolating one host's eth0."""
    ns = namespace_for(host)
    action = "-I" if enabled else "-D"
    return [
        [
            "ip",
            "netns",
            "exec",
            ns,
            "iptables",
            action,
            "INPUT",
            "-i",
            "eth0",
            "-j",
            "DROP",
        ],
        [
            "ip",
            "netns",
            "exec",
            ns,
            "iptables",
            action,
            "OUTPUT",
            "-o",
            "eth0",
            "-j",
            "DROP",
        ],
    ]


def link_state_command(host: str, up: bool) -> List[str]:
    """Bring a host's bridge-side veth up or down."""
    topology = build_topology("1-1-1-1-1")
    index = topology.hosts.index(host) if host in topology.hosts else 0
    return [
        "ip",
        "link",
        "set",
        f"sdv17{index}",
        "up" if up else "down",
    ]


def build_plan(
    topology: Topology,
    profile: str,
    scenarios: Sequence[str],
    workdir: Path,
) -> Dict[str, Any]:
    """Describe the topology, commands and scenario matrix for dry-run."""
    config_path = workdir / "cluster.yaml"
    hosts = []
    for host in topology.hosts:
        hosts.append(
            {
                "host": host,
                "namespace": namespace_for(host),
                "ip": topology.ip(host),
                "replicas": topology.replicas_for_host(host),
            }
        )
    scenario_plan = {}
    for name in scenarios:
        if name not in SCENARIO_PROFILES:
            raise ValueError(f"unknown scenario {name!r}")
        scenario_plan[name] = {
            "description": SCENARIO_DESCRIPTIONS[name],
            "profiles": list(SCENARIO_PROFILES[name]),
            "fault_commands": _scenario_placeholder_commands(
                topology, profile, name
            ),
        }
    return {
        "distribution": topology.name,
        "profile": profile,
        "workdir": str(workdir),
        "hosts": hosts,
        "network_setup": network_setup_commands(topology),
        "network_teardown": network_teardown_commands(topology),
        "base_netem": apply_netem_commands(topology, profile, "base"),
        "replica_commands": {
            f"n{i}": [
                "ip",
                "netns",
                "exec",
                namespace_for(topology.host_for_replica(f"n{i}")),
                sys.executable,
                "-B",
                "-m",
                "server.cmd.sdcal_replica",
                "--config",
                str(config_path),
                "--id",
                f"n{i}",
            ]
            for i in range(5)
        },
        "scenarios": scenario_plan,
    }


def _scenario_placeholder_commands(
    topology: Topology, profile: str, scenario: str
) -> List[List[str]]:
    """Return representative commands for one scenario in a dry-run plan."""
    host = topology.hosts[0]
    if scenario == "host-loss":
        return [link_state_command(host, up=False)]
    if scenario == "two-host-loss":
        return [
            link_state_command(topology.hosts[0], up=False),
            link_state_command(topology.hosts[1], up=False),
        ]
    if scenario in ("minority-partition", "isolated-leader"):
        return partition_commands(host, enabled=True)
    if scenario == "packet-loss":
        if profile not in SCENARIO_PROFILES[scenario]:
            return []
        return apply_netem_commands(topology, profile, "loss")
    if scenario == "high-latency":
        if profile not in SCENARIO_PROFILES[scenario]:
            return []
        return apply_netem_commands(topology, profile, "high-latency")
    return []


@dataclass
class CommandRecord:
    """One externally visible command executed by the harness."""

    argv: List[str]
    kind: str
    returncode: Optional[int] = None
    started_at: float = 0.0

    def as_dict(self) -> Dict[str, Any]:
        """Return a JSON-serializable command record."""
        return {
            "argv": list(self.argv),
            "kind": self.kind,
            "returncode": self.returncode,
            "started_at": self.started_at,
        }


class CommandExecutor:
    """Run commands, spawn processes and keep a JSON-safe command log."""

    def __init__(self) -> None:
        self.commands: List[CommandRecord] = []
        self._lock = threading.Lock()

    def _append(self, record: CommandRecord) -> None:
        with self._lock:
            self.commands.append(record)

    def run(
        self,
        argv: Sequence[str],
        *,
        check: bool = True,
        timeout: float = 30.0,
    ) -> subprocess.CompletedProcess:
        """Run one command and record its argv and exit code."""
        record = CommandRecord(
            argv=[str(value) for value in argv],
            kind="run",
            started_at=time.time(),
        )
        self._append(record)
        try:
            result = subprocess.run(
                record.argv,
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                check=False,
                timeout=timeout,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            record.returncode = -1
            if check:
                raise ValidationFailure(
                    f"command failed: {' '.join(record.argv)}: {exc}"
                ) from exc
            return subprocess.CompletedProcess(record.argv, -1, "", str(exc))
        record.returncode = result.returncode
        if check and result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()
            if len(detail) > 800:
                detail = detail[-800:]
            raise ValidationFailure(
                f"command failed ({result.returncode}): "
                f"{' '.join(record.argv)}: {detail}"
            )
        return result

    def spawn(
        self,
        argv: Sequence[str],
        *,
        log_path: Path,
    ) -> subprocess.Popen:
        """Start a background process and append output to ``log_path``."""
        record = CommandRecord(
            argv=[str(value) for value in argv],
            kind="spawn",
            started_at=time.time(),
        )
        self._append(record)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handle = log_path.open("ab")
        env = sanitized_replica_environment()
        try:
            process = subprocess.Popen(
                record.argv,
                cwd=str(REPO_ROOT),
                stdin=subprocess.DEVNULL,
                stdout=handle,
                stderr=subprocess.STDOUT,
                env=env,
            )
        finally:
            handle.close()
        return process

    def signal_process(
        self, process: subprocess.Popen, *, sig: int, label: str
    ) -> None:
        """Send a signal to a managed process and record the action."""
        record = CommandRecord(
            argv=[f"{label}:signal={sig}", f"pid={process.pid}"],
            kind="signal",
            started_at=time.time(),
        )
        self._append(record)
        try:
            process.send_signal(sig)
            record.returncode = 0
        except OSError:
            record.returncode = -1


def sanitized_replica_environment() -> Dict[str, str]:
    """Remove ambient SDCAL overrides so cluster.yaml/profile is authoritative."""
    env = dict(os.environ)
    for name in list(env):
        if (
            name == "SDCAL_INTERNAL_TOKEN"
            or name.startswith("SDCAL_REPLICA_")
            or name.startswith("SDCAL_RAFT_TRANSPORT_")
            or name in (
                "SDCAL_AUTH_SECRET",
                "SDCAL_API_TOKENS",
                "SDCAL_INTERNAL_DEV_MODE",
                "SDCAL_CLUSTER_CLIENT_TIMEOUT",
            )
        ):
            env.pop(name, None)
    env["PYTHONUNBUFFERED"] = "1"
    return env


def write_cluster_config(
    workdir: Path, topology: Topology, profile: str
) -> ClusterConfig:
    """Write cluster.yaml, secrets and mTLS certificates for the harness."""
    workdir.mkdir(parents=True, exist_ok=True)
    secrets = workdir / "secrets"
    certs = workdir / "certs"
    secrets.mkdir(parents=True, exist_ok=True)
    certs.mkdir(parents=True, exist_ok=True)
    payload: Dict[str, Any] = {
        "profile": profile,
        "internal_token_file": str(secrets / "internal-token"),
        "api_tokens_file": str(secrets / "api-tokens.json"),
        "auth_secret_file": str(secrets / "auth-secret"),
        "tls_ca_file": str(certs / "ca.crt"),
        "replicas": [],
        "apis": [],
    }
    for index in range(5):
        node_id = f"n{index}"
        host = topology.host_for_replica(node_id)
        port = REPLICA_BASE_PORT + index
        payload["replicas"].append(
            {
                "id": node_id,
                "host": host,
                "bind": f"0.0.0.0:{port}",
                "advertise_url": f"https://{topology.ip(host)}:{port}",
                "data_dir": str(workdir / "data" / node_id),
                "tls_cert_file": str(certs / f"{node_id}.crt"),
                "tls_key_file": str(certs / f"{node_id}.key"),
            }
        )
    for index in range(1, 4):
        payload["apis"].append(
            {
                "id": f"api-{index}",
                "host": f"api-node-{index}",
                "bind": f"127.0.0.1:{API_BASE_PORT + index - 1}",
                "advertise_url": f"http://127.0.0.1:{API_BASE_PORT + index - 1}",
            }
        )
    path = workdir / "cluster.yaml"
    path.write_text(
        yaml.safe_dump(payload, sort_keys=False), encoding="utf-8"
    )
    cluster = load_cluster_config(path)
    generate_certificates(cluster)
    (secrets / "internal-token").write_text(
        "multihost-validation-internal-token-at-least-32-chars\n",
        encoding="utf-8",
    )
    (secrets / "api-tokens.json").write_text(
        json.dumps({"alice": "a" * 40}), encoding="utf-8"
    )
    (secrets / "auth-secret").write_text("s" * 48, encoding="utf-8")
    warnings = validate_cluster(cluster)
    if warnings:
        raise ValidationFailure(
            "unexpected placement warning: " + "; ".join(warnings)
        )
    return cluster


class ReplicaClient:
    """Pooled mTLS client for status and internal endpoints of five replicas."""

    def __init__(self, cluster: ClusterConfig, profile: str) -> None:
        self.cluster = cluster
        self.urls = {
            node_id: spec.advertise_url
            for node_id, spec in cluster.replicas.items()
        }
        self.node_ids = list(self.urls)
        self.token = cluster.internal_token_file.read_text(
            encoding="utf-8"
        ).strip()
        cert_spec = cluster.replicas["n0"]
        self.ssl_context = create_client_ssl_context(
            cluster.tls_ca_file,
            cert_spec.tls_cert_file,
            cert_spec.tls_key_file,
        )
        self.http = PooledHttpClient(ssl_context=self.ssl_context)
        profile_settings = get_timeout_profile(profile)
        self.status_timeout = max(
            1.0, float(profile_settings.transport_timeout) + 0.25
        )
        self.executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=len(self.node_ids)
        )

    def request(
        self,
        node_id: str,
        method: str,
        path: str,
        *,
        body: Optional[Dict[str, Any]] = None,
        timeout: float = 3.0,
    ) -> Tuple[int, Any]:
        """Send one JSON request to a replica; exceptions are caller-visible."""
        headers = {INTERNAL_TOKEN_HEADER: self.token}
        url = self.urls[node_id] + path
        return self.http.request_json(
            method,
            url,
            body=body,
            headers=headers,
            timeout=timeout,
        )

    def statuses(
        self, *, timeout: Optional[float] = None
    ) -> Dict[str, Optional[Dict[str, Any]]]:
        """Query every replica concurrently; unreachable nodes map to None."""
        effective = self.status_timeout if timeout is None else timeout

        def one(node_id: str) -> Optional[Dict[str, Any]]:
            try:
                status, payload = self.request(
                    node_id, "GET", "/status", timeout=effective
                )
            except Exception:
                return None
            if status == 200 and isinstance(payload, dict):
                return payload
            return None

        result: Dict[str, Optional[Dict[str, Any]]] = {}
        futures = {
            self.executor.submit(one, node_id): node_id
            for node_id in self.node_ids
        }
        for future, node_id in futures.items():
            try:
                result[node_id] = future.result()
            except Exception:
                result[node_id] = None
        return result

    def status(
        self, node_id: str, *, timeout: Optional[float] = None
    ) -> Optional[Dict[str, Any]]:
        """Return one replica status or None when unreachable."""
        effective = self.status_timeout if timeout is None else timeout
        try:
            status, payload = self.request(
                node_id, "GET", "/status", timeout=effective
            )
        except Exception:
            return None
        if status == 200 and isinstance(payload, dict):
            return payload
        return None

    def metrics(
        self, node_id: str, *, timeout: float = 2.0
    ) -> Dict[str, Any]:
        """Return one replica's metrics payload."""
        status, payload = self.request(
            node_id, "GET", "/metrics", timeout=timeout
        )
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"metrics on {node_id} returned {status}: {payload!r}"
            )
        return payload

    def reset_metrics(self, node_id: str) -> None:
        """Reset metrics on one reachable replica."""
        status, payload = self.request(
            node_id, "POST", "/metrics/reset", timeout=3.0
        )
        if status != 200:
            raise ValidationFailure(
                f"metrics reset on {node_id} returned {status}: {payload!r}"
            )

    def propose(
        self, node_id: str, command: Dict[str, Any], *, timeout: float = 4.0
    ) -> Tuple[int, Any]:
        """POST one proposal directly to a replica."""
        return self.request(
            node_id,
            "POST",
            "/propose",
            body=command,
            timeout=timeout,
        )

    def snapshot(self, node_id: str) -> Dict[str, Any]:
        """Ask one replica to compact its applied log."""
        status, payload = self.request(
            node_id, "POST", "/snapshot", timeout=4.0
        )
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"snapshot on {node_id} returned {status}: {payload!r}"
            )
        return payload

    def state(self, node_id: str, *, include_log: bool = False) -> Dict[str, Any]:
        """Read one replica's applied state, optionally with history."""
        path = "/state?include_log=true" if include_log else "/state"
        status, payload = self.request(node_id, "GET", path, timeout=4.0)
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"state on {node_id} returned {status}: {payload!r}"
            )
        return payload

    def sync(
        self, node_id: str, *, since: int = 0, limit: int = 1000
    ) -> Dict[str, Any]:
        """Read a replica's applied command history page."""
        path = f"/sync?since={since}&limit={limit}"
        status, payload = self.request(node_id, "GET", path, timeout=4.0)
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"sync on {node_id} returned {status}: {payload!r}"
            )
        return payload

    def probe_dropped(
        self, node_id: str, *, timeout: float
    ) -> Tuple[float, str]:
        """Probe a node expected to drop packets and return elapsed/error."""
        started = time.monotonic()
        try:
            self.request(node_id, "GET", "/status", timeout=timeout)
        except Exception as exc:
            elapsed = time.monotonic() - started
            return elapsed, f"{type(exc).__name__}: {exc}"
        raise ValidationFailure(
            f"expected dropped packets on {node_id}, but /status answered"
        )

    def close(self) -> None:
        """Stop the probe pool and close pooled HTTP connections."""
        self.executor.shutdown(wait=False, cancel_futures=True)
        self.http.close()


class ProcessManager:
    """Start, stop and inspect one native replica process per node."""

    def __init__(
        self,
        cluster: ClusterConfig,
        topology: Topology,
        executor: CommandExecutor,
        workdir: Path,
    ) -> None:
        self.cluster = cluster
        self.topology = topology
        self.executor = executor
        self.workdir = workdir
        self.log_dir = workdir / "logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.processes: Dict[str, subprocess.Popen] = {}

    def log_path(self, node_id: str) -> Path:
        """Return the log file path for one replica."""
        return self.log_dir / f"{node_id}.log"

    def command(self, node_id: str) -> List[str]:
        """Return the `ip netns exec ... sdcal_replica` command line."""
        host = self.topology.host_for_replica(node_id)
        return [
            "ip",
            "netns",
            "exec",
            namespace_for(host),
            sys.executable,
            "-B",
            "-m",
            "server.cmd.sdcal_replica",
            "--config",
            str(self.cluster.source),
            "--id",
            node_id,
        ]

    def start(self, node_id: str, *, fresh_log: bool = False) -> None:
        """Start one replica and track its process handle."""
        if node_id in self.processes and self.processes[node_id].poll() is None:
            raise ValidationFailure(f"replica {node_id} is already running")
        path = self.log_path(node_id)
        if fresh_log:
            path.unlink(missing_ok=True)
        process = self.executor.spawn(
            self.command(node_id), log_path=path
        )
        self.processes[node_id] = process

    def start_all(self) -> None:
        """Start all five replicas."""
        for node_id in sorted(self.cluster.replicas):
            self.start(node_id)

    def is_running(self, node_id: str) -> bool:
        """Report whether a replica process exists and has not exited."""
        process = self.processes.get(node_id)
        return process is not None and process.poll() is None

    def stop(self, node_id: str, *, force: bool = False) -> None:
        """Stop one replica, releasing its database lock and port."""
        process = self.processes.pop(node_id, None)
        if process is None:
            return
        if process.poll() is None:
            self.executor.signal_process(
                process,
                sig=signal.SIGKILL if force else signal.SIGTERM,
                label=f"stop-{node_id}",
            )
            try:
                process.wait(timeout=8.0 if not force else 3.0)
            except subprocess.TimeoutExpired:
                self.executor.signal_process(
                    process, sig=signal.SIGKILL, label=f"kill-{node_id}"
                )
                process.wait(timeout=5.0)

    def stop_all(self) -> None:
        """Stop every managed replica process."""
        for node_id in list(self.processes):
            self.stop(node_id)

    def log_text(self, node_id: str, *, tail: int = 40) -> str:
        """Return the tail of one replica's log file."""
        path = self.log_path(node_id)
        if not path.exists():
            return ""
        lines = path.read_text(
            encoding="utf-8", errors="replace"
        ).splitlines()
        return "\n".join(lines[-tail:])

    def debug_summary(self, client: ReplicaClient) -> str:
        """Collect short statuses and process exits for failure messages."""
        lines = []
        statuses = client.statuses()
        for node_id in sorted(self.cluster.replicas):
            status = statuses.get(node_id)
            if status is None:
                lines.append(f"{node_id}: unreachable")
            else:
                lines.append(
                    f"{node_id}: role={status.get('role')} "
                    f"term={status.get('term')} "
                    f"leader={status.get('leader_id')} "
                    f"applied={status.get('last_applied')} "
                    f"snapshot={status.get('snapshot_index')}"
                )
        for node_id in sorted(self.processes):
            tail = self.log_text(node_id, tail=10)
            if tail:
                lines.append(f"--- {node_id} log tail ---\n{tail}")
        return "\n".join(lines)


class LeaderMonitor:
    """Continuously observe statuses and reject two leaders in one term."""

    def __init__(self, client: ReplicaClient, interval: float = 0.25) -> None:
        self.client = client
        self.interval = interval
        self.stop_event = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name="sdcal-leader-monitor", daemon=True
        )
        self.leaders_by_term: Dict[int, set] = {}
        self.violations: List[str] = []
        self.sweeps = 0
        self._lock = threading.Lock()

    def start(self) -> "LeaderMonitor":
        """Start background status polling."""
        self.thread.start()
        return self

    def _run(self) -> None:
        """Poll all replicas until stopped."""
        while not self.stop_event.is_set():
            try:
                statuses = self.client.statuses()
            except Exception:
                statuses = {}
            self.observe(statuses)
            self.stop_event.wait(self.interval)

    def observe(self, statuses: Mapping[str, Optional[Dict[str, Any]]]) -> None:
        """Record leader claims and flag any two leaders in the same term."""
        with self._lock:
            self.sweeps += 1
            for node_id, status in statuses.items():
                if not isinstance(status, dict):
                    continue
                if status.get("role") != "leader":
                    continue
                term = status.get("term")
                if not isinstance(term, int) or isinstance(term, bool):
                    continue
                leaders = self.leaders_by_term.setdefault(term, set())
                leaders.add(node_id)
                if len(leaders) > 1:
                    message = (
                        f"multiple leaders in term {term}: "
                        f"{sorted(leaders)}"
                    )
                    if message not in self.violations:
                        self.violations.append(message)

    def summary(self) -> Dict[str, Any]:
        """Return sorted observations and violations for the result log."""
        with self._lock:
            return {
                "sweeps": self.sweeps,
                "leaders_by_term": {
                    str(term): sorted(leaders)
                    for term, leaders in sorted(self.leaders_by_term.items())
                },
                "violations": list(self.violations),
            }

    def assert_clean(self) -> None:
        """Raise when any same-term split leadership was observed."""
        summary = self.summary()
        if summary["violations"]:
            raise ValidationFailure(
                "at most one leader per term violated: "
                + "; ".join(summary["violations"])
            )

    def close(self) -> None:
        """Stop the monitor thread."""
        self.stop_event.set()
        self.thread.join(timeout=5.0)


class MultihostValidator:
    """Set up one topology/profile and run all requested fault scenarios."""

    def __init__(
        self,
        topology: Topology,
        profile: str,
        scenarios: Sequence[str],
        workdir: Path,
        *,
        windows: int,
        window_seconds: float,
        output: Optional[Path] = None,
    ) -> None:
        self.topology = topology
        self.profile = profile
        self.scenarios = list(scenarios)
        self.workdir = workdir
        self.windows = windows
        self.window_seconds = window_seconds
        self.output = output
        self.executor = CommandExecutor()
        self.cluster: Optional[ClusterConfig] = None
        self.client: Optional[ReplicaClient] = None
        self.processes: Optional[ProcessManager] = None
        self.monitor: Optional[LeaderMonitor] = None
        self.network_ready = False
        self._sequence = 0

    def run(self) -> Dict[str, Any]:
        """Execute setup, scenarios and always clean up namespaces/processes."""
        started = time.time()
        setup_error: Optional[BaseException] = None
        results: List[Dict[str, Any]] = []
        monitor_summary: Dict[str, Any] = {}
        current: Optional[str] = None
        try:
            self.cluster = write_cluster_config(
                self.workdir, self.topology, self.profile
            )
            self._setup_network()
            self.client = ReplicaClient(self.cluster, self.profile)
            self.processes = ProcessManager(
                self.cluster, self.topology, self.executor, self.workdir
            )
            self.processes.start_all()
            self._wait_healthy()
            leader = self._wait_stable_leader(self._all_nodes())
            self._wait_fully_applied()
            self.monitor = LeaderMonitor(self.client).start()

            for name in self.scenarios:
                if name not in SCENARIO_PROFILES:
                    raise ValidationFailure(f"unknown scenario {name!r}")
                if self.profile not in SCENARIO_PROFILES[name]:
                    results.append(
                        {
                            "name": name,
                            "status": "skipped",
                            "reason": (
                                f"{name} requires profile "
                                + "/".join(SCENARIO_PROFILES[name])
                            ),
                            "commands": [],
                            "duration_s": 0.0,
                        }
                    )
                    print(f"SKIP {name}: profile {self.profile} not applicable")
                    continue
                current = name
                before = len(self.executor.commands)
                scenario_started = time.monotonic()
                try:
                    details = getattr(self, f"_scenario_{name.replace('-', '_')}")()
                    self.monitor.assert_clean()
                    status = "passed"
                    error = None
                except Exception as exc:
                    status = "failed"
                    error = f"{type(exc).__name__}: {exc}"
                    details = {}
                    try:
                        details["debug"] = self.processes.debug_summary(
                            self.client
                        )
                    except Exception:
                        pass
                duration = time.monotonic() - scenario_started
                commands = [
                    record.as_dict()
                    for record in self.executor.commands[before:]
                ]
                entry: Dict[str, Any] = {
                    "name": name,
                    "status": status,
                    "duration_s": round(duration, 3),
                    "commands": commands,
                    "details": details,
                }
                if error is not None:
                    entry["error"] = error
                results.append(entry)
                print(
                    f"{status.upper()} {name} ({duration:.1f}s)"
                    + (f": {error}" if error else "")
                )
                if status == "failed":
                    break
                current = None

            if self.monitor is not None:
                monitor_summary = self.monitor.summary()
            passed = bool(results) and all(
                item["status"] in ("passed", "skipped") for item in results
            )
            if any(item["status"] == "failed" for item in results):
                passed = False
            if len(results) < len(self.scenarios):
                passed = False
            if self.monitor is not None and self.monitor.violations:
                passed = False
            result = {
                "result": "passed" if passed else "failed",
                "distribution": self.topology.name,
                "profile": self.profile,
                "workdir": str(self.workdir),
                "started_at": started,
                "duration_s": round(time.time() - started, 3),
                "windows": self.windows,
                "window_seconds": self.window_seconds,
                "hosts": [
                    {
                        "host": host,
                        "ip": self.topology.ip(host),
                        "replicas": self.topology.replicas_for_host(host),
                    }
                    for host in self.topology.hosts
                ],
                "scenarios": results,
                "one_leader_per_term": monitor_summary,
                "commands": [
                    record.as_dict() for record in self.executor.commands
                ],
            }
            return result
        except BaseException as exc:
            setup_error = exc
            if self.monitor is not None:
                monitor_summary = self.monitor.summary()
            result = {
                "result": "failed",
                "distribution": self.topology.name,
                "profile": self.profile,
                "workdir": str(self.workdir),
                "duration_s": round(time.time() - started, 3),
                "scenarios": results,
                "one_leader_per_term": monitor_summary,
                "error": f"{type(exc).__name__}: {exc}",
                "commands": [
                    record.as_dict() for record in self.executor.commands
                ],
            }
            if current is not None:
                result["active_scenario"] = current
            return result
        finally:
            self._cleanup()
            if self.output is not None:
                # The caller writes the returned payload (kept for symmetry).
                pass

    def _setup_network(self) -> None:
        """Create the bridge, namespaces, veths and base netem rules."""
        for argv in network_setup_commands(self.topology):
            self.executor.run(argv)
        self.network_ready = True
        for argv in apply_netem_commands(
            self.topology, self.profile, "base"
        ):
            self.executor.run(argv)

    def _cleanup(self) -> None:
        """Stop replicas, close clients and delete namespaces/bridge."""
        if self.monitor is not None:
            self.monitor.close()
        if self.processes is not None:
            try:
                self.processes.stop_all()
            except Exception:
                pass
        if self.client is not None:
            try:
                self.client.close()
            except Exception:
                pass
        if self.network_ready:
            for argv in network_teardown_commands(self.topology):
                try:
                    self.executor.run(argv, check=False, timeout=15.0)
                except Exception:
                    pass
            self.network_ready = False

    def _all_nodes(self) -> List[str]:
        """Return the five stable replica IDs."""
        return [f"n{i}" for i in range(5)]

    def _remaining(self, excluded: Iterable[str]) -> List[str]:
        """Return replica IDs not in ``excluded``."""
        excluded_set = set(excluded)
        return [node_id for node_id in self._all_nodes() if node_id not in excluded_set]

    def _command(self, seq: int, title: Optional[str] = None) -> Dict[str, Any]:
        """Build a unique valid calendar command."""
        token = f"01J{seq:023d}"
        return {
            "deployment_id": "dep1",
            "group_id": "team",
            "msg_id": token,
            "type": "REQUEST",
            "uid": f"alice:{token}",
            "sender_id": "alice",
            "key_id": "key1",
            "sequence": 1,
            "seen_sequence": 0,
            "client_sent_at": "2026-11-21T00:00:00Z",
            "payload": {"title": title or f"event-{seq}"},
        }

    def _next_command(self, title: Optional[str] = None) -> Dict[str, Any]:
        """Allocate the next unique command sequence number."""
        self._sequence += 1
        return self._command(self._sequence, title)

    def _status_snapshot(self) -> Dict[str, Optional[Dict[str, Any]]]:
        """Read all replica statuses through the client."""
        assert self.client is not None
        return self.client.statuses()

    def _wait_for(
        self,
        predicate: Callable[[], Any],
        *,
        timeout: float,
        description: str,
        interval: float = 0.15,
    ) -> Any:
        """Poll a predicate until truthy, including diagnostics on timeout."""
        deadline = time.monotonic() + timeout
        last: Any = None
        while time.monotonic() < deadline:
            try:
                last = predicate()
            except Exception as exc:
                last = f"error: {exc!r}"
            else:
                if last:
                    return last
            time.sleep(interval)
        debug = ""
        if self.processes is not None and self.client is not None:
            try:
                debug = "\n" + self.processes.debug_summary(self.client)
            except Exception:
                pass
        raise ValidationFailure(
            f"timed out after {timeout:.1f}s waiting for "
            f"{description}; last={last!r}{debug}"
        )

    def _wait_healthy(self, timeout: float = 40.0) -> None:
        """Wait until every replica answers /health."""
        assert self.client is not None
        assert self.processes is not None

        def ready() -> bool:
            for node_id in self._all_nodes():
                if not self.processes.is_running(node_id):
                    return False
                try:
                    status, payload = self.client.request(
                        node_id, "GET", "/health", timeout=2.0
                    )
                except Exception:
                    return False
                if status != 200 or not isinstance(payload, dict):
                    return False
            return True

        self._wait_for(
            ready,
            timeout=timeout,
            description="all replica /health endpoints",
            interval=0.2,
        )

    def _wait_replica_healthy(
        self, node_id: str, timeout: float = 30.0
    ) -> None:
        """Wait for one replica's /health endpoint."""
        assert self.client is not None
        assert self.processes is not None

        def ready() -> bool:
            if not self.processes.is_running(node_id):
                return False
            try:
                status, payload = self.client.request(
                    node_id, "GET", "/health", timeout=2.0
                )
            except Exception:
                return False
            return status == 200 and isinstance(payload, dict)

        self._wait_for(
            ready,
            timeout=timeout,
            description=f"{node_id} /health",
            interval=0.15,
        )

    @staticmethod
    def _stable_leader_in(
        statuses: Mapping[str, Optional[Dict[str, Any]]],
        node_ids: Sequence[str],
    ) -> Optional[str]:
        """Return a quorum-confirmed leader agreed by all selected nodes."""
        selected: Dict[str, Dict[str, Any]] = {}
        for node_id in node_ids:
            status = statuses.get(node_id)
            if not isinstance(status, dict):
                return None
            selected[node_id] = status
        leaders = [
            node_id
            for node_id, status in selected.items()
            if status.get("role") == "leader"
        ]
        if len(leaders) != 1:
            return None
        leader = leaders[0]
        leader_status = selected[leader]
        term = leader_status.get("term")
        if not leader_status.get("quorum_confirmed"):
            return None
        if not isinstance(term, int) or isinstance(term, bool):
            return None
        for status in selected.values():
            if status.get("term") != term:
                return None
            if status.get("leader_id") != leader:
                return None
        return leader

    def _wait_stable_leader(
        self,
        node_ids: Sequence[str],
        *,
        timeout: float = DEFAULT_LEADER_TIMEOUT,
        excluded: Optional[Sequence[str]] = None,
    ) -> str:
        """Wait for one leader agreed by the selected replicas."""
        selected = list(node_ids)
        if excluded:
            excluded_set = set(excluded)
            selected = [node_id for node_id in selected if node_id not in excluded_set]

        def leader() -> Optional[str]:
            statuses = self._status_snapshot()
            return self._stable_leader_in(statuses, selected)

        return self._wait_for(
            leader,
            timeout=timeout,
            description=f"stable leader among {selected}",
            interval=0.2,
        )

    def _wait_leader_change(
        self, old_leader: str, node_ids: Sequence[str], timeout: float
    ) -> str:
        """Wait until a new stable leader different from ``old_leader``."""
        selected = list(node_ids)

        def leader() -> Optional[str]:
            statuses = self._status_snapshot()
            found = self._stable_leader_in(statuses, selected)
            if found is not None and found != old_leader:
                return found
            return None

        return self._wait_for(
            leader,
            timeout=timeout,
            description=f"new leader replacing {old_leader} among {selected}",
            interval=0.2,
        )

    def _wait_applied(
        self,
        target: int,
        *,
        nodes: Optional[Sequence[str]] = None,
        timeout: float = DEFAULT_WRITE_TIMEOUT,
    ) -> None:
        """Wait until each selected replica applied at least ``target``."""
        selected = list(nodes) if nodes is not None else self._all_nodes()

        def applied() -> bool:
            statuses = self._status_snapshot()
            for node_id in selected:
                status = statuses.get(node_id)
                if not isinstance(status, dict):
                    return False
                applied_index = status.get("last_applied", -1)
                if not isinstance(applied_index, int) or applied_index < target:
                    return False
            return True

        self._wait_for(
            applied,
            timeout=timeout,
            description=f"applied index >= {target} on {selected}",
            interval=0.15,
        )

    def _wait_fully_applied(self, timeout: float = 20.0) -> None:
        """Wait until all replicas agreed on the leader and applied its log."""
        leader = self._wait_stable_leader(self._all_nodes(), timeout=timeout)
        status = self._status_snapshot().get(leader)
        if not isinstance(status, dict):
            raise ValidationFailure(f"leader {leader} status disappeared")
        target = status.get("last_applied", 0)
        if isinstance(target, int) and target > 0:
            self._wait_applied(target, timeout=timeout)

    def _propose_to(
        self,
        leader: str,
        command: Dict[str, Any],
        *,
        expect_code: int = 200,
        timeout: float = 4.0,
    ) -> Dict[str, Any]:
        """POST a command to a known leader and validate the HTTP result."""
        assert self.client is not None
        status, payload = self.client.propose(
            leader, command, timeout=timeout
        )
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"propose on {leader} returned HTTP {status}: {payload!r}"
            )
        if payload.get("code") != expect_code:
            raise ValidationFailure(
                f"propose on {leader} returned code {payload.get('code')!r}: "
                f"{payload!r}"
            )
        return payload

    def _write_and_wait(
        self,
        leader: Optional[str],
        command: Optional[Dict[str, Any]] = None,
        *,
        nodes: Optional[Sequence[str]] = None,
        retries: int = 4,
    ) -> Tuple[Dict[str, Any], str]:
        """Propose a command, retrying on 503/409/network, then wait commit.

        Retrying the same msg_id is safe because the FSM deduplicates by
        sender and msg_id; duplicate-write recovery relies on that contract.
        """
        assert self.client is not None
        selected = list(nodes) if nodes is not None else self._all_nodes()
        current_leader = leader or self._wait_stable_leader(selected)
        cmd = command or self._next_command()
        last_error = ""
        target = 0
        for attempt in range(retries):
            try:
                status, payload = self.client.propose(
                    current_leader, cmd, timeout=5.0
                )
            except Exception as exc:
                last_error = repr(exc)
                status, payload = 0, None
            if (
                status == 200
                and isinstance(payload, dict)
                and payload.get("code") == 200
            ):
                # Wait for the leader to report the committed Raft index, then
                # require every selected replica to apply it (or deliver it).
                leader_status = self._status_snapshot().get(current_leader)
                if isinstance(leader_status, dict):
                    observed = leader_status.get("last_applied", 0)
                    if isinstance(observed, int) and observed > 0:
                        target = observed
                        self._wait_applied(
                            target, nodes=selected, timeout=12.0
                        )
                return payload, target
            last_error = f"HTTP {status}: {payload!r}"
            time.sleep(min(0.5 * (attempt + 1), 2.0))
            try:
                current_leader = self._wait_stable_leader(
                    selected, timeout=15.0
                )
            except Exception:
                continue
        raise ValidationFailure(
            f"command {cmd['msg_id']} was not committed after {retries} "
            f"attempts; last={last_error}"
        )

    def _state_log_count(self, leader: str, command: Dict[str, Any]) -> int:
        """Count applied history entries matching one command's msg_id."""
        payload = self.client.sync(leader, since=0, limit=1000)
        entries = payload.get("entries")
        if not isinstance(entries, list):
            return 0
        return sum(
            1
            for entry in entries
            if isinstance(entry, dict)
            and isinstance(entry.get("command"), dict)
            and entry["command"].get("msg_id") == command["msg_id"]
        )

    def _record_metrics(self, nodes: Optional[Sequence[str]] = None) -> Dict[str, Any]:
        """Collect /metrics for selected nodes, tolerating one unreachable."""
        assert self.client is not None
        selected = list(nodes) if nodes is not None else self._all_nodes()
        metrics = {}
        for node_id in selected:
            try:
                metrics[node_id] = self.client.metrics(node_id)
            except Exception as exc:
                metrics[node_id] = {"error": repr(exc)}
        return metrics

    def _assert_dropped_timeout(
        self, node_id: str
    ) -> Dict[str, Any]:
        """Require a dropped-packet probe to fail by timeout, not refusal."""
        assert self.client is not None
        timeout = max(
            0.5,
            float(get_timeout_profile(self.profile).transport_timeout) + 0.25,
        )
        elapsed, error = self.client.probe_dropped(node_id, timeout=timeout)
        lowered = error.lower()
        if "timed out" not in lowered and "timeout" not in lowered:
            raise ValidationFailure(
                f"dropped-packet probe on {node_id} did not time out: {error}"
            )
        if elapsed < timeout * 0.75:
            raise ValidationFailure(
                f"dropped-packet probe on {node_id} returned too quickly: "
                f"{elapsed:.3f}s < {timeout * 0.75:.3f}s ({error})"
            )
        return {
            "node": node_id,
            "timeout_s": timeout,
            "elapsed_s": round(elapsed, 3),
            "error": error,
        }

    def _apply_netem_mode(self, mode: str) -> None:
        """Replace base/loss/high-latency qdiscs on all hosts."""
        for argv in apply_netem_commands(self.topology, self.profile, mode):
            self.executor.run(argv)

    def _reset_metrics(self) -> None:
        """Reset metrics on every reachable replica."""
        assert self.client is not None
        for node_id in self._all_nodes():
            try:
                self.client.reset_metrics(node_id)
            except Exception:
                pass

    def _quiet_window_check(
        self, leader: str, term: int, *, seconds: float
    ) -> Dict[str, Any]:
        """Wait one quiet window and assert leader/term and no term churn.

        A follower may briefly enter pre-vote (clearing its local view of
        ``leader_id``) without incrementing the term; that transient is
        recorded in ``leader_changes`` but only term changes fail a quiet
        window. Leader identity is also checked directly from replica status.
        """
        assert self.client is not None
        self._reset_metrics()
        time.sleep(seconds)
        self.monitor.assert_clean()
        statuses = self._status_snapshot()
        after_leader = self._stable_leader_in(statuses, self._all_nodes())
        if after_leader != leader:
            raise ValidationFailure(
                f"leader changed during quiet window: {leader} -> {after_leader}"
            )
        current_term = statuses[leader].get("term")
        if current_term != term:
            raise ValidationFailure(
                f"term changed during quiet window: {term} -> {current_term}"
            )
        metrics = self._record_metrics()
        for node_id, snapshot in metrics.items():
            if "error" in snapshot:
                raise ValidationFailure(
                    f"metrics unavailable for {node_id}: {snapshot['error']}"
                )
            if snapshot.get("term_changes") != 0:
                raise ValidationFailure(
                    f"{node_id} term_changes={snapshot.get('term_changes')} "
                    "during quiet window"
                )
        return metrics

    # ---- scenarios -----------------------------------------------------

    def _scenario_host_loss(self) -> Dict[str, Any]:
        """Lose the host containing the current leader and recover it."""
        leader = self._wait_stable_leader(self._all_nodes())
        host = self.topology.host_for_replica(leader)
        lost_nodes = self.topology.replicas_for_host(host)
        remaining = self._remaining(lost_nodes)
        assert len(remaining) >= 3, "host loss must preserve quorum"
        before_cmd = self._next_command("host-loss-before")
        initial, _ = self._write_and_wait(leader, before_cmd)
        self._wait_fully_applied()
        old_term = self._status_snapshot()[leader].get("term")
        during_cmd = self._next_command("host-loss-during")
        during_index = 0

        try:
            self.executor.run(link_state_command(host, up=False))
            for node_id in lost_nodes:
                self.processes.stop(node_id, force=True)
            new_leader = self._wait_leader_change(
                leader, remaining, DEFAULT_LEADER_TIMEOUT
            )
            new_term = self._status_snapshot()[new_leader].get("term")
            if not isinstance(new_term, int) or new_term <= old_term:
                raise ValidationFailure(
                    f"new leader {new_leader} term {new_term} did not exceed "
                    f"old term {old_term}"
                )
            during, during_index = self._write_and_wait(
                new_leader, during_cmd, nodes=remaining
            )
            self._wait_applied(during_index, nodes=remaining)
        finally:
            self.executor.run(link_state_command(host, up=True), check=False)
            for node_id in lost_nodes:
                if not self.processes.is_running(node_id):
                    self.processes.start(node_id)

        self._wait_healthy(timeout=30.0)
        final_leader = self._wait_stable_leader(self._all_nodes())
        self._wait_fully_applied()
        self._wait_applied(during_index)
        snapshot = self.client.state(final_leader)
        events = snapshot.get("events", {})
        if not isinstance(events, dict):
            raise ValidationFailure("leader state has no events map")
        if before_cmd["uid"] not in events or during_cmd["uid"] not in events:
            raise ValidationFailure(
                "writes before/during host loss are missing after recovery"
            )
        if self._state_log_count(final_leader, before_cmd) != 1:
            raise ValidationFailure("pre-failure command history count is not 1")
        if self._state_log_count(final_leader, during_cmd) != 1:
            raise ValidationFailure("during-loss command history count is not 1")
        return {
            "lost_host": host,
            "lost_replicas": lost_nodes,
            "old_leader": leader,
            "old_term": old_term,
            "new_leader": new_leader,
            "new_term": new_term,
            "remaining": remaining,
            "final_leader": final_leader,
            "writes": {
                "before": initial.get("applied_index"),
                "during": during.get("applied_index"),
            },
        }

    def _scenario_two_host_loss(self) -> Dict[str, Any]:
        """Lose the leader host and one other host simultaneously."""
        leader = self._wait_stable_leader(self._all_nodes())
        leader_host = self.topology.host_for_replica(leader)
        second_host = next(
            host for host in self.topology.hosts if host != leader_host
        )
        lost_hosts = [leader_host, second_host]
        lost_nodes = [
            node_id
            for host in lost_hosts
            for node_id in self.topology.replicas_for_host(host)
        ]
        remaining = self._remaining(lost_nodes)
        if len(remaining) < 3:
            raise ValidationFailure(
                "two-host-loss must leave at least three replicas"
            )
        before_cmd = self._next_command("two-host-loss-before")
        initial, _ = self._write_and_wait(leader, before_cmd)
        self._wait_fully_applied()
        old_term = self._status_snapshot()[leader].get("term")
        during_cmd = self._next_command("two-host-loss-during")
        during_index = 0

        try:
            for host in lost_hosts:
                self.executor.run(link_state_command(host, up=False))
            for node_id in lost_nodes:
                self.processes.stop(node_id, force=True)
            new_leader = self._wait_leader_change(
                leader, remaining, DEFAULT_LEADER_TIMEOUT
            )
            new_term = self._status_snapshot()[new_leader].get("term")
            if not isinstance(new_term, int) or new_term <= old_term:
                raise ValidationFailure(
                    f"new leader {new_leader} term {new_term} did not exceed "
                    f"old term {old_term}"
                )
            during, during_index = self._write_and_wait(
                new_leader, during_cmd, nodes=remaining
            )
            self._wait_applied(during_index, nodes=remaining)
        finally:
            for host in lost_hosts:
                self.executor.run(
                    link_state_command(host, up=True), check=False
                )
            for node_id in lost_nodes:
                if not self.processes.is_running(node_id):
                    self.processes.start(node_id)

        self._wait_healthy(timeout=30.0)
        final_leader = self._wait_stable_leader(self._all_nodes())
        self._wait_fully_applied()
        self._wait_applied(during_index)
        snapshot = self.client.state(final_leader)
        events = snapshot.get("events", {})
        if not isinstance(events, dict):
            raise ValidationFailure("leader state has no events map")
        if before_cmd["uid"] not in events or during_cmd["uid"] not in events:
            raise ValidationFailure(
                "writes before/during two-host loss are missing after recovery"
            )
        if self._state_log_count(final_leader, before_cmd) != 1:
            raise ValidationFailure(
                "pre-failure command history count is not 1"
            )
        if self._state_log_count(final_leader, during_cmd) != 1:
            raise ValidationFailure(
                "during-loss command history count is not 1"
            )
        return {
            "lost_hosts": lost_hosts,
            "lost_replicas": lost_nodes,
            "old_leader": leader,
            "old_term": old_term,
            "new_leader": new_leader,
            "new_term": new_term,
            "remaining": remaining,
            "final_leader": final_leader,
            "writes": {
                "before": initial.get("applied_index"),
                "during": during.get("applied_index"),
            },
        }

    def _scenario_minority_partition(self) -> Dict[str, Any]:
        """Isolate a non-leader host with iptables DROP and rejoin it."""
        leader = self._wait_stable_leader(self._all_nodes())
        candidates = [
            host
            for host in self.topology.hosts
            if host != self.topology.host_for_replica(leader)
        ]
        host = max(
            candidates,
            key=lambda candidate: len(self.topology.replicas_for_host(candidate)),
        )
        isolated = self.topology.replicas_for_host(host)
        remaining = self._remaining(isolated)
        assert len(remaining) >= 3, "minority partition must retain quorum"
        initial, _ = self._write_and_wait(leader)
        during = None
        target = 0
        timeout_probe: Dict[str, Any] = {}
        try:
            for argv in partition_commands(host, enabled=True):
                self.executor.run(argv)

            # The isolated host is still running, but its packets are dropped
            # and clients see connection timeouts rather than SIGSTOP silence.
            timeout_probe = self._assert_dropped_timeout(isolated[0])
            if not all(self.processes.is_running(node_id) for node_id in isolated):
                raise ValidationFailure(
                    f"isolated replicas {isolated} must remain running"
                )
            def isolated_unreachable() -> bool:
                statuses = self._status_snapshot()
                return all(
                    statuses.get(node_id) is None for node_id in isolated
                )

            self._wait_for(
                isolated_unreachable,
                timeout=10.0,
                description=f"isolated replicas {isolated} to be unreachable",
                interval=0.5,
            )
            quorum_leader = self._wait_stable_leader(remaining)
            during, target = self._write_and_wait(
                quorum_leader, nodes=remaining
            )
            self._wait_applied(target, nodes=remaining)
        finally:
            for argv in partition_commands(host, enabled=False):
                self.executor.run(argv, check=False)

        self._wait_healthy(timeout=30.0)
        final_leader = self._wait_stable_leader(self._all_nodes())
        self._wait_applied(target, timeout=25.0)
        snapshot = self.client.state(final_leader)
        if not isinstance(snapshot.get("events"), dict):
            raise ValidationFailure("leader state has no events map")
        if during is not None and during.get("code") != 200:
            raise ValidationFailure(f"majority write failed: {during!r}")
        return {
            "isolated_host": host,
            "isolated_replicas": isolated,
            "isolated_processes_running": True,
            "timeout_probe": timeout_probe,
            "remaining": remaining,
            "leader": leader,
            "final_leader": final_leader,
            "write_before": initial.get("applied_index"),
            "write_during": during.get("applied_index") if during else None,
        }

    def _scenario_isolated_leader(self) -> Dict[str, Any]:
        """Partition the leader's host with DROP and verify rejoin."""
        leader = self._wait_stable_leader(self._all_nodes())
        host = self.topology.host_for_replica(leader)
        isolated = self.topology.replicas_for_host(host)
        remaining = self._remaining(isolated)
        assert len(remaining) >= 3
        before, _ = self._write_and_wait(leader)
        self._wait_fully_applied()
        old_term = self._status_snapshot()[leader].get("term")
        during = None
        target = 0
        timeout_probe: Dict[str, Any] = {}
        try:
            for argv in partition_commands(host, enabled=True):
                self.executor.run(argv)
            if not self.processes.is_running(leader):
                raise ValidationFailure("old leader exited during partition")
            timeout_probe = self._assert_dropped_timeout(leader)
            if not all(self.processes.is_running(node_id) for node_id in isolated):
                raise ValidationFailure(
                    f"isolated replicas {isolated} must remain running"
                )
            new_leader = self._wait_leader_change(
                leader, remaining, DEFAULT_LEADER_TIMEOUT
            )
            new_term = self._status_snapshot()[new_leader].get("term")
            if not isinstance(new_term, int) or new_term <= old_term:
                raise ValidationFailure(
                    f"new leader term {new_term} did not exceed old {old_term}"
                )
            during, target = self._write_and_wait(
                new_leader, nodes=remaining
            )
            self._wait_applied(target, nodes=remaining)
        finally:
            for argv in partition_commands(host, enabled=False):
                self.executor.run(argv, check=False)

        self._wait_healthy(timeout=30.0)
        final_leader = self._wait_stable_leader(self._all_nodes())
        self._wait_applied(target, timeout=25.0)
        statuses = self._status_snapshot()
        old_status = statuses.get(leader)
        if not isinstance(old_status, dict):
            raise ValidationFailure(f"old leader {leader} unreachable after heal")
        if old_status.get("role") == "leader":
            raise ValidationFailure(
                f"old isolated leader {leader} still claims leadership after heal"
            )
        if old_status.get("term", 0) < new_term:
            raise ValidationFailure(
                f"old leader term {old_status.get('term')} < new leader term {new_term}"
            )
        if before.get("code") != 200 or (during and during.get("code") != 200):
            raise ValidationFailure("write failed around isolated leader")
        return {
            "leader": leader,
            "leader_host": host,
            "isolated_replicas": isolated,
            "isolated_processes_running": True,
            "timeout_probe": timeout_probe,
            "old_term": old_term,
            "new_leader": new_leader,
            "new_term": new_term,
            "final_leader": final_leader,
            "old_leader_after_heal": old_status,
        }

    def _scenario_packet_loss(self) -> Dict[str, Any]:
        """Run 1% packet loss on all hosts and verify stable consensus."""
        leader = self._wait_stable_leader(self._all_nodes())
        term = self._status_snapshot()[leader].get("term")
        metrics_runs = []
        try:
            self._apply_netem_mode("loss")
            before, target = self._write_and_wait(leader)
            self._wait_applied(target)
            for window in range(self.windows):
                snapshot = self._quiet_window_check(
                    leader, term, seconds=self.window_seconds
                )
                metrics_runs.append({"window": window, "metrics": snapshot})
            after, after_target = self._write_and_wait(leader)
            self._wait_applied(after_target)
        finally:
            self._apply_netem_mode("base")
        return {
            "leader": leader,
            "term": term,
            "loss": "1%",
            "windows": self.windows,
            "window_seconds": self.window_seconds,
            "write_before": before.get("applied_index"),
            "write_after": after.get("applied_index"),
            "metrics": metrics_runs,
        }

    def _scenario_high_latency(self) -> Dict[str, Any]:
        """Run WAN high-latency netem and verify stable consensus."""
        leader = self._wait_stable_leader(self._all_nodes())
        term = self._status_snapshot()[leader].get("term")
        metrics_runs = []
        try:
            self._apply_netem_mode("high-latency")
            before, target = self._write_and_wait(leader)
            self._wait_applied(target)
            for window in range(self.windows):
                snapshot = self._quiet_window_check(
                    leader, term, seconds=self.window_seconds
                )
                metrics_runs.append({"window": window, "metrics": snapshot})
            after, after_target = self._write_and_wait(leader)
            self._wait_applied(after_target)
        finally:
            self._apply_netem_mode("base")
        return {
            "leader": leader,
            "term": term,
            "delay": "100ms +/- 50ms per direction",
            "loss": "1%",
            "windows": self.windows,
            "window_seconds": self.window_seconds,
            "write_before": before.get("applied_index"),
            "write_after": after.get("applied_index"),
            "metrics": metrics_runs,
        }

    def _scenario_rolling_restart(self) -> Dict[str, Any]:
        """Restart one replica at a time, followers before the leader."""
        leader = self._wait_stable_leader(self._all_nodes())
        order = [node for node in self._all_nodes() if node != leader] + [leader]
        restarted = []
        writes = []
        for node_id in order:
            current_leader = self._wait_stable_leader(self._all_nodes())
            before = self._status_snapshot().get(node_id, {})
            self.processes.stop(node_id, force=False)
            if self.processes.is_running(node_id):
                raise ValidationFailure(f"{node_id} did not stop")
            self.processes.start(node_id)
            self._wait_replica_healthy(node_id)
            new_leader = self._wait_stable_leader(self._all_nodes())
            result, target = self._write_and_wait(new_leader)
            self._wait_applied(target, nodes=self._all_nodes(), timeout=25.0)
            after = self._status_snapshot().get(node_id, {})
            if not isinstance(after, dict):
                raise ValidationFailure(f"{node_id} unreachable after restart")
            if after.get("last_applied", -1) < before.get("last_applied", 0):
                raise ValidationFailure(
                    f"{node_id} regressed applied index after restart"
                )
            restarted.append(
                {
                    "node": node_id,
                    "leader_before": current_leader,
                    "leader_after": new_leader,
                    "applied_before": before.get("last_applied"),
                    "applied_after": after.get("last_applied"),
                }
            )
            writes.append(result.get("applied_index"))
        return {"order": order, "restarts": restarted, "writes": writes}

    def _scenario_replica_restart(self) -> Dict[str, Any]:
        """Restart one follower from its own SQLite file and verify state."""
        leader = self._wait_stable_leader(self._all_nodes())
        follower = next(
            node_id for node_id in self._all_nodes() if node_id != leader
        )
        before = self._status_snapshot().get(follower)
        if not isinstance(before, dict):
            raise ValidationFailure(f"{follower} status unavailable")
        db_path = self.cluster.replicas[follower].data_dir / f"{follower}.db"
        if not db_path.is_file() or db_path.stat().st_size <= 0:
            raise ValidationFailure(f"missing SQLite database {db_path}")
        size_before = db_path.stat().st_size
        self.processes.stop(follower, force=False)
        if not db_path.is_file():
            raise ValidationFailure(f"database disappeared on stop: {db_path}")
        self.processes.start(follower)
        self._wait_replica_healthy(follower)
        self._wait_stable_leader(self._all_nodes())
        after = self._status_snapshot().get(follower)
        if not isinstance(after, dict):
            raise ValidationFailure(f"{follower} status unavailable after restart")
        for field in ("term", "last_log_term", "last_log_index", "last_applied"):
            if after.get(field, -1) < before.get(field, 0):
                raise ValidationFailure(
                    f"{follower} {field} regressed: "
                    f"{before.get(field)} -> {after.get(field)}"
                )
        if not db_path.is_file() or db_path.stat().st_size <= 0:
            raise ValidationFailure(f"database not recovered at {db_path}")
        result, target = self._write_and_wait(leader)
        self._wait_applied(target, timeout=25.0)
        return {
            "leader": leader,
            "restarted": follower,
            "db_path": str(db_path),
            "db_size_before": size_before,
            "db_size_after": db_path.stat().st_size,
            "status_before": before,
            "status_after": after,
            "write": result.get("applied_index"),
        }

    def _scenario_empty_data_replacement(self) -> Dict[str, Any]:
        """Replace one follower with empty data dir and install a snapshot."""
        leader = self._wait_stable_leader(self._all_nodes())
        follower = next(
            node_id for node_id in self._all_nodes() if node_id != leader
        )
        initial, target0 = self._write_and_wait(leader)
        self._wait_applied(target0)
        self.processes.stop(follower, force=False)
        # Advance the leader's log and compact it while the follower is gone.
        for _ in range(2):
            _, target = self._write_and_wait(leader, nodes=self._remaining([follower]))
        self._wait_applied(target, nodes=self._remaining([follower]))
        snapshot = self.client.snapshot(leader)
        snapshot_status = snapshot.get("status", {})
        snapshot_index = snapshot_status.get("snapshot_index")
        if not snapshot.get("taken") or not isinstance(snapshot_index, int):
            raise ValidationFailure(f"leader snapshot failed: {snapshot!r}")
        if snapshot_index < target:
            raise ValidationFailure(
                f"snapshot index {snapshot_index} < target {target}"
            )
        data_dir = self.cluster.replicas[follower].data_dir
        if data_dir.exists():
            shutil.rmtree(data_dir)
        data_dir.mkdir(parents=True, exist_ok=True)
        self.processes.start(follower, fresh_log=True)
        self._wait_replica_healthy(follower)
        self._wait_for(
            lambda: (
                (lambda status: isinstance(status, dict)
                 and status.get("snapshot_index", 0) >= snapshot_index
                 and status.get("last_applied", 0) >= target)
                (self._status_snapshot().get(follower))
            ),
            timeout=35.0,
            description=(
                f"{follower} snapshot_index >= {snapshot_index} and "
                f"last_applied >= {target}"
            ),
            interval=0.2,
        )
        self._wait_stable_leader(self._all_nodes())
        log = self.processes.log_text(follower, tail=2000)
        if "installed snapshot" not in log:
            # The install may be logged slightly after the status updates.
            try:
                self._wait_for(
                    lambda: "installed snapshot"
                    in self.processes.log_text(follower, tail=2000),
                    timeout=10.0,
                    description=f"{follower} InstallSnapshot log line",
                    interval=0.2,
                )
            except ValidationFailure as exc:
                raise ValidationFailure(
                    f"{follower} did not log InstallSnapshot after empty "
                    f"replacement: {exc}"
                ) from exc
        after = self._status_snapshot().get(follower)
        final, final_target = self._write_and_wait(
            self._wait_stable_leader(self._all_nodes())
        )
        self._wait_applied(final_target)
        return {
            "leader": leader,
            "replaced": follower,
            "initial_write": initial.get("applied_index"),
            "leader_snapshot_index": snapshot_index,
            "replacement_status": after,
            "final_write": final.get("applied_index"),
            "install_snapshot_logged": True,
        }

    def _scenario_no_duplicate_writes(self) -> Dict[str, Any]:
        """Retry one command after follower recovery and verify dedupe."""
        leader = self._wait_stable_leader(self._all_nodes())
        command = self._next_command("dedupe-check")
        first, first_target = self._write_and_wait(leader, command)
        self._wait_applied(first_target)
        if first.get("deduplicated") is not False:
            raise ValidationFailure(f"first write was deduplicated: {first!r}")

        follower = next(
            node_id for node_id in self._all_nodes() if node_id != leader
        )
        self.processes.stop(follower, force=True)
        self.processes.start(follower)
        self._wait_replica_healthy(follower)
        current_leader = self._wait_stable_leader(self._all_nodes())
        self._wait_applied(first_target, timeout=25.0)
        second, second_target = self._write_and_wait(
            current_leader, command
        )
        self._wait_applied(second_target)
        if second.get("deduplicated") is not True:
            raise ValidationFailure(
                f"retry was not deduplicated after recovery: {second!r}"
            )
        if second.get("applied_index") != first.get("applied_index"):
            raise ValidationFailure(
                "deduplicated retry changed applied_index: "
                f"{first.get('applied_index')} -> {second.get('applied_index')}"
            )
        if second.get("result") != first.get("result"):
            raise ValidationFailure("deduplicated retry changed result")
        count = self._state_log_count(current_leader, command)
        if count != 1:
            raise ValidationFailure(
                f"msg_id {command['msg_id']} appears {count} times in history"
            )
        distinct = self._next_command("after-dedupe")
        third, third_target = self._write_and_wait(current_leader, distinct)
        self._wait_applied(third_target)
        if third.get("applied_index") != first.get("applied_index") + 1:
            raise ValidationFailure(
                f"distinct command applied_index mismatch: {third!r}"
            )
        return {
            "leader": current_leader,
            "restarted_follower": follower,
            "first": first,
            "deduplicated_retry": second,
            "history_matches": count,
            "distinct_write": third,
        }

    def _scenario_one_leader_per_term(self) -> Dict[str, Any]:
        """Assert the monitor saw no same-term dual leadership."""
        if self.monitor is None:
            raise ValidationFailure("leader monitor did not start")
        for _ in range(2):
            time.sleep(0.4)
            self.monitor.assert_clean()
        summary = self.monitor.summary()
        if not summary["leaders_by_term"]:
            raise ValidationFailure(
                "leader monitor observed no leader terms; status polling failed"
            )
        return summary


def parse_scenarios(raw: str, profile: str) -> List[str]:
    """Parse comma-separated scenario names, expanding ``all``."""
    if raw.strip().lower() in ("all", "*"):
        return list(ALL_SCENARIOS)
    names = [part.strip() for part in raw.split(",") if part.strip()]
    if not names:
        raise ValueError("at least one scenario is required")
    unknown = [name for name in names if name not in ALL_SCENARIOS]
    if unknown:
        raise ValueError("unknown scenario(s): " + ", ".join(unknown))
    return names


def ensure_netns_mount() -> Optional[str]:
    """Ensure /run/netns exists and is writable; mount tmpfs when needed."""
    path = Path("/run/netns")
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    if path.is_dir() and os.access(path, os.W_OK):
        return None
    if not path.is_dir():
        return "/run/netns directory is missing"
    mount_bin = shutil.which("mount")
    if mount_bin is None:
        return "/run/netns is not writable and mount is unavailable"
    result = subprocess.run(
        [mount_bin, "-t", "tmpfs", "tmpfs", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        return f"cannot mount tmpfs on /run/netns: {detail}"
    return None


def check_prerequisites() -> List[str]:
    """Return human-readable reasons the current process cannot run T17."""
    missing: List[str] = []
    if os.geteuid() != 0:
        missing.append(
            "must run as root or inside a rootless user+network namespace "
            "(unshare -Urnm)"
        )
    for tool in ("ip", "tc", "iptables"):
        if shutil.which(tool) is None:
            missing.append(f"missing required tool: {tool}")
    if not missing:
        error = ensure_netns_mount()
        if error:
            missing.append(error)
    return missing


def maybe_reexec_in_userns(argv: Sequence[str]) -> Optional[int]:
    """Re-exec in rootless user+network namespace when permitted.

    Returns None when already privileged or when re-exec is unavailable;
    callers then report a blocked prerequisite instead of pretending success.
    """
    if os.geteuid() == 0 or os.environ.get("SDCAL_MULTIHOST_REEXEC") == "1":
        return None
    unshare = shutil.which("unshare")
    if unshare is None:
        return None
    shell = shutil.which("sh")
    if shell is None:
        return None
    script = str(Path(__file__).resolve())
    command = [
        unshare,
        "-Urnm",
        "--map-root-user",
        shell,
        "-c",
        (
            "if [ ! -d /run/netns ]; then mkdir -p /run/netns 2>/dev/null || true; fi; "
            "mount -t tmpfs tmpfs /run/netns 2>/dev/null || true; "
            'exec "$@"'
        ),
        "sh",
        sys.executable,
        script,
        *argv,
    ]
    env = dict(os.environ)
    env["SDCAL_MULTIHOST_REEXEC"] = "1"
    result = subprocess.run(
        command,
        cwd=str(REPO_ROOT),
        env=env,
        check=False,
    )
    return result.returncode


def write_results(result: Mapping[str, Any], output: Optional[Path], workdir: Path) -> Path:
    """Write JSON results beside the workdir or to the requested path."""
    target = output if output is not None else workdir / "results.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return target


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI parser for multi-host validation."""
    parser = argparse.ArgumentParser(
        description=(
            "Validate native SD Calendario on Linux LAN/WAN network "
            "namespaces with tc netem and iptables faults"
        )
    )
    parser.add_argument(
        "--distribution",
        choices=MULTIHOST_DISTRIBUTIONS,
        help="replica placement across hosts",
    )
    parser.add_argument(
        "--profile",
        choices=("lan", "wan"),
        help="network/timeout profile",
    )
    parser.add_argument(
        "--scenarios",
        default="all",
        help="comma-separated scenario names or 'all'",
    )
    parser.add_argument(
        "--workdir",
        default=None,
        help="directory for generated config, certs, logs and results",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="optional path for results JSON (default WORKDIR/results.json)",
    )
    parser.add_argument(
        "--windows",
        type=int,
        default=DEFAULT_WINDOWS,
        help="quiet windows for packet-loss/high-latency scenarios",
    )
    parser.add_argument(
        "--window-seconds",
        type=float,
        default=DEFAULT_WINDOW_SECONDS,
        help="seconds per quiet window (T13 acceptance uses 60)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the topology/command plan without touching namespaces",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Parse arguments, plan or execute validation, and write results."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.distribution is None or args.profile is None:
        if args.dry_run:
            parser.error("--dry-run requires --distribution and --profile")
        parser.error("--distribution and --profile are required")
    if args.windows < 1:
        parser.error("--windows must be at least 1")
    if args.window_seconds <= 0:
        parser.error("--window-seconds must be positive")
    try:
        scenarios = parse_scenarios(args.scenarios, args.profile)
    except ValueError as exc:
        parser.error(str(exc))
    topology = build_topology(args.distribution)
    workdir = (
        Path(args.workdir).expanduser().resolve()
        if args.workdir
        else Path(tempfile.mkdtemp(prefix="sdcal-multihost-"))
    )
    output = Path(args.output).expanduser().resolve() if args.output else None

    if args.dry_run:
        plan = build_plan(topology, args.profile, scenarios, workdir)
        plan["scenarios_requested"] = scenarios
        plan["windows"] = args.windows
        plan["window_seconds"] = args.window_seconds
        print(json.dumps(plan, indent=2, sort_keys=True))
        return 0

    if os.environ.get("SDCAL_MULTIHOST_REEXEC") != "1" and os.geteuid() != 0:
        code = maybe_reexec_in_userns(sys.argv[1:])
        if code is not None:
            return code

    missing = check_prerequisites()
    if missing:
        result = {
            "result": "blocked",
            "distribution": args.distribution,
            "profile": args.profile,
            "workdir": str(workdir),
            "prerequisites": missing,
            "scenarios_requested": scenarios,
            "plan": build_plan(topology, args.profile, scenarios, workdir),
        }
        target = write_results(result, output, workdir)
        print(
            "BLOCKED: " + "; ".join(missing) + f"\nresults: {target}",
            file=sys.stderr,
        )
        return 77

    workdir.mkdir(parents=True, exist_ok=True)
    validator = MultihostValidator(
        topology,
        args.profile,
        scenarios,
        workdir,
        windows=args.windows,
        window_seconds=args.window_seconds,
        output=output,
    )
    result = validator.run()
    target = write_results(result, output, workdir)
    print(f"{result['result'].upper()}: {args.distribution} {args.profile}")
    print(f"results: {target}")
    return 0 if result.get("result") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
