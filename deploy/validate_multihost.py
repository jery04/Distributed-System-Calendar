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

from __future__ import annotations  # Imports annotations from __future__ for implementation support

import argparse  # Imports argparse for implementation support
import concurrent.futures  # Imports concurrent.futures for implementation support
import http.client  # Imports http.client for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import shutil  # Imports shutil for implementation support
import signal  # Imports signal for implementation support
import socket  # Imports socket for implementation support
import ssl  # Imports ssl for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
import tempfile  # Imports tempfile for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
import urllib.parse  # Imports urllib.parse for implementation support
from dataclasses import dataclass  # Imports dataclass from dataclasses for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple  # Imports Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple from typing for implementation support

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import yaml  # Imports yaml for implementation support

from server.native.auth import INTERNAL_TOKEN_HEADER  # Imports INTERNAL_TOKEN_HEADER from server.native.auth for implementation support
from server.native.cluster import PooledHttpClient  # Imports PooledHttpClient from server.native.cluster for implementation support
from server.native.config import ClusterConfig, load_cluster_config  # Imports ClusterConfig, load_cluster_config from server.native.config for implementation support
from server.native.ctl import CtlError, validate_cluster  # Imports CtlError, validate_cluster from server.native.ctl for implementation support
from server.native.profiles import get_timeout_profile  # Imports get_timeout_profile from server.native.profiles for implementation support
from server.native.tls import (  # Imports create_client_ssl_context, generate_certificates from server.native.tls for implementation support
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

    # 0. Update or initialize typed state
    name: str
    # 1. Update or initialize typed state
    hosts: Tuple[str, ...]
    # 2. Update or initialize typed state
    placements: Mapping[str, str]

    # 3. Define a supporting implementation
    def ip(self, host: str) -> str:
        """Return the private bridge IP assigned to one logical host."""
        # 0. Update or initialize state
        index = self.hosts.index(host)
        # 1. Return the prepared result
        return f"10.200.0.{HOST_IP_BASE + index}"

    # 4. Define a supporting implementation
    def replicas_for_host(self, host: str) -> List[str]:
        """Return replica IDs placed on one host, in stable order."""
        # 0. Return the prepared result
        return sorted(
            node_id
            for node_id, placed in self.placements.items()
            if placed == host
        )

    # 5. Define a supporting implementation
    def host_for_replica(self, node_id: str) -> str:
        """Return the logical host holding one replica."""
        # 0. Return the prepared result
        return self.placements[node_id]


def build_topology(name: str) -> Topology:
    """Build the strict one-replica-per-node distribution."""
    # 0. Apply conditional handling
    if name == "1-1-1-1-1":
        return Topology(
            name=name,
            hosts=("host-a", "host-b", "host-c", "host-d", "host-e"),
            placements={f"n{i}": f"host-{chr(ord('a') + i)}" for i in range(5)},
        )
    # 1. Report the error condition
    raise ValueError(
        "distribution must be one of: " + ", ".join(MULTIHOST_DISTRIBUTIONS)
    )


def namespace_prefix() -> str:
    """Return a per-process prefix keeping host netns names collision-free."""
    # 0. Return the prepared result
    return f"sdcal17-{os.getpid()}"


def namespace_for(host: str) -> str:
    """Return the network namespace name for one logical host."""
    # 0. Return the prepared result
    return f"{namespace_prefix()}-{host}"


def root_veth(host: str) -> str:
    """Return the bridge-side veth name for a logical host (<=15 chars)."""
    # 0. Update or initialize state
    topology = build_topology("1-1-1-1-1")
    # 1. Update or initialize state
    index = topology.hosts.index(host) if host in topology.hosts else 0
    # 2. Return the prepared result
    return f"sdv17{index}"


def network_setup_commands(topology: Topology) -> List[List[str]]:
    """Return the netns/bridge/veth setup commands for a topology."""
    # 0. Update or initialize typed state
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
    # 1. Iterate through the items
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
    # 2. Return the prepared result
    return commands


def network_teardown_commands(topology: Topology) -> List[List[str]]:
    """Return cleanup commands in reverse dependency order."""
    # 0. Update or initialize typed state
    commands: List[List[str]] = []
    # 1. Iterate through the items
    for index in range(len(topology.hosts) - 1, -1, -1):
        host = topology.hosts[index]
        ns = namespace_for(host)
        commands.append(["ip", "link", "del", f"sdv17{index}"])
        commands.append(["ip", "netns", "del", ns])
    # 2. Execute the operation
    commands.append(["ip", "link", "del", BRIDGE_NAME])
    # 3. Return the prepared result
    return commands


def netem_args(profile: str, mode: str = "base") -> List[str]:
    """Return `tc netem` arguments for base, loss, or high-latency mode.

    LAN uses 1 ms +/- 1 ms per direction (about 1-5 ms RTT). WAN uses
    50 ms +/- 25 ms per direction with 1% loss (about 50-150 ms RTT).
    The high-latency stress mode doubles the delay while keeping the WAN
    profile's 1 s transport timeout and 3-6 s election range.
    """
    # 0. Apply conditional handling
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
    # 1. Report the error condition
    raise ValueError(f"unsupported netem mode/profile: {mode}/{profile}")


def apply_netem_commands(
    topology: Topology, profile: str, mode: str = "base"
) -> List[List[str]]:
    """Build `tc qdisc replace` commands on every host namespace."""
    # 0. Update or initialize state
    args = netem_args(profile, mode)
    # 1. Return the prepared result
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
    # 0. Update or initialize state
    ns = namespace_for(host)
    # 1. Update or initialize state
    action = "-I" if enabled else "-D"
    # 2. Return the prepared result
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
    # 0. Update or initialize state
    topology = build_topology("1-1-1-1-1")
    # 1. Update or initialize state
    index = topology.hosts.index(host) if host in topology.hosts else 0
    # 2. Return the prepared result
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
    # 0. Update or initialize state
    config_path = workdir / "cluster.yaml"
    # 1. Update or initialize state
    hosts = []
    # 2. Iterate through the items
    for host in topology.hosts:
        hosts.append(
            {
                "host": host,
                "namespace": namespace_for(host),
                "ip": topology.ip(host),
                "replicas": topology.replicas_for_host(host),
            }
        )
    # 3. Update or initialize state
    scenario_plan = {}
    # 4. Iterate through the items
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
    # 5. Return the prepared result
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
    # 0. Update or initialize state
    host = topology.hosts[0]
    # 1. Apply conditional handling
    if scenario == "host-loss":
        return [link_state_command(host, up=False)]
    # 2. Apply conditional handling
    if scenario == "two-host-loss":
        return [
            link_state_command(topology.hosts[0], up=False),
            link_state_command(topology.hosts[1], up=False),
        ]
    # 3. Apply conditional handling
    if scenario in ("minority-partition", "isolated-leader"):
        return partition_commands(host, enabled=True)
    # 4. Apply conditional handling
    if scenario == "packet-loss":
        if profile not in SCENARIO_PROFILES[scenario]:
            return []
        return apply_netem_commands(topology, profile, "loss")
    # 5. Apply conditional handling
    if scenario == "high-latency":
        if profile not in SCENARIO_PROFILES[scenario]:
            return []
        return apply_netem_commands(topology, profile, "high-latency")
    # 6. Return the prepared result
    return []


@dataclass
class CommandRecord:
    """One externally visible command executed by the harness."""

    # 0. Update or initialize typed state
    argv: List[str]
    # 1. Update or initialize typed state
    kind: str
    # 2. Update or initialize typed state
    returncode: Optional[int] = None
    # 3. Update or initialize typed state
    started_at: float = 0.0

    # 4. Define a supporting implementation
    def as_dict(self) -> Dict[str, Any]:
        """Return a JSON-serializable command record."""
        # 0. Return the prepared result
        return {
            "argv": list(self.argv),
            "kind": self.kind,
            "returncode": self.returncode,
            "started_at": self.started_at,
        }


class CommandExecutor:
    """Run commands, spawn processes and keep a JSON-safe command log."""

    # 0. Define a supporting implementation
    def __init__(self) -> None:
        """Describe what __init__ function does.
        """
        # 0. Update or initialize typed state
        self.commands: List[CommandRecord] = []
        # 1. Update or initialize state
        self._lock = threading.Lock()

    # 1. Define a supporting implementation
    def _append(self, record: CommandRecord) -> None:
        """Describe what _append function does.
        """
        # 0. Use resources within a scoped context
        with self._lock:
            self.commands.append(record)

    # 2. Define a supporting implementation
    def run(
        self,
        argv: Sequence[str],
        *,
        check: bool = True,
        timeout: float = 30.0,
    ) -> subprocess.CompletedProcess:
        """Run one command and record its argv and exit code."""
        # 0. Update or initialize state
        record = CommandRecord(
            argv=[str(value) for value in argv],
            kind="run",
            started_at=time.time(),
        )
        # 1. Execute the operation
        self._append(record)
        # 2. Handle guarded operations and failures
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
        # 3. Update or initialize state
        record.returncode = result.returncode
        # 4. Apply conditional handling
        if check and result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()
            if len(detail) > 800:
                detail = detail[-800:]
            raise ValidationFailure(
                f"command failed ({result.returncode}): "
                f"{' '.join(record.argv)}: {detail}"
            )
        # 5. Return the prepared result
        return result

    # 3. Define a supporting implementation
    def spawn(
        self,
        argv: Sequence[str],
        *,
        log_path: Path,
    ) -> subprocess.Popen:
        """Start a background process and append output to ``log_path``."""
        # 0. Update or initialize state
        record = CommandRecord(
            argv=[str(value) for value in argv],
            kind="spawn",
            started_at=time.time(),
        )
        # 1. Execute the operation
        self._append(record)
        # 2. Execute the operation
        log_path.parent.mkdir(parents=True, exist_ok=True)
        # 3. Update or initialize state
        handle = log_path.open("ab")
        # 4. Update or initialize state
        env = sanitized_replica_environment()
        # 5. Handle guarded operations and failures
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
        # 6. Return the prepared result
        return process

    # 4. Define a supporting implementation
    def signal_process(
        self, process: subprocess.Popen, *, sig: int, label: str
    ) -> None:
        """Send a signal to a managed process and record the action."""
        # 0. Update or initialize state
        record = CommandRecord(
            argv=[f"{label}:signal={sig}", f"pid={process.pid}"],
            kind="signal",
            started_at=time.time(),
        )
        # 1. Execute the operation
        self._append(record)
        # 2. Handle guarded operations and failures
        try:
            process.send_signal(sig)
            record.returncode = 0
        except OSError:
            record.returncode = -1


def sanitized_replica_environment() -> Dict[str, str]:
    """Remove ambient SDCAL overrides so cluster.yaml/profile is authoritative."""
    # 0. Update or initialize state
    env = dict(os.environ)
    # 1. Iterate through the items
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
    # 2. Update or initialize state
    env["PYTHONUNBUFFERED"] = "1"
    # 3. Return the prepared result
    return env


def write_cluster_config(
    workdir: Path, topology: Topology, profile: str
) -> ClusterConfig:
    """Write cluster.yaml, secrets and mTLS certificates for the harness."""
    # 0. Execute the operation
    workdir.mkdir(parents=True, exist_ok=True)
    # 1. Update or initialize state
    secrets = workdir / "secrets"
    # 2. Update or initialize state
    certs = workdir / "certs"
    # 3. Execute the operation
    secrets.mkdir(parents=True, exist_ok=True)
    # 4. Execute the operation
    certs.mkdir(parents=True, exist_ok=True)
    # 5. Update or initialize typed state
    payload: Dict[str, Any] = {
        "profile": profile,
        "internal_token_file": str(secrets / "internal-token"),
        "api_tokens_file": str(secrets / "api-tokens.json"),
        "auth_secret_file": str(secrets / "auth-secret"),
        "tls_ca_file": str(certs / "ca.crt"),
        "replicas": [],
        "apis": [],
    }
    # 6. Iterate through the items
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
    # 7. Iterate through the items
    for index in range(1, 4):
        payload["apis"].append(
            {
                "id": f"api-{index}",
                "host": f"api-node-{index}",
                "bind": f"127.0.0.1:{API_BASE_PORT + index - 1}",
                "advertise_url": f"http://127.0.0.1:{API_BASE_PORT + index - 1}",
            }
        )
    # 8. Update or initialize state
    path = workdir / "cluster.yaml"
    # 9. Execute the operation
    path.write_text(
        yaml.safe_dump(payload, sort_keys=False), encoding="utf-8"
    )
    # 10. Update or initialize state
    cluster = load_cluster_config(path)
    # 11. Execute the operation
    generate_certificates(cluster)
    # 12. Execute the operation
    (secrets / "internal-token").write_text(
        "multihost-validation-internal-token-at-least-32-chars\n",
        encoding="utf-8",
    )
    # 13. Execute the operation
    (secrets / "api-tokens.json").write_text(
        json.dumps({"alice": "a" * 40}), encoding="utf-8"
    )
    # 14. Execute the operation
    (secrets / "auth-secret").write_text("s" * 48, encoding="utf-8")
    # 15. Update or initialize state
    warnings = validate_cluster(cluster)
    # 16. Apply conditional handling
    if warnings:
        raise ValidationFailure(
            "unexpected placement warning: " + "; ".join(warnings)
        )
    # 17. Return the prepared result
    return cluster


class ReplicaClient:
    """Pooled mTLS client for status and internal endpoints of five replicas."""

    # 0. Define a supporting implementation
    def __init__(self, cluster: ClusterConfig, profile: str) -> None:
        """Describe what __init__ function does.
        """
        # 0. Update or initialize state
        self.cluster = cluster
        # 1. Update or initialize state
        self.urls = {
            node_id: spec.advertise_url
            for node_id, spec in cluster.replicas.items()
        }
        # 2. Update or initialize state
        self.node_ids = list(self.urls)
        # 3. Update or initialize state
        self.token = cluster.internal_token_file.read_text(
            encoding="utf-8"
        ).strip()
        # 4. Update or initialize state
        cert_spec = cluster.replicas["n0"]
        # 5. Update or initialize state
        self.ssl_context = create_client_ssl_context(
            cluster.tls_ca_file,
            cert_spec.tls_cert_file,
            cert_spec.tls_key_file,
        )
        # 6. Update or initialize state
        self.http = PooledHttpClient(ssl_context=self.ssl_context)
        # 7. Update or initialize state
        profile_settings = get_timeout_profile(profile)
        # 8. Update or initialize state
        self.status_timeout = max(
            1.0, float(profile_settings.transport_timeout) + 0.25
        )
        # 9. Update or initialize state
        self.executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=len(self.node_ids)
        )

    # 1. Define a supporting implementation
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
        # 0. Update or initialize state
        headers = {INTERNAL_TOKEN_HEADER: self.token}
        # 1. Update or initialize state
        url = self.urls[node_id] + path
        # 2. Return the prepared result
        return self.http.request_json(
            method,
            url,
            body=body,
            headers=headers,
            timeout=timeout,
        )

    # 2. Define a supporting implementation
    def statuses(
        self, *, timeout: Optional[float] = None
    ) -> Dict[str, Optional[Dict[str, Any]]]:
        """Query every replica concurrently; unreachable nodes map to None."""
        # 0. Update or initialize state
        effective = self.status_timeout if timeout is None else timeout

        # 1. Define a supporting implementation
        def one(node_id: str) -> Optional[Dict[str, Any]]:
            """Describe what one function does.
            """
            # 0. Handle guarded operations and failures
            try:
                status, payload = self.request(
                    node_id, "GET", "/status", timeout=effective
                )
            except Exception:
                return None
            # 1. Apply conditional handling
            if status == 200 and isinstance(payload, dict):
                return payload
            # 2. Return the prepared result
            return None

        # 2. Update or initialize typed state
        result: Dict[str, Optional[Dict[str, Any]]] = {}
        # 3. Update or initialize state
        futures = {
            self.executor.submit(one, node_id): node_id
            for node_id in self.node_ids
        }
        # 4. Iterate through the items
        for future, node_id in futures.items():
            try:
                result[node_id] = future.result()
            except Exception:
                result[node_id] = None
        # 5. Return the prepared result
        return result

    # 3. Define a supporting implementation
    def status(
        self, node_id: str, *, timeout: Optional[float] = None
    ) -> Optional[Dict[str, Any]]:
        """Return one replica status or None when unreachable."""
        # 0. Update or initialize state
        effective = self.status_timeout if timeout is None else timeout
        # 1. Handle guarded operations and failures
        try:
            status, payload = self.request(
                node_id, "GET", "/status", timeout=effective
            )
        except Exception:
            return None
        # 2. Apply conditional handling
        if status == 200 and isinstance(payload, dict):
            return payload
        # 3. Return the prepared result
        return None

    # 4. Define a supporting implementation
    def metrics(
        self, node_id: str, *, timeout: float = 2.0
    ) -> Dict[str, Any]:
        """Return one replica's metrics payload."""
        # 0. Update or initialize state
        status, payload = self.request(
            node_id, "GET", "/metrics", timeout=timeout
        )
        # 1. Apply conditional handling
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"metrics on {node_id} returned {status}: {payload!r}"
            )
        # 2. Return the prepared result
        return payload

    # 5. Define a supporting implementation
    def reset_metrics(self, node_id: str) -> None:
        """Reset metrics on one reachable replica."""
        # 0. Update or initialize state
        status, payload = self.request(
            node_id, "POST", "/metrics/reset", timeout=3.0
        )
        # 1. Apply conditional handling
        if status != 200:
            raise ValidationFailure(
                f"metrics reset on {node_id} returned {status}: {payload!r}"
            )

    # 6. Define a supporting implementation
    def propose(
        self, node_id: str, command: Dict[str, Any], *, timeout: float = 4.0
    ) -> Tuple[int, Any]:
        """POST one proposal directly to a replica."""
        # 0. Return the prepared result
        return self.request(
            node_id,
            "POST",
            "/propose",
            body=command,
            timeout=timeout,
        )

    # 7. Define a supporting implementation
    def snapshot(self, node_id: str) -> Dict[str, Any]:
        """Ask one replica to compact its applied log."""
        # 0. Update or initialize state
        status, payload = self.request(
            node_id, "POST", "/snapshot", timeout=4.0
        )
        # 1. Apply conditional handling
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"snapshot on {node_id} returned {status}: {payload!r}"
            )
        # 2. Return the prepared result
        return payload

    # 8. Define a supporting implementation
    def state(self, node_id: str, *, include_log: bool = False) -> Dict[str, Any]:
        """Read one replica's applied state, optionally with history."""
        # 0. Update or initialize state
        path = "/state?include_log=true" if include_log else "/state"
        # 1. Update or initialize state
        status, payload = self.request(node_id, "GET", path, timeout=4.0)
        # 2. Apply conditional handling
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"state on {node_id} returned {status}: {payload!r}"
            )
        # 3. Return the prepared result
        return payload

    # 9. Define a supporting implementation
    def sync(
        self, node_id: str, *, since: int = 0, limit: int = 1000
    ) -> Dict[str, Any]:
        """Read a replica's applied command history page."""
        # 0. Update or initialize state
        path = f"/sync?since={since}&limit={limit}"
        # 1. Update or initialize state
        status, payload = self.request(node_id, "GET", path, timeout=4.0)
        # 2. Apply conditional handling
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"sync on {node_id} returned {status}: {payload!r}"
            )
        # 3. Return the prepared result
        return payload

    # 10. Define a supporting implementation
    def probe_dropped(
        self, node_id: str, *, timeout: float
    ) -> Tuple[float, str]:
        """Probe a node expected to drop packets and return elapsed/error."""
        # 0. Update or initialize state
        started = time.monotonic()
        # 1. Handle guarded operations and failures
        try:
            self.request(node_id, "GET", "/status", timeout=timeout)
        except Exception as exc:
            elapsed = time.monotonic() - started
            return elapsed, f"{type(exc).__name__}: {exc}"
        # 2. Report the error condition
        raise ValidationFailure(
            f"expected dropped packets on {node_id}, but /status answered"
        )

    # 11. Define a supporting implementation
    def close(self) -> None:
        """Stop the probe pool and close pooled HTTP connections."""
        # 0. Execute the operation
        self.executor.shutdown(wait=False, cancel_futures=True)
        # 1. Execute the operation
        self.http.close()


class ProcessManager:
    """Start, stop and inspect one native replica process per node."""

    # 0. Define a supporting implementation
    def __init__(
        self,
        cluster: ClusterConfig,
        topology: Topology,
        executor: CommandExecutor,
        workdir: Path,
    ) -> None:
        """Describe what __init__ function does.
        """
        # 0. Update or initialize state
        self.cluster = cluster
        # 1. Update or initialize state
        self.topology = topology
        # 2. Update or initialize state
        self.executor = executor
        # 3. Update or initialize state
        self.workdir = workdir
        # 4. Update or initialize state
        self.log_dir = workdir / "logs"
        # 5. Execute the operation
        self.log_dir.mkdir(parents=True, exist_ok=True)
        # 6. Update or initialize typed state
        self.processes: Dict[str, subprocess.Popen] = {}

    # 1. Define a supporting implementation
    def log_path(self, node_id: str) -> Path:
        """Return the log file path for one replica."""
        # 0. Return the prepared result
        return self.log_dir / f"{node_id}.log"

    # 2. Define a supporting implementation
    def command(self, node_id: str) -> List[str]:
        """Return the `ip netns exec ... sdcal_replica` command line."""
        # 0. Update or initialize state
        host = self.topology.host_for_replica(node_id)
        # 1. Return the prepared result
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

    # 3. Define a supporting implementation
    def start(self, node_id: str, *, fresh_log: bool = False) -> None:
        """Start one replica and track its process handle."""
        # 0. Apply conditional handling
        if node_id in self.processes and self.processes[node_id].poll() is None:
            raise ValidationFailure(f"replica {node_id} is already running")
        # 1. Update or initialize state
        path = self.log_path(node_id)
        # 2. Apply conditional handling
        if fresh_log:
            path.unlink(missing_ok=True)
        # 3. Update or initialize state
        process = self.executor.spawn(
            self.command(node_id), log_path=path
        )
        # 4. Update or initialize state
        self.processes[node_id] = process

    # 4. Define a supporting implementation
    def start_all(self) -> None:
        """Start all five replicas."""
        # 0. Iterate through the items
        for node_id in sorted(self.cluster.replicas):
            self.start(node_id)

    # 5. Define a supporting implementation
    def is_running(self, node_id: str) -> bool:
        """Report whether a replica process exists and has not exited."""
        # 0. Update or initialize state
        process = self.processes.get(node_id)
        # 1. Return the prepared result
        return process is not None and process.poll() is None

    # 6. Define a supporting implementation
    def stop(self, node_id: str, *, force: bool = False) -> None:
        """Stop one replica, releasing its database lock and port."""
        # 0. Update or initialize state
        process = self.processes.pop(node_id, None)
        # 1. Apply conditional handling
        if process is None:
            return
        # 2. Apply conditional handling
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

    # 7. Define a supporting implementation
    def stop_all(self) -> None:
        """Stop every managed replica process."""
        # 0. Iterate through the items
        for node_id in list(self.processes):
            self.stop(node_id)

    # 8. Define a supporting implementation
    def log_text(self, node_id: str, *, tail: int = 40) -> str:
        """Return the tail of one replica's log file."""
        # 0. Update or initialize state
        path = self.log_path(node_id)
        # 1. Apply conditional handling
        if not path.exists():
            return ""
        # 2. Update or initialize state
        lines = path.read_text(
            encoding="utf-8", errors="replace"
        ).splitlines()
        # 3. Return the prepared result
        return "\n".join(lines[-tail:])

    # 9. Define a supporting implementation
    def debug_summary(self, client: ReplicaClient) -> str:
        """Collect short statuses and process exits for failure messages."""
        # 0. Update or initialize state
        lines = []
        # 1. Update or initialize state
        statuses = client.statuses()
        # 2. Iterate through the items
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
        # 3. Iterate through the items
        for node_id in sorted(self.processes):
            tail = self.log_text(node_id, tail=10)
            if tail:
                lines.append(f"--- {node_id} log tail ---\n{tail}")
        # 4. Return the prepared result
        return "\n".join(lines)


class LeaderMonitor:
    """Continuously observe statuses and reject two leaders in one term."""

    # 0. Define a supporting implementation
    def __init__(self, client: ReplicaClient, interval: float = 0.25) -> None:
        """Describe what __init__ function does.
        """
        # 0. Update or initialize state
        self.client = client
        # 1. Update or initialize state
        self.interval = interval
        # 2. Update or initialize state
        self.stop_event = threading.Event()
        # 3. Update or initialize state
        self.thread = threading.Thread(
            target=self._run, name="sdcal-leader-monitor", daemon=True
        )
        # 4. Update or initialize typed state
        self.leaders_by_term: Dict[int, set] = {}
        # 5. Update or initialize typed state
        self.violations: List[str] = []
        # 6. Update or initialize state
        self.sweeps = 0
        # 7. Update or initialize state
        self._lock = threading.Lock()

    # 1. Define a supporting implementation
    def start(self) -> "LeaderMonitor":
        """Start background status polling."""
        # 0. Execute the operation
        self.thread.start()
        # 1. Return the prepared result
        return self

    # 2. Define a supporting implementation
    def _run(self) -> None:
        """Poll all replicas until stopped."""
        # 0. Repeat while the condition holds
        while not self.stop_event.is_set():
            try:
                statuses = self.client.statuses()
            except Exception:
                statuses = {}
            self.observe(statuses)
            self.stop_event.wait(self.interval)

    # 3. Define a supporting implementation
    def observe(self, statuses: Mapping[str, Optional[Dict[str, Any]]]) -> None:
        """Record leader claims and flag any two leaders in the same term."""
        # 0. Use resources within a scoped context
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

    # 4. Define a supporting implementation
    def summary(self) -> Dict[str, Any]:
        """Return sorted observations and violations for the result log."""
        # 0. Use resources within a scoped context
        with self._lock:
            return {
                "sweeps": self.sweeps,
                "leaders_by_term": {
                    str(term): sorted(leaders)
                    for term, leaders in sorted(self.leaders_by_term.items())
                },
                "violations": list(self.violations),
            }

    # 5. Define a supporting implementation
    def assert_clean(self) -> None:
        """Raise when any same-term split leadership was observed."""
        # 0. Update or initialize state
        summary = self.summary()
        # 1. Apply conditional handling
        if summary["violations"]:
            raise ValidationFailure(
                "at most one leader per term violated: "
                + "; ".join(summary["violations"])
            )

    # 6. Define a supporting implementation
    def close(self) -> None:
        """Stop the monitor thread."""
        # 0. Execute the operation
        self.stop_event.set()
        # 1. Execute the operation
        self.thread.join(timeout=5.0)


class MultihostValidator:
    """Set up one topology/profile and run all requested fault scenarios."""

    # 0. Define a supporting implementation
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
        """Describe what __init__ function does.
        """
        # 0. Update or initialize state
        self.topology = topology
        # 1. Update or initialize state
        self.profile = profile
        # 2. Update or initialize state
        self.scenarios = list(scenarios)
        # 3. Update or initialize state
        self.workdir = workdir
        # 4. Update or initialize state
        self.windows = windows
        # 5. Update or initialize state
        self.window_seconds = window_seconds
        # 6. Update or initialize state
        self.output = output
        # 7. Update or initialize state
        self.executor = CommandExecutor()
        # 8. Update or initialize typed state
        self.cluster: Optional[ClusterConfig] = None
        # 9. Update or initialize typed state
        self.client: Optional[ReplicaClient] = None
        # 10. Update or initialize typed state
        self.processes: Optional[ProcessManager] = None
        # 11. Update or initialize typed state
        self.monitor: Optional[LeaderMonitor] = None
        # 12. Update or initialize state
        self.network_ready = False
        # 13. Update or initialize state
        self._sequence = 0

    # 1. Define a supporting implementation
    def run(self) -> Dict[str, Any]:
        """Execute setup, scenarios and always clean up namespaces/processes."""
        # 0. Update or initialize state
        started = time.time()
        # 1. Update or initialize typed state
        setup_error: Optional[BaseException] = None
        # 2. Update or initialize typed state
        results: List[Dict[str, Any]] = []
        # 3. Update or initialize typed state
        monitor_summary: Dict[str, Any] = {}
        # 4. Update or initialize typed state
        current: Optional[str] = None
        # 5. Handle guarded operations and failures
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

    # 2. Define a supporting implementation
    def _setup_network(self) -> None:
        """Create the bridge, namespaces, veths and base netem rules."""
        # 0. Iterate through the items
        for argv in network_setup_commands(self.topology):
            self.executor.run(argv)
        # 1. Update or initialize state
        self.network_ready = True
        # 2. Iterate through the items
        for argv in apply_netem_commands(
            self.topology, self.profile, "base"
        ):
            self.executor.run(argv)

    # 3. Define a supporting implementation
    def _cleanup(self) -> None:
        """Stop replicas, close clients and delete namespaces/bridge."""
        # 0. Apply conditional handling
        if self.monitor is not None:
            self.monitor.close()
        # 1. Apply conditional handling
        if self.processes is not None:
            try:
                self.processes.stop_all()
            except Exception:
                pass
        # 2. Apply conditional handling
        if self.client is not None:
            try:
                self.client.close()
            except Exception:
                pass
        # 3. Apply conditional handling
        if self.network_ready:
            for argv in network_teardown_commands(self.topology):
                try:
                    self.executor.run(argv, check=False, timeout=15.0)
                except Exception:
                    pass
            self.network_ready = False

    # 4. Define a supporting implementation
    def _all_nodes(self) -> List[str]:
        """Return the five stable replica IDs."""
        # 0. Return the prepared result
        return [f"n{i}" for i in range(5)]

    # 5. Define a supporting implementation
    def _remaining(self, excluded: Iterable[str]) -> List[str]:
        """Return replica IDs not in ``excluded``."""
        # 0. Update or initialize state
        excluded_set = set(excluded)
        # 1. Return the prepared result
        return [node_id for node_id in self._all_nodes() if node_id not in excluded_set]

    # 6. Define a supporting implementation
    def _command(self, seq: int, title: Optional[str] = None) -> Dict[str, Any]:
        """Build a unique valid calendar command."""
        # 0. Update or initialize state
        token = f"01J{seq:023d}"
        # 1. Return the prepared result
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

    # 7. Define a supporting implementation
    def _next_command(self, title: Optional[str] = None) -> Dict[str, Any]:
        """Allocate the next unique command sequence number."""
        # 0. Apply an in-place state update
        self._sequence += 1
        # 1. Return the prepared result
        return self._command(self._sequence, title)

    # 8. Define a supporting implementation
    def _status_snapshot(self) -> Dict[str, Optional[Dict[str, Any]]]:
        """Read all replica statuses through the client."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Return the prepared result
        return self.client.statuses()

    # 9. Define a supporting implementation
    def _wait_for(
        self,
        predicate: Callable[[], Any],
        *,
        timeout: float,
        description: str,
        interval: float = 0.15,
    ) -> Any:
        """Poll a predicate until truthy, including diagnostics on timeout."""
        # 0. Update or initialize state
        deadline = time.monotonic() + timeout
        # 1. Update or initialize typed state
        last: Any = None
        # 2. Repeat while the condition holds
        while time.monotonic() < deadline:
            try:
                last = predicate()
            except Exception as exc:
                last = f"error: {exc!r}"
            else:
                if last:
                    return last
            time.sleep(interval)
        # 3. Update or initialize state
        debug = ""
        # 4. Apply conditional handling
        if self.processes is not None and self.client is not None:
            try:
                debug = "\n" + self.processes.debug_summary(self.client)
            except Exception:
                pass
        # 5. Report the error condition
        raise ValidationFailure(
            f"timed out after {timeout:.1f}s waiting for "
            f"{description}; last={last!r}{debug}"
        )

    # 10. Define a supporting implementation
    def _wait_healthy(self, timeout: float = 40.0) -> None:
        """Wait until every replica answers /health."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Validate the expected condition
        assert self.processes is not None

        # 2. Define a supporting implementation
        def ready() -> bool:
            """Describe what ready function does.
            """
            # 0. Iterate through the items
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
            # 1. Return the prepared result
            return True

        # 3. Execute the operation
        self._wait_for(
            ready,
            timeout=timeout,
            description="all replica /health endpoints",
            interval=0.2,
        )

    # 11. Define a supporting implementation
    def _wait_replica_healthy(
        self, node_id: str, timeout: float = 30.0
    ) -> None:
        """Wait for one replica's /health endpoint."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Validate the expected condition
        assert self.processes is not None

        # 2. Define a supporting implementation
        def ready() -> bool:
            """Describe what ready function does.
            """
            # 0. Apply conditional handling
            if not self.processes.is_running(node_id):
                return False
            # 1. Handle guarded operations and failures
            try:
                status, payload = self.client.request(
                    node_id, "GET", "/health", timeout=2.0
                )
            except Exception:
                return False
            # 2. Return the prepared result
            return status == 200 and isinstance(payload, dict)

        # 3. Execute the operation
        self._wait_for(
            ready,
            timeout=timeout,
            description=f"{node_id} /health",
            interval=0.15,
        )

    @staticmethod
    # 12. Define a supporting implementation
    def _stable_leader_in(
        statuses: Mapping[str, Optional[Dict[str, Any]]],
        node_ids: Sequence[str],
    ) -> Optional[str]:
        """Return a quorum-confirmed leader agreed by all selected nodes."""
        # 0. Update or initialize typed state
        selected: Dict[str, Dict[str, Any]] = {}
        # 1. Iterate through the items
        for node_id in node_ids:
            status = statuses.get(node_id)
            if not isinstance(status, dict):
                return None
            selected[node_id] = status
        # 2. Update or initialize state
        leaders = [
            node_id
            for node_id, status in selected.items()
            if status.get("role") == "leader"
        ]
        # 3. Apply conditional handling
        if len(leaders) != 1:
            return None
        # 4. Update or initialize state
        leader = leaders[0]
        # 5. Update or initialize state
        leader_status = selected[leader]
        # 6. Update or initialize state
        term = leader_status.get("term")
        # 7. Apply conditional handling
        if not leader_status.get("quorum_confirmed"):
            return None
        # 8. Apply conditional handling
        if not isinstance(term, int) or isinstance(term, bool):
            return None
        # 9. Iterate through the items
        for status in selected.values():
            if status.get("term") != term:
                return None
            if status.get("leader_id") != leader:
                return None
        # 10. Return the prepared result
        return leader

    # 13. Define a supporting implementation
    def _wait_stable_leader(
        self,
        node_ids: Sequence[str],
        *,
        timeout: float = DEFAULT_LEADER_TIMEOUT,
        excluded: Optional[Sequence[str]] = None,
    ) -> str:
        """Wait for one leader agreed by the selected replicas."""
        # 0. Update or initialize state
        selected = list(node_ids)
        # 1. Apply conditional handling
        if excluded:
            excluded_set = set(excluded)
            selected = [node_id for node_id in selected if node_id not in excluded_set]

        # 2. Define a supporting implementation
        def leader() -> Optional[str]:
            """Describe what leader function does.
            """
            # 0. Update or initialize state
            statuses = self._status_snapshot()
            # 1. Return the prepared result
            return self._stable_leader_in(statuses, selected)

        # 3. Return the prepared result
        return self._wait_for(
            leader,
            timeout=timeout,
            description=f"stable leader among {selected}",
            interval=0.2,
        )

    # 14. Define a supporting implementation
    def _wait_leader_change(
        self, old_leader: str, node_ids: Sequence[str], timeout: float
    ) -> str:
        """Wait until a new stable leader different from ``old_leader``."""
        # 0. Update or initialize state
        selected = list(node_ids)

        # 1. Define a supporting implementation
        def leader() -> Optional[str]:
            """Describe what leader function does.
            """
            # 0. Update or initialize state
            statuses = self._status_snapshot()
            # 1. Update or initialize state
            found = self._stable_leader_in(statuses, selected)
            # 2. Apply conditional handling
            if found is not None and found != old_leader:
                return found
            # 3. Return the prepared result
            return None

        # 2. Return the prepared result
        return self._wait_for(
            leader,
            timeout=timeout,
            description=f"new leader replacing {old_leader} among {selected}",
            interval=0.2,
        )

    # 15. Define a supporting implementation
    def _wait_applied(
        self,
        target: int,
        *,
        nodes: Optional[Sequence[str]] = None,
        timeout: float = DEFAULT_WRITE_TIMEOUT,
    ) -> None:
        """Wait until each selected replica applied at least ``target``."""
        # 0. Update or initialize state
        selected = list(nodes) if nodes is not None else self._all_nodes()

        # 1. Define a supporting implementation
        def applied() -> bool:
            """Describe what applied function does.
            """
            # 0. Update or initialize state
            statuses = self._status_snapshot()
            # 1. Iterate through the items
            for node_id in selected:
                status = statuses.get(node_id)
                if not isinstance(status, dict):
                    return False
                applied_index = status.get("last_applied", -1)
                if not isinstance(applied_index, int) or applied_index < target:
                    return False
            # 2. Return the prepared result
            return True

        # 2. Execute the operation
        self._wait_for(
            applied,
            timeout=timeout,
            description=f"applied index >= {target} on {selected}",
            interval=0.15,
        )

    # 16. Define a supporting implementation
    def _wait_fully_applied(self, timeout: float = 20.0) -> None:
        """Wait until all replicas agreed on the leader and applied its log."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes(), timeout=timeout)
        # 1. Update or initialize state
        status = self._status_snapshot().get(leader)
        # 2. Apply conditional handling
        if not isinstance(status, dict):
            raise ValidationFailure(f"leader {leader} status disappeared")
        # 3. Update or initialize state
        target = status.get("last_applied", 0)
        # 4. Apply conditional handling
        if isinstance(target, int) and target > 0:
            self._wait_applied(target, timeout=timeout)

    # 17. Define a supporting implementation
    def _propose_to(
        self,
        leader: str,
        command: Dict[str, Any],
        *,
        expect_code: int = 200,
        timeout: float = 4.0,
    ) -> Dict[str, Any]:
        """POST a command to a known leader and validate the HTTP result."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Update or initialize state
        status, payload = self.client.propose(
            leader, command, timeout=timeout
        )
        # 2. Apply conditional handling
        if status != 200 or not isinstance(payload, dict):
            raise ValidationFailure(
                f"propose on {leader} returned HTTP {status}: {payload!r}"
            )
        # 3. Apply conditional handling
        if payload.get("code") != expect_code:
            raise ValidationFailure(
                f"propose on {leader} returned code {payload.get('code')!r}: "
                f"{payload!r}"
            )
        # 4. Return the prepared result
        return payload

    # 18. Define a supporting implementation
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
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Update or initialize state
        selected = list(nodes) if nodes is not None else self._all_nodes()
        # 2. Update or initialize state
        current_leader = leader or self._wait_stable_leader(selected)
        # 3. Update or initialize state
        cmd = command or self._next_command()
        # 4. Update or initialize state
        last_error = ""
        # 5. Update or initialize state
        target = 0
        # 6. Iterate through the items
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
        # 7. Report the error condition
        raise ValidationFailure(
            f"command {cmd['msg_id']} was not committed after {retries} "
            f"attempts; last={last_error}"
        )

    # 19. Define a supporting implementation
    def _state_log_count(self, leader: str, command: Dict[str, Any]) -> int:
        """Count applied history entries matching one command's msg_id."""
        # 0. Update or initialize state
        payload = self.client.sync(leader, since=0, limit=1000)
        # 1. Update or initialize state
        entries = payload.get("entries")
        # 2. Apply conditional handling
        if not isinstance(entries, list):
            return 0
        # 3. Return the prepared result
        return sum(
            1
            for entry in entries
            if isinstance(entry, dict)
            and isinstance(entry.get("command"), dict)
            and entry["command"].get("msg_id") == command["msg_id"]
        )

    # 20. Define a supporting implementation
    def _record_metrics(self, nodes: Optional[Sequence[str]] = None) -> Dict[str, Any]:
        """Collect /metrics for selected nodes, tolerating one unreachable."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Update or initialize state
        selected = list(nodes) if nodes is not None else self._all_nodes()
        # 2. Update or initialize state
        metrics = {}
        # 3. Iterate through the items
        for node_id in selected:
            try:
                metrics[node_id] = self.client.metrics(node_id)
            except Exception as exc:
                metrics[node_id] = {"error": repr(exc)}
        # 4. Return the prepared result
        return metrics

    # 21. Define a supporting implementation
    def _assert_dropped_timeout(
        self, node_id: str
    ) -> Dict[str, Any]:
        """Require a dropped-packet probe to fail by timeout, not refusal."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Update or initialize state
        timeout = max(
            0.5,
            float(get_timeout_profile(self.profile).transport_timeout) + 0.25,
        )
        # 2. Update or initialize state
        elapsed, error = self.client.probe_dropped(node_id, timeout=timeout)
        # 3. Update or initialize state
        lowered = error.lower()
        # 4. Apply conditional handling
        if "timed out" not in lowered and "timeout" not in lowered:
            raise ValidationFailure(
                f"dropped-packet probe on {node_id} did not time out: {error}"
            )
        # 5. Apply conditional handling
        if elapsed < timeout * 0.75:
            raise ValidationFailure(
                f"dropped-packet probe on {node_id} returned too quickly: "
                f"{elapsed:.3f}s < {timeout * 0.75:.3f}s ({error})"
            )
        # 6. Return the prepared result
        return {
            "node": node_id,
            "timeout_s": timeout,
            "elapsed_s": round(elapsed, 3),
            "error": error,
        }

    # 22. Define a supporting implementation
    def _apply_netem_mode(self, mode: str) -> None:
        """Replace base/loss/high-latency qdiscs on all hosts."""
        # 0. Iterate through the items
        for argv in apply_netem_commands(self.topology, self.profile, mode):
            self.executor.run(argv)

    # 23. Define a supporting implementation
    def _reset_metrics(self) -> None:
        """Reset metrics on every reachable replica."""
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Iterate through the items
        for node_id in self._all_nodes():
            try:
                self.client.reset_metrics(node_id)
            except Exception:
                pass

    # 24. Define a supporting implementation
    def _quiet_window_check(
        self, leader: str, term: int, *, seconds: float
    ) -> Dict[str, Any]:
        """Wait one quiet window and assert leader/term and no term churn.

        A follower may briefly enter pre-vote (clearing its local view of
        ``leader_id``) without incrementing the term; that transient is
        recorded in ``leader_changes`` but only term changes fail a quiet
        window. Leader identity is also checked directly from replica status.
        """
        # 0. Validate the expected condition
        assert self.client is not None
        # 1. Execute the operation
        self._reset_metrics()
        # 2. Execute the operation
        time.sleep(seconds)
        # 3. Execute the operation
        self.monitor.assert_clean()
        # 4. Update or initialize state
        statuses = self._status_snapshot()
        # 5. Update or initialize state
        after_leader = self._stable_leader_in(statuses, self._all_nodes())
        # 6. Apply conditional handling
        if after_leader != leader:
            raise ValidationFailure(
                f"leader changed during quiet window: {leader} -> {after_leader}"
            )
        # 7. Update or initialize state
        current_term = statuses[leader].get("term")
        # 8. Apply conditional handling
        if current_term != term:
            raise ValidationFailure(
                f"term changed during quiet window: {term} -> {current_term}"
            )
        # 9. Update or initialize state
        metrics = self._record_metrics()
        # 10. Iterate through the items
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
        # 11. Return the prepared result
        return metrics

    # ---- scenarios -----------------------------------------------------

    # 25. Define a supporting implementation
    def _scenario_host_loss(self) -> Dict[str, Any]:
        """Lose the host containing the current leader and recover it."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        host = self.topology.host_for_replica(leader)
        # 2. Update or initialize state
        lost_nodes = self.topology.replicas_for_host(host)
        # 3. Update or initialize state
        remaining = self._remaining(lost_nodes)
        # 4. Validate the expected condition
        assert len(remaining) >= 3, "host loss must preserve quorum"
        # 5. Update or initialize state
        before_cmd = self._next_command("host-loss-before")
        # 6. Update or initialize state
        initial, _ = self._write_and_wait(leader, before_cmd)
        # 7. Execute the operation
        self._wait_fully_applied()
        # 8. Update or initialize state
        old_term = self._status_snapshot()[leader].get("term")
        # 9. Update or initialize state
        during_cmd = self._next_command("host-loss-during")
        # 10. Update or initialize state
        during_index = 0

        # 11. Handle guarded operations and failures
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

        # 12. Execute the operation
        self._wait_healthy(timeout=30.0)
        # 13. Update or initialize state
        final_leader = self._wait_stable_leader(self._all_nodes())
        # 14. Execute the operation
        self._wait_fully_applied()
        # 15. Execute the operation
        self._wait_applied(during_index)
        # 16. Update or initialize state
        snapshot = self.client.state(final_leader)
        # 17. Update or initialize state
        events = snapshot.get("events", {})
        # 18. Apply conditional handling
        if not isinstance(events, dict):
            raise ValidationFailure("leader state has no events map")
        # 19. Apply conditional handling
        if before_cmd["uid"] not in events or during_cmd["uid"] not in events:
            raise ValidationFailure(
                "writes before/during host loss are missing after recovery"
            )
        # 20. Apply conditional handling
        if self._state_log_count(final_leader, before_cmd) != 1:
            raise ValidationFailure("pre-failure command history count is not 1")
        # 21. Apply conditional handling
        if self._state_log_count(final_leader, during_cmd) != 1:
            raise ValidationFailure("during-loss command history count is not 1")
        # 22. Return the prepared result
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

    # 26. Define a supporting implementation
    def _scenario_two_host_loss(self) -> Dict[str, Any]:
        """Lose the leader host and one other host simultaneously."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        leader_host = self.topology.host_for_replica(leader)
        # 2. Update or initialize state
        second_host = next(
            host for host in self.topology.hosts if host != leader_host
        )
        # 3. Update or initialize state
        lost_hosts = [leader_host, second_host]
        # 4. Update or initialize state
        lost_nodes = [
            node_id
            for host in lost_hosts
            for node_id in self.topology.replicas_for_host(host)
        ]
        # 5. Update or initialize state
        remaining = self._remaining(lost_nodes)
        # 6. Apply conditional handling
        if len(remaining) < 3:
            raise ValidationFailure(
                "two-host-loss must leave at least three replicas"
            )
        # 7. Update or initialize state
        before_cmd = self._next_command("two-host-loss-before")
        # 8. Update or initialize state
        initial, _ = self._write_and_wait(leader, before_cmd)
        # 9. Execute the operation
        self._wait_fully_applied()
        # 10. Update or initialize state
        old_term = self._status_snapshot()[leader].get("term")
        # 11. Update or initialize state
        during_cmd = self._next_command("two-host-loss-during")
        # 12. Update or initialize state
        during_index = 0

        # 13. Handle guarded operations and failures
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

        # 14. Execute the operation
        self._wait_healthy(timeout=30.0)
        # 15. Update or initialize state
        final_leader = self._wait_stable_leader(self._all_nodes())
        # 16. Execute the operation
        self._wait_fully_applied()
        # 17. Execute the operation
        self._wait_applied(during_index)
        # 18. Update or initialize state
        snapshot = self.client.state(final_leader)
        # 19. Update or initialize state
        events = snapshot.get("events", {})
        # 20. Apply conditional handling
        if not isinstance(events, dict):
            raise ValidationFailure("leader state has no events map")
        # 21. Apply conditional handling
        if before_cmd["uid"] not in events or during_cmd["uid"] not in events:
            raise ValidationFailure(
                "writes before/during two-host loss are missing after recovery"
            )
        # 22. Apply conditional handling
        if self._state_log_count(final_leader, before_cmd) != 1:
            raise ValidationFailure(
                "pre-failure command history count is not 1"
            )
        # 23. Apply conditional handling
        if self._state_log_count(final_leader, during_cmd) != 1:
            raise ValidationFailure(
                "during-loss command history count is not 1"
            )
        # 24. Return the prepared result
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

    # 27. Define a supporting implementation
    def _scenario_minority_partition(self) -> Dict[str, Any]:
        """Isolate a non-leader host with iptables DROP and rejoin it."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        candidates = [
            host
            for host in self.topology.hosts
            if host != self.topology.host_for_replica(leader)
        ]
        # 2. Update or initialize state
        host = max(
            candidates,
            key=lambda candidate: len(self.topology.replicas_for_host(candidate)),
        )
        # 3. Update or initialize state
        isolated = self.topology.replicas_for_host(host)
        # 4. Update or initialize state
        remaining = self._remaining(isolated)
        # 5. Validate the expected condition
        assert len(remaining) >= 3, "minority partition must retain quorum"
        # 6. Update or initialize state
        initial, _ = self._write_and_wait(leader)
        # 7. Update or initialize state
        during = None
        # 8. Update or initialize state
        target = 0
        # 9. Update or initialize typed state
        timeout_probe: Dict[str, Any] = {}
        # 10. Handle guarded operations and failures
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
                """Describe what isolated_unreachable function does.
                """
                # 0. Update or initialize state
                statuses = self._status_snapshot()
                # 1. Return the prepared result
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

        # 11. Execute the operation
        self._wait_healthy(timeout=30.0)
        # 12. Update or initialize state
        final_leader = self._wait_stable_leader(self._all_nodes())
        # 13. Execute the operation
        self._wait_applied(target, timeout=25.0)
        # 14. Update or initialize state
        snapshot = self.client.state(final_leader)
        # 15. Apply conditional handling
        if not isinstance(snapshot.get("events"), dict):
            raise ValidationFailure("leader state has no events map")
        # 16. Apply conditional handling
        if during is not None and during.get("code") != 200:
            raise ValidationFailure(f"majority write failed: {during!r}")
        # 17. Return the prepared result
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

    # 28. Define a supporting implementation
    def _scenario_isolated_leader(self) -> Dict[str, Any]:
        """Partition the leader's host with DROP and verify rejoin."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        host = self.topology.host_for_replica(leader)
        # 2. Update or initialize state
        isolated = self.topology.replicas_for_host(host)
        # 3. Update or initialize state
        remaining = self._remaining(isolated)
        # 4. Validate the expected condition
        assert len(remaining) >= 3
        # 5. Update or initialize state
        before, _ = self._write_and_wait(leader)
        # 6. Execute the operation
        self._wait_fully_applied()
        # 7. Update or initialize state
        old_term = self._status_snapshot()[leader].get("term")
        # 8. Update or initialize state
        during = None
        # 9. Update or initialize state
        target = 0
        # 10. Update or initialize typed state
        timeout_probe: Dict[str, Any] = {}
        # 11. Handle guarded operations and failures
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

        # 12. Execute the operation
        self._wait_healthy(timeout=30.0)
        # 13. Update or initialize state
        final_leader = self._wait_stable_leader(self._all_nodes())
        # 14. Execute the operation
        self._wait_applied(target, timeout=25.0)
        # 15. Update or initialize state
        statuses = self._status_snapshot()
        # 16. Update or initialize state
        old_status = statuses.get(leader)
        # 17. Apply conditional handling
        if not isinstance(old_status, dict):
            raise ValidationFailure(f"old leader {leader} unreachable after heal")
        # 18. Apply conditional handling
        if old_status.get("role") == "leader":
            raise ValidationFailure(
                f"old isolated leader {leader} still claims leadership after heal"
            )
        # 19. Apply conditional handling
        if old_status.get("term", 0) < new_term:
            raise ValidationFailure(
                f"old leader term {old_status.get('term')} < new leader term {new_term}"
            )
        # 20. Apply conditional handling
        if before.get("code") != 200 or (during and during.get("code") != 200):
            raise ValidationFailure("write failed around isolated leader")
        # 21. Return the prepared result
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

    # 29. Define a supporting implementation
    def _scenario_packet_loss(self) -> Dict[str, Any]:
        """Run 1% packet loss on all hosts and verify stable consensus."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        term = self._status_snapshot()[leader].get("term")
        # 2. Update or initialize state
        metrics_runs = []
        # 3. Handle guarded operations and failures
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
        # 4. Return the prepared result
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

    # 30. Define a supporting implementation
    def _scenario_high_latency(self) -> Dict[str, Any]:
        """Run WAN high-latency netem and verify stable consensus."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        term = self._status_snapshot()[leader].get("term")
        # 2. Update or initialize state
        metrics_runs = []
        # 3. Handle guarded operations and failures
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
        # 4. Return the prepared result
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

    # 31. Define a supporting implementation
    def _scenario_rolling_restart(self) -> Dict[str, Any]:
        """Restart one replica at a time, followers before the leader."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        order = [node for node in self._all_nodes() if node != leader] + [leader]
        # 2. Update or initialize state
        restarted = []
        # 3. Update or initialize state
        writes = []
        # 4. Iterate through the items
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
        # 5. Return the prepared result
        return {"order": order, "restarts": restarted, "writes": writes}

    # 32. Define a supporting implementation
    def _scenario_replica_restart(self) -> Dict[str, Any]:
        """Restart one follower from its own SQLite file and verify state."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        follower = next(
            node_id for node_id in self._all_nodes() if node_id != leader
        )
        # 2. Update or initialize state
        before = self._status_snapshot().get(follower)
        # 3. Apply conditional handling
        if not isinstance(before, dict):
            raise ValidationFailure(f"{follower} status unavailable")
        # 4. Update or initialize state
        db_path = self.cluster.replicas[follower].data_dir / f"{follower}.db"
        # 5. Apply conditional handling
        if not db_path.is_file() or db_path.stat().st_size <= 0:
            raise ValidationFailure(f"missing SQLite database {db_path}")
        # 6. Update or initialize state
        size_before = db_path.stat().st_size
        # 7. Execute the operation
        self.processes.stop(follower, force=False)
        # 8. Apply conditional handling
        if not db_path.is_file():
            raise ValidationFailure(f"database disappeared on stop: {db_path}")
        # 9. Execute the operation
        self.processes.start(follower)
        # 10. Execute the operation
        self._wait_replica_healthy(follower)
        # 11. Execute the operation
        self._wait_stable_leader(self._all_nodes())
        # 12. Update or initialize state
        after = self._status_snapshot().get(follower)
        # 13. Apply conditional handling
        if not isinstance(after, dict):
            raise ValidationFailure(f"{follower} status unavailable after restart")
        # 14. Iterate through the items
        for field in ("term", "last_log_term", "last_log_index", "last_applied"):
            if after.get(field, -1) < before.get(field, 0):
                raise ValidationFailure(
                    f"{follower} {field} regressed: "
                    f"{before.get(field)} -> {after.get(field)}"
                )
        # 15. Apply conditional handling
        if not db_path.is_file() or db_path.stat().st_size <= 0:
            raise ValidationFailure(f"database not recovered at {db_path}")
        # 16. Update or initialize state
        result, target = self._write_and_wait(leader)
        # 17. Execute the operation
        self._wait_applied(target, timeout=25.0)
        # 18. Return the prepared result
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

    # 33. Define a supporting implementation
    def _scenario_empty_data_replacement(self) -> Dict[str, Any]:
        """Replace one follower with empty data dir and install a snapshot."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        follower = next(
            node_id for node_id in self._all_nodes() if node_id != leader
        )
        # 2. Update or initialize state
        initial, target0 = self._write_and_wait(leader)
        # 3. Execute the operation
        self._wait_applied(target0)
        # 4. Execute the operation
        self.processes.stop(follower, force=False)
        # Advance the leader's log and compact it while the follower is gone.
        # 5. Iterate through the items
        for _ in range(2):
            _, target = self._write_and_wait(leader, nodes=self._remaining([follower]))
        # 6. Execute the operation
        self._wait_applied(target, nodes=self._remaining([follower]))
        # 7. Update or initialize state
        snapshot = self.client.snapshot(leader)
        # 8. Update or initialize state
        snapshot_status = snapshot.get("status", {})
        # 9. Update or initialize state
        snapshot_index = snapshot_status.get("snapshot_index")
        # 10. Apply conditional handling
        if not snapshot.get("taken") or not isinstance(snapshot_index, int):
            raise ValidationFailure(f"leader snapshot failed: {snapshot!r}")
        # 11. Apply conditional handling
        if snapshot_index < target:
            raise ValidationFailure(
                f"snapshot index {snapshot_index} < target {target}"
            )
        # 12. Update or initialize state
        data_dir = self.cluster.replicas[follower].data_dir
        # 13. Apply conditional handling
        if data_dir.exists():
            shutil.rmtree(data_dir)
        # 14. Execute the operation
        data_dir.mkdir(parents=True, exist_ok=True)
        # 15. Execute the operation
        self.processes.start(follower, fresh_log=True)
        # 16. Execute the operation
        self._wait_replica_healthy(follower)
        # 17. Execute the operation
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
        # 18. Execute the operation
        self._wait_stable_leader(self._all_nodes())
        # 19. Update or initialize state
        log = self.processes.log_text(follower, tail=2000)
        # 20. Apply conditional handling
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
        # 21. Update or initialize state
        after = self._status_snapshot().get(follower)
        # 22. Update or initialize state
        final, final_target = self._write_and_wait(
            self._wait_stable_leader(self._all_nodes())
        )
        # 23. Execute the operation
        self._wait_applied(final_target)
        # 24. Return the prepared result
        return {
            "leader": leader,
            "replaced": follower,
            "initial_write": initial.get("applied_index"),
            "leader_snapshot_index": snapshot_index,
            "replacement_status": after,
            "final_write": final.get("applied_index"),
            "install_snapshot_logged": True,
        }

    # 34. Define a supporting implementation
    def _scenario_no_duplicate_writes(self) -> Dict[str, Any]:
        """Retry one command after follower recovery and verify dedupe."""
        # 0. Update or initialize state
        leader = self._wait_stable_leader(self._all_nodes())
        # 1. Update or initialize state
        command = self._next_command("dedupe-check")
        # 2. Update or initialize state
        first, first_target = self._write_and_wait(leader, command)
        # 3. Execute the operation
        self._wait_applied(first_target)
        # 4. Apply conditional handling
        if first.get("deduplicated") is not False:
            raise ValidationFailure(f"first write was deduplicated: {first!r}")

        # 5. Update or initialize state
        follower = next(
            node_id for node_id in self._all_nodes() if node_id != leader
        )
        # 6. Execute the operation
        self.processes.stop(follower, force=True)
        # 7. Execute the operation
        self.processes.start(follower)
        # 8. Execute the operation
        self._wait_replica_healthy(follower)
        # 9. Update or initialize state
        current_leader = self._wait_stable_leader(self._all_nodes())
        # 10. Execute the operation
        self._wait_applied(first_target, timeout=25.0)
        # 11. Update or initialize state
        second, second_target = self._write_and_wait(
            current_leader, command
        )
        # 12. Execute the operation
        self._wait_applied(second_target)
        # 13. Apply conditional handling
        if second.get("deduplicated") is not True:
            raise ValidationFailure(
                f"retry was not deduplicated after recovery: {second!r}"
            )
        # 14. Apply conditional handling
        if second.get("applied_index") != first.get("applied_index"):
            raise ValidationFailure(
                "deduplicated retry changed applied_index: "
                f"{first.get('applied_index')} -> {second.get('applied_index')}"
            )
        # 15. Apply conditional handling
        if second.get("result") != first.get("result"):
            raise ValidationFailure("deduplicated retry changed result")
        # 16. Update or initialize state
        count = self._state_log_count(current_leader, command)
        # 17. Apply conditional handling
        if count != 1:
            raise ValidationFailure(
                f"msg_id {command['msg_id']} appears {count} times in history"
            )
        # 18. Update or initialize state
        distinct = self._next_command("after-dedupe")
        # 19. Update or initialize state
        third, third_target = self._write_and_wait(current_leader, distinct)
        # 20. Execute the operation
        self._wait_applied(third_target)
        # 21. Apply conditional handling
        if third.get("applied_index") != first.get("applied_index") + 1:
            raise ValidationFailure(
                f"distinct command applied_index mismatch: {third!r}"
            )
        # 22. Return the prepared result
        return {
            "leader": current_leader,
            "restarted_follower": follower,
            "first": first,
            "deduplicated_retry": second,
            "history_matches": count,
            "distinct_write": third,
        }

    # 35. Define a supporting implementation
    def _scenario_one_leader_per_term(self) -> Dict[str, Any]:
        """Assert the monitor saw no same-term dual leadership."""
        # 0. Apply conditional handling
        if self.monitor is None:
            raise ValidationFailure("leader monitor did not start")
        # 1. Iterate through the items
        for _ in range(2):
            time.sleep(0.4)
            self.monitor.assert_clean()
        # 2. Update or initialize state
        summary = self.monitor.summary()
        # 3. Apply conditional handling
        if not summary["leaders_by_term"]:
            raise ValidationFailure(
                "leader monitor observed no leader terms; status polling failed"
            )
        # 4. Return the prepared result
        return summary


def parse_scenarios(raw: str, profile: str) -> List[str]:
    """Parse comma-separated scenario names, expanding ``all``."""
    # 0. Apply conditional handling
    if raw.strip().lower() in ("all", "*"):
        return list(ALL_SCENARIOS)
    # 1. Update or initialize state
    names = [part.strip() for part in raw.split(",") if part.strip()]
    # 2. Apply conditional handling
    if not names:
        raise ValueError("at least one scenario is required")
    # 3. Update or initialize state
    unknown = [name for name in names if name not in ALL_SCENARIOS]
    # 4. Apply conditional handling
    if unknown:
        raise ValueError("unknown scenario(s): " + ", ".join(unknown))
    # 5. Return the prepared result
    return names


def ensure_netns_mount() -> Optional[str]:
    """Ensure /run/netns exists and is writable; mount tmpfs when needed."""
    # 0. Update or initialize state
    path = Path("/run/netns")
    # 1. Handle guarded operations and failures
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    # 2. Apply conditional handling
    if path.is_dir() and os.access(path, os.W_OK):
        return None
    # 3. Apply conditional handling
    if not path.is_dir():
        return "/run/netns directory is missing"
    # 4. Update or initialize state
    mount_bin = shutil.which("mount")
    # 5. Apply conditional handling
    if mount_bin is None:
        return "/run/netns is not writable and mount is unavailable"
    # 6. Update or initialize state
    result = subprocess.run(
        [mount_bin, "-t", "tmpfs", "tmpfs", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    # 7. Apply conditional handling
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        return f"cannot mount tmpfs on /run/netns: {detail}"
    # 8. Return the prepared result
    return None


def check_prerequisites() -> List[str]:
    """Return human-readable reasons the current process cannot run T17."""
    # 0. Update or initialize typed state
    missing: List[str] = []
    # 1. Apply conditional handling
    if os.geteuid() != 0:
        missing.append(
            "must run as root or inside a rootless user+network namespace "
            "(unshare -Urnm)"
        )
    # 2. Iterate through the items
    for tool in ("ip", "tc", "iptables"):
        if shutil.which(tool) is None:
            missing.append(f"missing required tool: {tool}")
    # 3. Apply conditional handling
    if not missing:
        error = ensure_netns_mount()
        if error:
            missing.append(error)
    # 4. Return the prepared result
    return missing


def maybe_reexec_in_userns(argv: Sequence[str]) -> Optional[int]:
    """Re-exec in rootless user+network namespace when permitted.

    Returns None when already privileged or when re-exec is unavailable;
    callers then report a blocked prerequisite instead of pretending success.
    """
    # 0. Apply conditional handling
    if os.geteuid() == 0 or os.environ.get("SDCAL_MULTIHOST_REEXEC") == "1":
        return None
    # 1. Update or initialize state
    unshare = shutil.which("unshare")
    # 2. Apply conditional handling
    if unshare is None:
        return None
    # 3. Update or initialize state
    shell = shutil.which("sh")
    # 4. Apply conditional handling
    if shell is None:
        return None
    # 5. Update or initialize state
    script = str(Path(__file__).resolve())
    # 6. Update or initialize state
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
    # 7. Update or initialize state
    env = dict(os.environ)
    # 8. Update or initialize state
    env["SDCAL_MULTIHOST_REEXEC"] = "1"
    # 9. Update or initialize state
    result = subprocess.run(
        command,
        cwd=str(REPO_ROOT),
        env=env,
        check=False,
    )
    # 10. Return the prepared result
    return result.returncode


def write_results(result: Mapping[str, Any], output: Optional[Path], workdir: Path) -> Path:
    """Write JSON results beside the workdir or to the requested path."""
    # 0. Update or initialize state
    target = output if output is not None else workdir / "results.json"
    # 1. Execute the operation
    target.parent.mkdir(parents=True, exist_ok=True)
    # 2. Execute the operation
    target.write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    # 3. Return the prepared result
    return target


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI parser for multi-host validation."""
    # 0. Update or initialize state
    parser = argparse.ArgumentParser(
        description=(
            "Validate native SD Calendario on Linux LAN/WAN network "
            "namespaces with tc netem and iptables faults"
        )
    )
    # 1. Execute the operation
    parser.add_argument(
        "--distribution",
        choices=MULTIHOST_DISTRIBUTIONS,
        help="replica placement across hosts",
    )
    # 2. Execute the operation
    parser.add_argument(
        "--profile",
        choices=("lan", "wan"),
        help="network/timeout profile",
    )
    # 3. Execute the operation
    parser.add_argument(
        "--scenarios",
        default="all",
        help="comma-separated scenario names or 'all'",
    )
    # 4. Execute the operation
    parser.add_argument(
        "--workdir",
        default=None,
        help="directory for generated config, certs, logs and results",
    )
    # 5. Execute the operation
    parser.add_argument(
        "--output",
        default=None,
        help="optional path for results JSON (default WORKDIR/results.json)",
    )
    # 6. Execute the operation
    parser.add_argument(
        "--windows",
        type=int,
        default=DEFAULT_WINDOWS,
        help="quiet windows for packet-loss/high-latency scenarios",
    )
    # 7. Execute the operation
    parser.add_argument(
        "--window-seconds",
        type=float,
        default=DEFAULT_WINDOW_SECONDS,
        help="seconds per quiet window (T13 acceptance uses 60)",
    )
    # 8. Execute the operation
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the topology/command plan without touching namespaces",
    )
    # 9. Return the prepared result
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Parse arguments, plan or execute validation, and write results."""
    # 0. Update or initialize state
    parser = build_parser()
    # 1. Update or initialize state
    args = parser.parse_args(argv)
    # 2. Apply conditional handling
    if args.distribution is None or args.profile is None:
        if args.dry_run:
            parser.error("--dry-run requires --distribution and --profile")
        parser.error("--distribution and --profile are required")
    # 3. Apply conditional handling
    if args.windows < 1:
        parser.error("--windows must be at least 1")
    # 4. Apply conditional handling
    if args.window_seconds <= 0:
        parser.error("--window-seconds must be positive")
    # 5. Handle guarded operations and failures
    try:
        scenarios = parse_scenarios(args.scenarios, args.profile)
    except ValueError as exc:
        parser.error(str(exc))
    # 6. Update or initialize state
    topology = build_topology(args.distribution)
    # 7. Update or initialize state
    workdir = (
        Path(args.workdir).expanduser().resolve()
        if args.workdir
        else Path(tempfile.mkdtemp(prefix="sdcal-multihost-"))
    )
    # 8. Update or initialize state
    output = Path(args.output).expanduser().resolve() if args.output else None

    # 9. Apply conditional handling
    if args.dry_run:
        plan = build_plan(topology, args.profile, scenarios, workdir)
        plan["scenarios_requested"] = scenarios
        plan["windows"] = args.windows
        plan["window_seconds"] = args.window_seconds
        print(json.dumps(plan, indent=2, sort_keys=True))
        return 0

    # 10. Apply conditional handling
    if os.environ.get("SDCAL_MULTIHOST_REEXEC") != "1" and os.geteuid() != 0:
        code = maybe_reexec_in_userns(sys.argv[1:])
        if code is not None:
            return code

    # 11. Update or initialize state
    missing = check_prerequisites()
    # 12. Apply conditional handling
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

    # 13. Execute the operation
    workdir.mkdir(parents=True, exist_ok=True)
    # 14. Update or initialize state
    validator = MultihostValidator(
        topology,
        args.profile,
        scenarios,
        workdir,
        windows=args.windows,
        window_seconds=args.window_seconds,
        output=output,
    )
    # 15. Update or initialize state
    result = validator.run()
    # 16. Update or initialize state
    target = write_results(result, output, workdir)
    # 17. Execute the operation
    print(f"{result['result'].upper()}: {args.distribution} {args.profile}")
    # 18. Execute the operation
    print(f"results: {target}")
    # 19. Return the prepared result
    return 0 if result.get("result") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
