"""Configuration for one native Raft replica process."""

import json
import math
import os
import re
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Dict, Mapping, Optional, Tuple

import yaml

from .profiles import (
    TIMEOUT_PROFILES,
    TimeoutProfile,
    get_timeout_profile,
    validate_timeout_profile,
)

DEFAULT_DATA_DIR = "data/raft"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8090
DEFAULT_TICK_INTERVAL = 0.05
DEFAULT_ELECTION_TIMEOUT_LOW = 0.5
DEFAULT_ELECTION_TIMEOUT_HIGH = 1.5
DEFAULT_HEARTBEAT_INTERVAL = 0.05
DEFAULT_SNAPSHOT_THRESHOLD = 1000

PROFILES = tuple(TIMEOUT_PROFILES)
CLUSTER_REPLICA_IDS = tuple(f"n{index}" for index in range(5))
CLUSTER_API_COUNT = 3

ENV_ELECTION_TIMEOUT_LOW = "SDCAL_REPLICA_ELECTION_TIMEOUT_LOW"
ENV_ELECTION_TIMEOUT_HIGH = "SDCAL_REPLICA_ELECTION_TIMEOUT_HIGH"
ENV_HEARTBEAT_INTERVAL = "SDCAL_REPLICA_HEARTBEAT_INTERVAL"
ENV_SNAPSHOT_THRESHOLD = "SDCAL_REPLICA_SNAPSHOT_THRESHOLD"

_REPLICA_ID = re.compile(r"n[0-9]+")


@dataclass(frozen=True)
class ReplicaConfig:
    """Static identity and network settings for a replica process."""

    replica_id: str
    peers: Dict[str, str]
    data_dir: Path
    host: str
    port: int
    tick_interval: float
    election_timeout_low: float = DEFAULT_ELECTION_TIMEOUT_LOW
    election_timeout_high: float = DEFAULT_ELECTION_TIMEOUT_HIGH
    heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL
    snapshot_threshold: int = DEFAULT_SNAPSHOT_THRESHOLD
    transport_timeout: float = 0.1
    failure_cooldown: float = 0.5
    profile: str = "local"
    internal_token_file: Optional[Path] = None
    api_tokens_file: Optional[Path] = None
    auth_secret_file: Optional[Path] = None
    tls_ca_file: Optional[Path] = None
    tls_cert_file: Optional[Path] = None
    tls_key_file: Optional[Path] = None

    @property
    def db_path(self) -> Path:
        """Return the stable SQLite file for this replica."""
        return self.data_dir / f"{self.replica_id}.db"

    @property
    def lock_path(self) -> Path:
        """Return the sidecar lock that enforces one writer per database."""
        return self.data_dir / f"{self.replica_id}.db.lock"


@dataclass(frozen=True)
class ReplicaSpec:
    """One replica's placement, network identity and certificate paths."""

    id: str
    host: str
    bind_host: str
    bind_port: int
    advertise_url: str
    data_dir: Path
    tls_cert_file: Path
    tls_key_file: Path


@dataclass(frozen=True)
class ApiSpec:
    """One stateless API entry in the cluster configuration."""

    id: str
    host: str
    bind_host: str
    bind_port: int
    advertise_url: str
    tls_cert_file: Optional[Path] = None
    tls_key_file: Optional[Path] = None


@dataclass(frozen=True)
class ApiConfig:
    """One stateless API entry derived from ``cluster.yaml``."""

    api_id: str
    profile: str
    peers: Dict[str, str]
    host: str
    port: int
    advertise_url: str
    internal_token_file: Path
    api_tokens_file: Path
    auth_secret_file: Path
    tls_ca_file: Path
    tls_cert_file: Optional[Path] = None
    tls_key_file: Optional[Path] = None


@dataclass(frozen=True)
class ClusterConfig:
    """Validated ``cluster.yaml`` shared by local, LAN and WAN deployment."""

    profile: str
    replicas: Mapping[str, ReplicaSpec]
    apis: Mapping[str, ApiSpec]
    internal_token_file: Path
    api_tokens_file: Path
    auth_secret_file: Path
    tls_ca_file: Path
    source: Path

    def placement_violations(self) -> Tuple[str, ...]:
        """Return strict placement violations for LAN/WAN profiles.

        Logical node names must place one replica per node and the three
        stateless APIs on three distinct nodes. Multiple logical nodes may
        still share a physical computer during local tests; the local profile
        keeps its co-located development behavior.
        """
        if self.profile == "local":
            return ()
        violations = []
        counts: Dict[str, int] = {}
        for replica in self.replicas.values():
            counts[replica.host] = counts.get(replica.host, 0) + 1
        for host, count in sorted(counts.items()):
            if count != 1:
                violations.append(
                    f"raft: host {host!r} holds {count} replicas; "
                    "production placement requires one replica per node"
                )
        api_hosts = sorted({api.host for api in self.apis.values()})
        if len(api_hosts) != CLUSTER_API_COUNT:
            violations.append(
                f"raft: APIs must be placed on {CLUSTER_API_COUNT} distinct "
                f"nodes; found hosts {api_hosts!r}"
            )
        return tuple(violations)

    def placement_warnings(self) -> Tuple[str, ...]:
        """Warn when one host holds more than two of the five replicas."""
        counts: Dict[str, int] = {}
        for replica in self.replicas.values():
            counts[replica.host] = counts.get(replica.host, 0) + 1
        warnings = []
        for host, count in sorted(counts.items()):
            if count > 2:
                warnings.append(
                    f"raft: host {host!r} holds {count} replicas; "
                    "losing that host would lose quorum"
                )
        return tuple(warnings)


def parse_peers(value: str) -> Dict[str, str]:
    """Parse a JSON object that maps peer replica IDs to addresses."""
    if not isinstance(value, str):
        raise ValueError("raft: replica peers must be a JSON object")
    if not value.strip():
        return {}
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError("raft: replica peers must be valid JSON") from exc
    if not isinstance(parsed, dict):
        raise ValueError("raft: replica peers must be a JSON object")
    return {str(key): value for key, value in parsed.items()}


def build_config(
    *,
    replica_id: Any,
    peers: Mapping[str, str],
    data_dir: Any,
    host: Any,
    port: Any,
    tick_interval: Any = None,
    election_timeout_low: Any = None,
    election_timeout_high: Any = None,
    heartbeat_interval: Any = None,
    snapshot_threshold: Any = DEFAULT_SNAPSHOT_THRESHOLD,
    profile: Any = "local",
    transport_timeout: Any = None,
    failure_cooldown: Any = None,
    internal_token_file: Any = None,
    api_tokens_file: Any = None,
    auth_secret_file: Any = None,
    tls_ca_file: Any = None,
    tls_cert_file: Any = None,
    tls_key_file: Any = None,
) -> ReplicaConfig:
    """Validate and normalize the configuration of a native replica."""
    if not isinstance(replica_id, str) or not _REPLICA_ID.fullmatch(replica_id):
        raise ValueError("raft: replica id must match n<number>")
    if not isinstance(peers, Mapping):
        raise ValueError("raft: replica peers must be a mapping")
    profile_settings = get_timeout_profile(profile)
    if tick_interval is None:
        tick_interval = profile_settings.tick_interval
    if election_timeout_low is None:
        election_timeout_low = profile_settings.election_timeout_low
    if election_timeout_high is None:
        election_timeout_high = profile_settings.election_timeout_high
    if heartbeat_interval is None:
        heartbeat_interval = profile_settings.heartbeat_interval
    if transport_timeout is None:
        transport_timeout = profile_settings.transport_timeout
    if failure_cooldown is None:
        failure_cooldown = profile_settings.failure_cooldown

    normalized_peers: Dict[str, str] = {}
    for peer_id, address in peers.items():
        if peer_id == replica_id:
            continue
        if not isinstance(peer_id, str) or not _REPLICA_ID.fullmatch(peer_id):
            raise ValueError("raft: peer id must match n<number>")
        if not isinstance(address, str) or not address.strip():
            raise ValueError(f"raft: peer {peer_id} must have an address")
        normalized_peers[peer_id] = address

    if not isinstance(data_dir, (str, os.PathLike)) or not str(data_dir).strip():
        raise ValueError("raft: replica data directory is required")
    if not isinstance(host, str) or not host.strip():
        raise ValueError("raft: replica host is required")
    if (
        not isinstance(port, int)
        or isinstance(port, bool)
        or port < 1
        or port > 65535
    ):
        raise ValueError("raft: replica port must be between 1 and 65535")
    tick = _positive_float_setting(tick_interval, "replica tick interval")
    low = _positive_float_setting(
        election_timeout_low, "replica election timeout low"
    )
    high = _positive_float_setting(
        election_timeout_high, "replica election timeout high"
    )
    if high < low:
        raise ValueError(
            "raft: replica election timeout high must be >= low"
        )
    heartbeat = _positive_float_setting(
        heartbeat_interval, "replica heartbeat interval"
    )
    transport = _positive_float_setting(
        transport_timeout, "replica transport timeout"
    )
    cooldown = _non_negative_float_setting(
        failure_cooldown, "replica failure cooldown"
    )
    validate_timeout_profile(
        TimeoutProfile(
            name=profile,
            tick_interval=tick,
            heartbeat_interval=heartbeat,
            transport_timeout=transport,
            election_timeout_low=low,
            election_timeout_high=high,
            failure_cooldown=cooldown,
        )
    )
    if (
        not isinstance(snapshot_threshold, int)
        or isinstance(snapshot_threshold, bool)
        or snapshot_threshold < 1
    ):
        raise ValueError(
            "raft: replica snapshot threshold must be a positive integer"
        )

    return ReplicaConfig(
        replica_id=replica_id,
        peers=dict(sorted(normalized_peers.items())),
        data_dir=Path(data_dir).expanduser().resolve(),
        host=host,
        port=port,
        tick_interval=tick,
        election_timeout_low=low,
        election_timeout_high=high,
        heartbeat_interval=heartbeat,
        snapshot_threshold=snapshot_threshold,
        transport_timeout=transport,
        failure_cooldown=cooldown,
        profile=profile,
        internal_token_file=_optional_path(
            internal_token_file, "internal token file"
        ),
        api_tokens_file=_optional_path(api_tokens_file, "API tokens file"),
        auth_secret_file=_optional_path(auth_secret_file, "auth secret file"),
        tls_ca_file=_optional_path(tls_ca_file, "TLS CA file"),
        tls_cert_file=_optional_path(tls_cert_file, "TLS certificate file"),
        tls_key_file=_optional_path(tls_key_file, "TLS key file"),
    )


def config_from_args(
    args: Any,
    environ: Optional[Mapping[str, str]] = None,
) -> ReplicaConfig:
    """Build a replica configuration from CLI arguments and environment."""
    env = os.environ if environ is None else environ
    config_path = getattr(args, "config", None)
    if config_path:
        cluster = load_cluster_config(config_path)
        replica_id = (
            getattr(args, "replica_id", None)
            or getattr(args, "id", None)
        )
        if not replica_id:
            raise ValueError(
                "raft: replica id is required with --config (--id nX)"
            )
        return replica_config_from_cluster(cluster, replica_id)

    replica_id = getattr(args, "replica_id", None) or env.get("SDCAL_REPLICA_ID")
    if not replica_id:
        raise ValueError(
            "raft: replica id is required (--replica-id or SDCAL_REPLICA_ID)"
        )

    raw_peers = getattr(args, "peers", None)
    if raw_peers is None:
        raw_peers = env.get("SDCAL_REPLICA_PEERS", "{}")
    peers = parse_peers(raw_peers)

    data_dir = (
        getattr(args, "data_dir", None)
        or env.get("SDCAL_REPLICA_DATA_DIR")
        or DEFAULT_DATA_DIR
    )
    host = (
        getattr(args, "host", None)
        or env.get("SDCAL_REPLICA_HOST")
        or DEFAULT_HOST
    )

    raw_port = _setting(args, env, "port", "SDCAL_REPLICA_PORT", DEFAULT_PORT)
    port = _parse_int(raw_port, "replica port")

    raw_tick = _setting(
        args, env, "tick_interval", "SDCAL_REPLICA_TICK_INTERVAL",
        DEFAULT_TICK_INTERVAL,
    )
    tick_interval = _parse_float(raw_tick, "replica tick interval")

    raw_low = _setting(
        args, env, "election_timeout_low", ENV_ELECTION_TIMEOUT_LOW,
        DEFAULT_ELECTION_TIMEOUT_LOW,
    )
    election_timeout_low = _parse_float(
        raw_low, "replica election timeout low"
    )

    raw_high = _setting(
        args, env, "election_timeout_high", ENV_ELECTION_TIMEOUT_HIGH,
        DEFAULT_ELECTION_TIMEOUT_HIGH,
    )
    election_timeout_high = _parse_float(
        raw_high, "replica election timeout high"
    )

    raw_heartbeat = _setting(
        args, env, "heartbeat_interval", ENV_HEARTBEAT_INTERVAL,
        DEFAULT_HEARTBEAT_INTERVAL,
    )
    heartbeat_interval = _parse_float(
        raw_heartbeat, "replica heartbeat interval"
    )

    raw_threshold = _setting(
        args, env, "snapshot_threshold", ENV_SNAPSHOT_THRESHOLD,
        DEFAULT_SNAPSHOT_THRESHOLD,
    )
    snapshot_threshold = _parse_int(
        raw_threshold, "replica snapshot threshold"
    )

    return build_config(
        replica_id=replica_id,
        peers=peers,
        data_dir=data_dir,
        host=host,
        port=port,
        tick_interval=tick_interval,
        election_timeout_low=election_timeout_low,
        election_timeout_high=election_timeout_high,
        heartbeat_interval=heartbeat_interval,
        snapshot_threshold=snapshot_threshold,
    )


def load_cluster_config(path: Any) -> ClusterConfig:
    """Load and validate one ``cluster.yaml`` deployment configuration."""
    if not isinstance(path, (str, os.PathLike)) or not str(path).strip():
        raise ValueError("raft: cluster config path is required")
    source = Path(path).expanduser().resolve()
    try:
        raw = yaml.safe_load(source.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ValueError(f"raft: cluster config is not valid YAML: {exc}") from exc
    except OSError as exc:
        raise ValueError(f"raft: could not read cluster config {source}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError("raft: cluster config must be a YAML mapping")
    allowed = {
        "profile",
        "internal_token_file",
        "api_tokens_file",
        "auth_secret_file",
        "tls_ca_file",
        "replicas",
        "apis",
    }
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise ValueError(
            "raft: unknown cluster config field(s): " + ", ".join(unknown)
        )
    base = source.parent
    profile = raw.get("profile")
    if profile not in PROFILES:
        raise ValueError(
            "raft: cluster profile must be one of " + ", ".join(PROFILES)
        )
    internal_token_file = _config_path(
        _required(raw, "internal_token_file", "cluster"),
        base,
        "internal_token_file",
    )
    api_tokens_file = _config_path(
        _required(raw, "api_tokens_file", "cluster"),
        base,
        "api_tokens_file",
    )
    auth_secret_file = _config_path(
        _required(raw, "auth_secret_file", "cluster"),
        base,
        "auth_secret_file",
    )
    tls_ca_file = _config_path(
        _required(raw, "tls_ca_file", "cluster"),
        base,
        "tls_ca_file",
    )

    raw_replicas = _required(raw, "replicas", "cluster")
    if not isinstance(raw_replicas, list):
        raise ValueError("raft: cluster replicas must be a list")
    if len(raw_replicas) != len(CLUSTER_REPLICA_IDS):
        raise ValueError("raft: cluster must define exactly 5 replicas")
    replica_ids: set = set()
    urls: set = set()
    replicas: Dict[str, ReplicaSpec] = {}
    for index, entry in enumerate(raw_replicas):
        context = f"replica entry {index}"
        if not isinstance(entry, dict):
            raise ValueError(f"raft: {context} must be a mapping")
        _reject_unknown(
            entry,
            {
                "id",
                "host",
                "bind",
                "advertise_url",
                "data_dir",
                "tls_cert_file",
                "tls_key_file",
            },
            context,
        )
        replica_id = _required(entry, "id", context)
        if (
            not isinstance(replica_id, str)
            or not _REPLICA_ID.fullmatch(replica_id)
        ):
            raise ValueError(
                f"raft: {context} replica id must match n<number>"
            )
        if replica_id in replica_ids:
            raise ValueError(f"raft: duplicate replica id {replica_id!r}")
        replica_ids.add(replica_id)
        host = _config_host(entry, context)
        bind_host, bind_port = _parse_bind(
            _required(entry, "bind", context), context
        )
        advertise_url = _endpoint_url(
            _required(entry, "advertise_url", context), context
        )
        if advertise_url in urls:
            raise ValueError(
                f"raft: duplicate advertise_url {advertise_url!r}"
            )
        urls.add(advertise_url)
        data_dir = _config_path(
            _required(entry, "data_dir", context), base, "data_dir"
        )
        cert_file = _config_path(
            _required(entry, "tls_cert_file", context), base, "tls_cert_file"
        )
        key_file = _config_path(
            _required(entry, "tls_key_file", context), base, "tls_key_file"
        )
        replicas[replica_id] = ReplicaSpec(
            id=replica_id,
            host=host,
            bind_host=bind_host,
            bind_port=bind_port,
            advertise_url=advertise_url,
            data_dir=data_dir,
            tls_cert_file=cert_file,
            tls_key_file=key_file,
        )
    if set(replicas) != set(CLUSTER_REPLICA_IDS):
        raise ValueError("raft: cluster replicas must be n0, n1, n2, n3, n4")

    raw_apis = _required(raw, "apis", "cluster")
    if not isinstance(raw_apis, list):
        raise ValueError("raft: cluster APIs must be a list")
    if len(raw_apis) != CLUSTER_API_COUNT:
        raise ValueError("raft: cluster must define exactly 3 APIs")
    api_ids: set = set()
    apis: Dict[str, ApiSpec] = {}
    for index, entry in enumerate(raw_apis):
        context = f"API entry {index}"
        if not isinstance(entry, dict):
            raise ValueError(f"raft: {context} must be a mapping")
        _reject_unknown(
            entry,
            {
                "id",
                "host",
                "bind",
                "advertise_url",
                "tls_cert_file",
                "tls_key_file",
            },
            context,
        )
        api_id = _required(entry, "id", context)
        if not isinstance(api_id, str) or not api_id.strip():
            raise ValueError(f"raft: {context} id is required")
        if api_id in api_ids:
            raise ValueError(f"raft: duplicate API id {api_id!r}")
        api_ids.add(api_id)
        host = _config_host(entry, context)
        bind_host, bind_port = _parse_bind(
            _required(entry, "bind", context), context
        )
        advertise_url = _endpoint_url(
            _required(entry, "advertise_url", context), context
        )
        if advertise_url in urls:
            raise ValueError(
                f"raft: duplicate advertise_url {advertise_url!r}"
            )
        urls.add(advertise_url)
        cert_value = entry.get("tls_cert_file")
        key_value = entry.get("tls_key_file")
        if (cert_value is None) != (key_value is None):
            raise ValueError(
                f"raft: {context} must set both tls_cert_file and tls_key_file"
            )
        cert_file = (
            _config_path(cert_value, base, "tls_cert_file")
            if cert_value is not None
            else None
        )
        key_file = (
            _config_path(key_value, base, "tls_key_file")
            if key_value is not None
            else None
        )
        apis[api_id] = ApiSpec(
            id=api_id,
            host=host,
            bind_host=bind_host,
            bind_port=bind_port,
            advertise_url=advertise_url,
            tls_cert_file=cert_file,
            tls_key_file=key_file,
        )

    return ClusterConfig(
        profile=profile,
        replicas=MappingProxyType(replicas),
        apis=MappingProxyType(apis),
        internal_token_file=internal_token_file,
        api_tokens_file=api_tokens_file,
        auth_secret_file=auth_secret_file,
        tls_ca_file=tls_ca_file,
        source=source,
    )


def replica_config_from_cluster(
    cluster: ClusterConfig, replica_id: str
) -> ReplicaConfig:
    """Build one replica process configuration from a cluster file."""
    try:
        spec = cluster.replicas[replica_id]
    except KeyError as exc:
        raise ValueError(
            f"raft: unknown replica {replica_id!r} in cluster config"
        ) from exc
    peers = {
        other_id: other.advertise_url
        for other_id, other in cluster.replicas.items()
        if other_id != replica_id
    }
    return build_config(
        replica_id=spec.id,
        peers=peers,
        data_dir=str(spec.data_dir),
        host=spec.bind_host,
        port=spec.bind_port,
        profile=cluster.profile,
        internal_token_file=str(cluster.internal_token_file),
        api_tokens_file=str(cluster.api_tokens_file),
        auth_secret_file=str(cluster.auth_secret_file),
        tls_ca_file=str(cluster.tls_ca_file),
        tls_cert_file=str(spec.tls_cert_file),
        tls_key_file=str(spec.tls_key_file),
    )


def api_config_from_cluster(
    cluster: ClusterConfig, api_id: str
) -> ApiConfig:
    """Build one stateless API process configuration from a cluster file."""
    try:
        spec = cluster.apis[api_id]
    except KeyError as exc:
        raise ValueError(
            f"raft: unknown API {api_id!r} in cluster config"
        ) from exc
    peers = {
        replica_id: replica.advertise_url
        for replica_id, replica in sorted(cluster.replicas.items())
    }
    return ApiConfig(
        api_id=spec.id,
        profile=cluster.profile,
        peers=peers,
        host=spec.bind_host,
        port=spec.bind_port,
        advertise_url=spec.advertise_url,
        internal_token_file=cluster.internal_token_file,
        api_tokens_file=cluster.api_tokens_file,
        auth_secret_file=cluster.auth_secret_file,
        tls_ca_file=cluster.tls_ca_file,
        tls_cert_file=spec.tls_cert_file,
        tls_key_file=spec.tls_key_file,
    )


def api_config_from_args(args: Any) -> Optional[ApiConfig]:
    """Build one API configuration from CLI arguments and ``cluster.yaml``."""
    config_path = getattr(args, "config", None)
    if not config_path:
        return None
    api_id = getattr(args, "api_id", None) or getattr(args, "id", None)
    if not api_id:
        raise ValueError(
            "raft: api id is required with --config (--api-id api-1)"
        )
    return api_config_from_cluster(
        load_cluster_config(config_path), str(api_id)
    )


def _required(mapping: Mapping[str, Any], key: str, context: str) -> Any:
    """Return a required mapping field or raise a descriptive ValueError."""
    if key not in mapping or mapping[key] is None:
        raise ValueError(f"raft: {context} requires {key}")
    return mapping[key]


def _reject_unknown(
    mapping: Mapping[str, Any], allowed: set, context: str
) -> None:
    """Reject unknown fields so configuration typos fail loudly."""
    unknown = sorted(set(mapping) - allowed)
    if unknown:
        raise ValueError(
            f"raft: {context} has unknown field(s): " + ", ".join(unknown)
        )


def _config_host(entry: Mapping[str, Any], context: str) -> str:
    """Validate the logical placement host name of one entry."""
    host = _required(entry, "host", context)
    if (
        not isinstance(host, str)
        or not host.strip()
        or any(character.isspace() for character in host)
    ):
        raise ValueError(f"raft: {context} host must be a non-empty name")
    return host


def _config_path(value: Any, base: Path, field: str) -> Path:
    """Resolve a configuration path relative to the YAML file directory."""
    if not isinstance(value, (str, os.PathLike)) or not str(value).strip():
        raise ValueError(f"raft: {field} must be a non-empty path")
    candidate = Path(value).expanduser()
    if not candidate.is_absolute():
        candidate = base / candidate
    return candidate.resolve()


def _parse_bind(value: Any, context: str) -> Tuple[str, int]:
    """Parse a ``host:port`` listen address, including bracketed IPv6."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"raft: {context} bind must be host:port")
    text = value.strip()
    if text.startswith("["):
        end = text.find("]")
        if end < 0 or end + 1 >= len(text) or text[end + 1] != ":":
            raise ValueError(
                f"raft: {context} bind must be host:port (received {value!r})"
            )
        host = text[1:end]
        port_text = text[end + 2:]
    else:
        if ":" not in text:
            raise ValueError(
                f"raft: {context} bind must be host:port (received {value!r})"
            )
        host, port_text = text.rsplit(":", 1)
    if not host.strip() or any(character.isspace() for character in host):
        raise ValueError(f"raft: {context} bind host is invalid")
    if not port_text.isdigit():
        raise ValueError(f"raft: {context} bind port must be an integer")
    port = int(port_text)
    if port < 1 or port > 65535:
        raise ValueError(
            f"raft: {context} bind port must be between 1 and 65535"
        )
    return host, port


def _endpoint_url(value: Any, context: str) -> str:
    """Validate a base http(s) URL and remove a trailing slash."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"raft: {context} advertise_url is required")
    text = value.strip()
    parsed = urllib.parse.urlsplit(text)
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(
            f"raft: {context} advertise_url has an invalid port"
        ) from exc
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            f"raft: {context} advertise_url must be an http(s) URL"
        )
    if (
        parsed.hostname is None
        or parsed.username is not None
        or parsed.password is not None
    ):
        raise ValueError(
            f"raft: {context} advertise_url must have a valid host"
        )
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError(
            f"raft: {context} advertise_url must not contain a path, "
            "query or fragment"
        )
    if port is not None and (port < 1 or port > 65535):
        raise ValueError(
            f"raft: {context} advertise_url has an invalid port"
        )
    return text.rstrip("/")


def _optional_path(value: Any, field: str) -> Optional[Path]:
    """Normalize an optional path setting to an absolute Path."""
    if value is None:
        return None
    if not isinstance(value, (str, os.PathLike)) or not str(value).strip():
        raise ValueError(f"raft: {field} must be a non-empty path")
    return Path(value).expanduser().resolve()


def _setting(
    args: Any,
    env: Mapping[str, str],
    attribute: str,
    env_name: str,
    default: Any,
) -> Any:
    """Read one CLI value, falling back to the environment and default."""
    value = getattr(args, attribute, None)
    if value is None:
        value = env.get(env_name, default)
    return value


def _positive_float_setting(value: Any, field: str) -> float:
    """Validate a finite positive float setting."""
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f"raft: {field} must be positive")
    return float(value)


def _non_negative_float_setting(value: Any, field: str) -> float:
    """Validate a finite non-negative float setting."""
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not math.isfinite(value)
        or value < 0
    ):
        raise ValueError(f"raft: {field} must not be negative")
    return float(value)


def _parse_int(value: Any, field: str) -> int:
    """Parse a strict integer setting."""
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be an integer") from exc


def _parse_float(value: Any, field: str) -> float:
    """Parse a strict floating-point setting."""
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
