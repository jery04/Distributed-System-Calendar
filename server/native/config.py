"""Configuration for one native Raft replica process."""

import json
import math
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

DEFAULT_DATA_DIR = "data/raft"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8090
DEFAULT_TICK_INTERVAL = 0.05
DEFAULT_ELECTION_TIMEOUT_LOW = 0.5
DEFAULT_ELECTION_TIMEOUT_HIGH = 1.5
DEFAULT_HEARTBEAT_INTERVAL = 0.05
DEFAULT_SNAPSHOT_THRESHOLD = 1000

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

    @property
    def db_path(self) -> Path:
        """Return the stable SQLite file for this replica."""
        return self.data_dir / f"{self.replica_id}.db"

    @property
    def lock_path(self) -> Path:
        """Return the sidecar lock that enforces one writer per database."""
        return self.data_dir / f"{self.replica_id}.db.lock"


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
    tick_interval: Any,
    election_timeout_low: Any = DEFAULT_ELECTION_TIMEOUT_LOW,
    election_timeout_high: Any = DEFAULT_ELECTION_TIMEOUT_HIGH,
    heartbeat_interval: Any = DEFAULT_HEARTBEAT_INTERVAL,
    snapshot_threshold: Any = DEFAULT_SNAPSHOT_THRESHOLD,
) -> ReplicaConfig:
    """Validate and normalize the configuration of a native replica."""
    if not isinstance(replica_id, str) or not _REPLICA_ID.fullmatch(replica_id):
        raise ValueError("raft: replica id must match n<number>")
    if not isinstance(peers, Mapping):
        raise ValueError("raft: replica peers must be a mapping")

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
    )


def config_from_args(
    args: Any,
    environ: Optional[Mapping[str, str]] = None,
) -> ReplicaConfig:
    """Build a replica configuration from CLI arguments and environment."""
    env = os.environ if environ is None else environ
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
