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
    if (
        not isinstance(tick_interval, (int, float))
        or isinstance(tick_interval, bool)
        or not math.isfinite(tick_interval)
        or tick_interval <= 0
    ):
        raise ValueError("raft: replica tick interval must be positive")

    return ReplicaConfig(
        replica_id=replica_id,
        peers=dict(sorted(normalized_peers.items())),
        data_dir=Path(data_dir).expanduser().resolve(),
        host=host,
        port=port,
        tick_interval=float(tick_interval),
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

    raw_port = getattr(args, "port", None)
    if raw_port is None:
        raw_port = env.get("SDCAL_REPLICA_PORT", DEFAULT_PORT)
    port = _parse_int(raw_port, "replica port")

    raw_tick = getattr(args, "tick_interval", None)
    if raw_tick is None:
        raw_tick = env.get("SDCAL_REPLICA_TICK_INTERVAL", DEFAULT_TICK_INTERVAL)
    tick_interval = _parse_float(raw_tick, "replica tick interval")

    return build_config(
        replica_id=replica_id,
        peers=peers,
        data_dir=data_dir,
        host=host,
        port=port,
        tick_interval=tick_interval,
    )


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
