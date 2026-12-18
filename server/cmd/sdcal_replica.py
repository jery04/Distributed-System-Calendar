"""Run one native Raft replica process."""

import argparse
import os
from typing import Any

import uvicorn

from server.native.auth import (
    ENV_INTERNAL_TOKEN,
    InternalAuth,
    resolve_internal_auth,
)
from server.native.config import config_from_args
from server.native.lock import DatabaseLock, DatabaseLockError
from server.native.replica import ReplicaRuntime, build_replica, create_replica_app


def build_parser() -> argparse.ArgumentParser:
    """Create the CLI parser for a native replica process."""
    parser = argparse.ArgumentParser(description="SD Calendario native replica")
    parser.add_argument(
        "--config",
        default=None,
        help="path to cluster.yaml shared by replicas and APIs",
    )
    parser.add_argument(
        "--replica-id",
        "--id",
        dest="replica_id",
        default=None,
        help="stable replica id n0..n4 (or SDCAL_REPLICA_ID)",
    )
    parser.add_argument(
        "--peers",
        default=None,
        help="JSON object mapping peer replica ids to addresses",
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        help="directory holding n*.db files (or SDCAL_REPLICA_DATA_DIR)",
    )
    parser.add_argument(
        "--host",
        default=None,
        help="listen address (or SDCAL_REPLICA_HOST)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="listen port (or SDCAL_REPLICA_PORT)",
    )
    parser.add_argument(
        "--tick-interval",
        type=float,
        default=None,
        help="seconds between Raft ticks (or SDCAL_REPLICA_TICK_INTERVAL)",
    )
    parser.add_argument(
        "--election-timeout-low",
        type=float,
        default=None,
        help="minimum election timeout in seconds",
    )
    parser.add_argument(
        "--election-timeout-high",
        type=float,
        default=None,
        help="maximum election timeout in seconds",
    )
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=None,
        help="seconds between leader heartbeats",
    )
    parser.add_argument(
        "--snapshot-threshold",
        type=int,
        default=None,
        help="applied entries between automatic snapshots",
    )
    return parser


def main() -> None:
    """Parse configuration, take the DB lock and serve the replica."""
    parser = build_parser()
    args = parser.parse_args()
    try:
        config = config_from_args(args)
        internal_auth = _resolve_auth(config)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))

    lock = DatabaseLock(config.lock_path)
    try:
        lock.acquire()
    except DatabaseLockError as exc:
        parser.exit(2, f"error: {exc}\n")

    runtime = None
    try:
        replica = build_replica(config)
        runtime = ReplicaRuntime(
            replica,
            replica_id=config.replica_id,
            tick_interval=config.tick_interval,
        )
        uvicorn.run(
            create_replica_app(runtime, internal_auth=internal_auth),
            host=config.host,
            port=config.port,
        )
    finally:
        if runtime is not None:
            runtime.close()
        lock.release()


def _resolve_auth(config: Any) -> InternalAuth:
    """Resolve the internal token from cluster config or the environment."""
    token_file = config.internal_token_file
    if token_file is not None and not os.environ.get(ENV_INTERNAL_TOKEN):
        token = token_file.read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError(
                f"raft: internal token file is empty: {token_file}"
            )
        return InternalAuth(token=token)
    return resolve_internal_auth()


if __name__ == "__main__":
    main()
