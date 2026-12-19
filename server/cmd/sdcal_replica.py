"""Run one native Raft replica process."""

import argparse
import os
import ssl
from typing import Any

import uvicorn

from server.native.auth import (
    ENV_INTERNAL_TOKEN,
    InternalAuth,
    resolve_internal_auth,
)
from server.native.config import ReplicaConfig, config_from_args
from server.native.lock import DatabaseLock, DatabaseLockError
from server.native.replica import ReplicaRuntime, build_replica, create_replica_app
from server.native.tls import create_server_ssl_context

# Bound graceful shutdown so idle keep-alive clients cannot block restarts.
GRACEFUL_SHUTDOWN_TIMEOUT = 5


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
        tls_options = _tls_options(config)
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
            timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_TIMEOUT,
            **tls_options,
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


def _tls_options(config: ReplicaConfig) -> dict:
    """Return uvicorn mTLS options when the replica has TLS paths."""
    values = (
        config.tls_ca_file,
        config.tls_cert_file,
        config.tls_key_file,
    )
    if not any(value is not None for value in values):
        return {}
    if not all(value is not None for value in values):
        raise ValueError(
            "raft: replica TLS requires CA, certificate and key"
        )
    # Validate the files and certificate chain before taking the DB lock.
    create_server_ssl_context(
        config.tls_ca_file,
        config.tls_cert_file,
        config.tls_key_file,
    )
    return {
        "ssl_certfile": str(config.tls_cert_file),
        "ssl_keyfile": str(config.tls_key_file),
        "ssl_ca_certs": str(config.tls_ca_file),
        "ssl_cert_reqs": ssl.CERT_REQUIRED,
    }


if __name__ == "__main__":
    main()
