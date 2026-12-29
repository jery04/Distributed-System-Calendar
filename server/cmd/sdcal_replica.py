"""Run one native Raft replica process."""

import argparse  # Imports argparse for implementation support
import os  # Imports os for implementation support
import ssl  # Imports ssl for implementation support
from typing import Any  # Imports Any from typing for implementation support

import uvicorn  # Imports uvicorn for implementation support

from server.native.auth import (  # Imports ENV_INTERNAL_TOKEN, InternalAuth, resolve_internal_auth from server.native.auth for implementation support
    ENV_INTERNAL_TOKEN,
    InternalAuth,
    resolve_internal_auth,
)
from server.native.config import ReplicaConfig, config_from_args  # Imports ReplicaConfig, config_from_args from server.native.config for implementation support
from server.native.lock import DatabaseLock, DatabaseLockError  # Imports DatabaseLock, DatabaseLockError from server.native.lock for implementation support
from server.native.replica import ReplicaRuntime, build_replica, create_replica_app  # Imports ReplicaRuntime, build_replica, create_replica_app from server.native.replica for implementation support
from server.native.tls import create_server_ssl_context  # Imports create_server_ssl_context from server.native.tls for implementation support

# Bound graceful shutdown so idle keep-alive clients cannot block restarts.
GRACEFUL_SHUTDOWN_TIMEOUT = 5


def build_parser() -> argparse.ArgumentParser:
    """Create the CLI parser for a native replica process."""
    # 0. Update or initialize state
    parser = argparse.ArgumentParser(description="SD Calendario native replica")
    # 1. Execute the operation
    parser.add_argument(
        "--config",
        default=None,
        help="path to cluster.yaml shared by replicas and APIs",
    )
    # 2. Execute the operation
    parser.add_argument(
        "--replica-id",
        "--id",
        dest="replica_id",
        default=None,
        help="stable replica id n0..n4 (or SDCAL_REPLICA_ID)",
    )
    # 3. Execute the operation
    parser.add_argument(
        "--peers",
        default=None,
        help="JSON object mapping peer replica ids to addresses",
    )
    # 4. Execute the operation
    parser.add_argument(
        "--data-dir",
        default=None,
        help="directory holding n*.db files (or SDCAL_REPLICA_DATA_DIR)",
    )
    # 5. Execute the operation
    parser.add_argument(
        "--host",
        default=None,
        help="listen address (or SDCAL_REPLICA_HOST)",
    )
    # 6. Execute the operation
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="listen port (or SDCAL_REPLICA_PORT)",
    )
    # 7. Execute the operation
    parser.add_argument(
        "--tick-interval",
        type=float,
        default=None,
        help="seconds between Raft ticks (or SDCAL_REPLICA_TICK_INTERVAL)",
    )
    # 8. Execute the operation
    parser.add_argument(
        "--election-timeout-low",
        type=float,
        default=None,
        help="minimum election timeout in seconds",
    )
    # 9. Execute the operation
    parser.add_argument(
        "--election-timeout-high",
        type=float,
        default=None,
        help="maximum election timeout in seconds",
    )
    # 10. Execute the operation
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=None,
        help="seconds between leader heartbeats",
    )
    # 11. Execute the operation
    parser.add_argument(
        "--snapshot-threshold",
        type=int,
        default=None,
        help="applied entries between automatic snapshots",
    )
    # 12. Return the prepared result
    return parser


def main() -> None:
    """Parse configuration, take the DB lock and serve the replica."""
    # 0. Update or initialize state
    parser = build_parser()
    # 1. Update or initialize state
    args = parser.parse_args()
    # 2. Handle guarded operations and failures
    try:
        config = config_from_args(args)
        internal_auth = _resolve_auth(config)
        tls_options = _tls_options(config)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))

    # 3. Update or initialize state
    lock = DatabaseLock(config.lock_path)
    # 4. Handle guarded operations and failures
    try:
        lock.acquire()
    except DatabaseLockError as exc:
        parser.exit(2, f"error: {exc}\n")

    # 5. Update or initialize state
    runtime = None
    # 6. Handle guarded operations and failures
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
    # 0. Update or initialize state
    token_file = config.internal_token_file
    # 1. Apply conditional handling
    if token_file is not None and not os.environ.get(ENV_INTERNAL_TOKEN):
        token = token_file.read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError(
                f"raft: internal token file is empty: {token_file}"
            )
        return InternalAuth(token=token)
    # 2. Return the prepared result
    return resolve_internal_auth()


def _tls_options(config: ReplicaConfig) -> dict:
    """Return uvicorn mTLS options when the replica has TLS paths."""
    # 0. Update or initialize state
    values = (
        config.tls_ca_file,
        config.tls_cert_file,
        config.tls_key_file,
    )
    # 1. Apply conditional handling
    if not any(value is not None for value in values):
        return {}
    # 2. Apply conditional handling
    if not all(value is not None for value in values):
        raise ValueError(
            "raft: replica TLS requires CA, certificate and key"
        )
    # Validate the files and certificate chain before taking the DB lock.
    # 3. Execute the operation
    create_server_ssl_context(
        config.tls_ca_file,
        config.tls_cert_file,
        config.tls_key_file,
    )
    # 4. Return the prepared result
    return {
        "ssl_certfile": str(config.tls_cert_file),
        "ssl_keyfile": str(config.tls_key_file),
        "ssl_ca_certs": str(config.tls_ca_file),
        "ssl_cert_reqs": ssl.CERT_REQUIRED,
    }


if __name__ == "__main__":
    main()
