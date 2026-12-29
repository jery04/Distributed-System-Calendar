"""Starts the calendar API over the native HTTP Raft cluster."""

import argparse  # Imports argparse for implementation support
import ipaddress  # Imports ipaddress for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import ssl  # Imports ssl for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Any, Dict, Mapping, Optional, Sequence  # Imports Any, Dict, Mapping, Optional, Sequence from typing for implementation support

import uvicorn  # Imports uvicorn for implementation support

from server.ray_app import auth as api_auth  # Imports auth from server.ray_app for implementation support

ENV_RAFT_PEERS = "SDCAL_RAFT_PEERS"
ENV_AUTH_SECRET = "SDCAL_AUTH_SECRET"
ENV_API_TOKENS = "SDCAL_API_TOKENS"
ENV_INTERNAL_TOKEN = "SDCAL_INTERNAL_TOKEN"
ENV_ALLOW_INSECURE_HTTP = "SDCAL_ALLOW_INSECURE_HTTP"
DEFAULT_RUNTIME = "native"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8080
RUNTIMES = ("native",)
# Bound graceful shutdown so idle keep-alive clients cannot block restarts.
GRACEFUL_SHUTDOWN_TIMEOUT = 5


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for the API process."""
    # 0. Update or initialize state
    parser = argparse.ArgumentParser(description="SD Calendario API server")
    # 1. Execute the operation
    parser.add_argument(
        "--runtime",
        choices=RUNTIMES,
        default=DEFAULT_RUNTIME,
        help="Raft runtime: native HTTP replicas (default)",
    )
    # 2. Execute the operation
    parser.add_argument(
        "--config",
        default=None,
        help="path to cluster.yaml shared by replicas and APIs",
    )
    # 3. Execute the operation
    parser.add_argument(
        "--api-id",
        "--id",
        dest="api_id",
        default=None,
        help="API entry id api-1..api-3 (required with --config)",
    )
    # 4. Execute the operation
    parser.add_argument("--host", default=None)
    # 5. Execute the operation
    parser.add_argument("--port", type=int, default=None)
    # 6. Execute the operation
    parser.add_argument(
        "--no-ray",
        "--embedded",
        dest="no_ray",
        action="store_true",
        help="single-node/dev mode without a Raft cluster",
    )
    # 7. Execute the operation
    parser.add_argument(
        "--raft-replicas",
        type=int,
        default=5,
        help="number of Raft replicas (0 disables the Raft cluster)",
    )
    # 8. Execute the operation
    parser.add_argument(
        "--raft-peers",
        default=None,
        help=(
            "JSON map of replica id to base URL for the native runtime "
            f"(default: {ENV_RAFT_PEERS})"
        ),
    )
    # 9. Return the prepared result
    return parser


def native_cluster_from_args(
    args: argparse.Namespace,
    api_config: Optional[Any] = None,
) -> Any:
    """Build the native HTTP cluster facade from CLI arguments or the env."""
    # 0. Load required implementation dependencies
    from server.native.cluster import NativeRaftCluster  # Imports NativeRaftCluster from server.native.cluster for implementation support
    # 1. Load required implementation dependencies
    from server.native.config import api_config_from_args, parse_peers  # Imports api_config_from_args, parse_peers from server.native.config for implementation support

    # 2. Apply conditional handling
    if api_config is None and getattr(args, "config", None):
        api_config = api_config_from_args(args)
    # 3. Apply conditional handling
    if api_config is not None:
        return _cluster_from_api_config(api_config)
    # 4. Update or initialize state
    raw = args.raft_peers
    # 5. Apply conditional handling
    if raw is None:
        raw = os.environ.get(ENV_RAFT_PEERS)
    # 6. Apply conditional handling
    if raw is None or not str(raw).strip():
        raise ValueError(
            "raft: --raft-peers or SDCAL_RAFT_PEERS is required by the "
            "native runtime"
        )
    # 7. Update or initialize state
    peers = parse_peers(str(raw))
    # 8. Apply conditional handling
    if not peers:
        raise ValueError(
            "raft: --raft-peers or SDCAL_RAFT_PEERS must list replicas"
        )
    # 9. Return the prepared result
    return NativeRaftCluster(peers)


def _cluster_from_api_config(config: Any) -> Any:
    """Build the cluster facade for one API entry in ``cluster.yaml``."""
    # 0. Load required implementation dependencies
    from server.native.cluster import NativeRaftCluster  # Imports NativeRaftCluster from server.native.cluster for implementation support

    # 1. Update or initialize state
    token = _read_secret(config.internal_token_file, "internal token file")
    # 2. Update or initialize state
    tls_options = _cluster_tls_kwargs(config)
    # 3. Return the prepared result
    return NativeRaftCluster(
        config.peers,
        internal_token=token,
        **tls_options,
    )


def _cluster_tls_kwargs(config: Any) -> Dict[str, str]:
    """Return mTLS client options for API-to-replica calls."""
    # 0. Update or initialize state
    cert_file = config.tls_cert_file
    # 1. Update or initialize state
    key_file = config.tls_key_file
    # 2. Update or initialize state
    https_peers = any(
        str(url).startswith("https://")
        for url in config.peers.values()
    )
    # 3. Apply conditional handling
    if cert_file is None and key_file is None:
        if https_peers:
            raise ValueError(
                f"raft: API {config.api_id} requires tls_cert_file and "
                "tls_key_file for HTTPS replicas"
            )
        return {}
    # 4. Apply conditional handling
    if cert_file is None or key_file is None:
        raise ValueError(
            f"raft: API {config.api_id} must set both tls_cert_file "
            "and tls_key_file"
        )
    # 5. Iterate through the items
    for path, kind in (
        (config.tls_ca_file, "CA certificate"),
        (cert_file, f"API {config.api_id} certificate"),
        (key_file, f"API {config.api_id} private key"),
    ):
        if not Path(path).is_file():
            raise ValueError(f"raft: missing {kind}: {path}")
    # 6. Load required implementation dependencies
    from server.native.tls import create_client_ssl_context  # Imports create_client_ssl_context from server.native.tls for implementation support

    # 7. Execute the operation
    create_client_ssl_context(
        config.tls_ca_file, cert_file, key_file
    )
    # 8. Return the prepared result
    return {
        "ca_file": str(config.tls_ca_file),
        "cert_file": str(cert_file),
        "key_file": str(key_file),
    }


def _server_tls_kwargs(config: Any) -> Dict[str, Any]:
    """Return public uvicorn TLS options when the API has a certificate."""
    # 0. Apply conditional handling
    if config.tls_cert_file is None and config.tls_key_file is None:
        return {}
    # 1. Return the prepared result
    return {
        "ssl_certfile": str(config.tls_cert_file),
        "ssl_keyfile": str(config.tls_key_file),
        "ssl_ca_certs": str(config.tls_ca_file),
        "ssl_cert_reqs": ssl.CERT_NONE,
    }


def _api_environment(config: Any) -> Dict[str, str]:
    """Read API secrets from the files named by ``cluster.yaml``."""
    # 0. Update or initialize state
    auth_secret = _read_secret(config.auth_secret_file, "auth secret file")
    # 1. Apply conditional handling
    if len(auth_secret.encode("utf-8")) < 32:
        raise ValueError(
            "auth: SDCAL_AUTH_SECRET must be at least 32 bytes"
        )
    # 2. Update or initialize state
    internal_token = _read_secret(
        config.internal_token_file, "internal token file"
    )
    # 3. Handle guarded operations and failures
    try:
        raw_tokens = Path(config.api_tokens_file).read_text(
            encoding="utf-8"
        )
    except OSError as exc:
        raise ValueError(
            f"raft: cannot read API tokens file "
            f"{config.api_tokens_file}: {exc}"
        ) from exc
    # 4. Handle guarded operations and failures
    try:
        parsed_tokens = json.loads(raw_tokens)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"raft: invalid API tokens file "
            f"{config.api_tokens_file}: {exc}"
        ) from exc
    # 5. Apply conditional handling
    if not isinstance(parsed_tokens, dict) or not parsed_tokens:
        raise ValueError(
            "raft: API tokens file must contain a non-empty JSON object: "
            f"{config.api_tokens_file}"
        )
    # 6. Return the prepared result
    return {
        ENV_AUTH_SECRET: auth_secret,
        ENV_INTERNAL_TOKEN: internal_token,
        ENV_API_TOKENS: json.dumps(parsed_tokens, sort_keys=True),
    }


def _read_secret(path: Any, kind: str) -> str:
    """Read and trim one non-empty secret file."""
    # 0. Handle guarded operations and failures
    try:
        value = Path(path).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(f"raft: cannot read {kind} {path}: {exc}") from exc
    # 1. Apply conditional handling
    if not value:
        raise ValueError(f"raft: {kind} is empty: {path}")
    # 2. Return the prepared result
    return value


def _is_loopback_host(host: Optional[str]) -> bool:
    """Return whether a bind address only accepts local loopback clients."""
    # 0. Apply conditional handling
    if not isinstance(host, str):
        return False
    # 1. Update or initialize state
    candidate = host.strip().strip("[]").lower()
    # 2. Apply conditional handling
    if candidate == "localhost":
        return True
    # 3. Handle guarded operations and failures
    try:
        return ipaddress.ip_address(candidate).is_loopback
    except ValueError:
        return False


def _validate_public_listener(
    host: Optional[str], *, has_tls: bool, environ: Mapping[str, str]
) -> None:
    """Refuse plain HTTP on non-loopback public listeners unless opted in."""
    # 0. Apply conditional handling
    if has_tls:
        return
    # 1. Update or initialize state
    opt_in = str(environ.get(ENV_ALLOW_INSECURE_HTTP, "")).strip().lower()
    # 2. Apply conditional handling
    if opt_in in ("1", "true", "yes", "on"):
        return
    # 3. Apply conditional handling
    if _is_loopback_host(host):
        return
    # 4. Report the error condition
    raise ValueError(
        "auth: refusing plain HTTP on non-loopback host "
        f"{host!r}; bind to loopback, configure API TLS, or set "
        f"{ENV_ALLOW_INSECURE_HTTP}=1 explicitly for local deployment"
    )


def main(argv: Optional[Sequence[str]] = None) -> None:
    """Parse command-line options and start the API over native Raft."""
    # 0. Update or initialize state
    native_cluster = None
    # 1. Update or initialize state
    parser = build_parser()
    # 2. Update or initialize state
    args = parser.parse_args(argv)

    # 3. Load required implementation dependencies
    from server.ray_app.api import set_cluster  # Imports set_cluster from server.ray_app.api for implementation support

    # 4. Update or initialize state
    api_config = None
    # 5. Update or initialize typed state
    env_updates: Dict[str, str] = {}
    # 6. Update or initialize typed state
    server_tls: Dict[str, Any] = {}
    # 7. Handle guarded operations and failures
    try:
        from server.native.config import api_config_from_args  # Imports api_config_from_args from server.native.config for implementation support

        api_config = api_config_from_args(args)
        if api_config is not None:
            # Validate every secret/TLS input before attaching a cluster.
            env_updates = _api_environment(api_config)
            _cluster_tls_kwargs(api_config)
            server_tls = _server_tls_kwargs(api_config)
            host = args.host or api_config.host
            port = args.port if args.port is not None else api_config.port
        else:
            host = args.host or DEFAULT_HOST
            port = args.port if args.port is not None else DEFAULT_PORT
        _validate_public_listener(
            host, has_tls=bool(server_tls), environ=os.environ
        )
    except (ValueError, OSError) as exc:
        parser.error(str(exc))

    # 8. Apply conditional handling
    if args.no_ray or args.raft_replicas <= 0:
        set_cluster(None)
    else:
        try:
            native_cluster = native_cluster_from_args(args, api_config)
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
        set_cluster(native_cluster)

    # 9. Load required implementation dependencies
    from server.ray_app.api import app  # Imports app from server.ray_app.api for implementation support

    # 10. Update or initialize state
    runtime_secrets = False
    # 11. Handle guarded operations and failures
    try:
        if env_updates:
            api_auth.configure_runtime_secrets(
                auth_secret=env_updates.get(ENV_AUTH_SECRET),
                api_tokens=env_updates.get(ENV_API_TOKENS),
            )
            runtime_secrets = True
        uvicorn.run(
            app,
            host=host,
            port=port,
            timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_TIMEOUT,
            **server_tls,
        )
    finally:
        if runtime_secrets:
            api_auth.clear_runtime_secrets()
        if native_cluster is not None:
            native_cluster.close()


if __name__ == "__main__":
    main()
