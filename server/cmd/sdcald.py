"""Starts the calendar API over the native HTTP Raft cluster."""

import argparse
import ipaddress
import json
import os
import ssl
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Sequence

import uvicorn

from server.ray_app import auth as api_auth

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
    parser = argparse.ArgumentParser(description="SD Calendario API server")
    parser.add_argument(
        "--runtime",
        choices=RUNTIMES,
        default=DEFAULT_RUNTIME,
        help="Raft runtime: native HTTP replicas (default)",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="path to cluster.yaml shared by replicas and APIs",
    )
    parser.add_argument(
        "--api-id",
        "--id",
        dest="api_id",
        default=None,
        help="API entry id api-1..api-3 (required with --config)",
    )
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument(
        "--no-ray",
        "--embedded",
        dest="no_ray",
        action="store_true",
        help="single-node/dev mode without a Raft cluster",
    )
    parser.add_argument(
        "--raft-replicas",
        type=int,
        default=5,
        help="number of Raft replicas (0 disables the Raft cluster)",
    )
    parser.add_argument(
        "--raft-peers",
        default=None,
        help=(
            "JSON map of replica id to base URL for the native runtime "
            f"(default: {ENV_RAFT_PEERS})"
        ),
    )
    return parser


def native_cluster_from_args(
    args: argparse.Namespace,
    api_config: Optional[Any] = None,
) -> Any:
    """Build the native HTTP cluster facade from CLI arguments or the env."""
    from server.native.cluster import NativeRaftCluster
    from server.native.config import api_config_from_args, parse_peers

    if api_config is None and getattr(args, "config", None):
        api_config = api_config_from_args(args)
    if api_config is not None:
        return _cluster_from_api_config(api_config)
    raw = args.raft_peers
    if raw is None:
        raw = os.environ.get(ENV_RAFT_PEERS)
    if raw is None or not str(raw).strip():
        raise ValueError(
            "raft: --raft-peers or SDCAL_RAFT_PEERS is required by the "
            "native runtime"
        )
    peers = parse_peers(str(raw))
    if not peers:
        raise ValueError(
            "raft: --raft-peers or SDCAL_RAFT_PEERS must list replicas"
        )
    return NativeRaftCluster(peers)


def _cluster_from_api_config(config: Any) -> Any:
    """Build the cluster facade for one API entry in ``cluster.yaml``."""
    from server.native.cluster import NativeRaftCluster

    token = _read_secret(config.internal_token_file, "internal token file")
    tls_options = _cluster_tls_kwargs(config)
    return NativeRaftCluster(
        config.peers,
        internal_token=token,
        **tls_options,
    )


def _cluster_tls_kwargs(config: Any) -> Dict[str, str]:
    """Return mTLS client options for API-to-replica calls."""
    cert_file = config.tls_cert_file
    key_file = config.tls_key_file
    https_peers = any(
        str(url).startswith("https://")
        for url in config.peers.values()
    )
    if cert_file is None and key_file is None:
        if https_peers:
            raise ValueError(
                f"raft: API {config.api_id} requires tls_cert_file and "
                "tls_key_file for HTTPS replicas"
            )
        return {}
    if cert_file is None or key_file is None:
        raise ValueError(
            f"raft: API {config.api_id} must set both tls_cert_file "
            "and tls_key_file"
        )
    for path, kind in (
        (config.tls_ca_file, "CA certificate"),
        (cert_file, f"API {config.api_id} certificate"),
        (key_file, f"API {config.api_id} private key"),
    ):
        if not Path(path).is_file():
            raise ValueError(f"raft: missing {kind}: {path}")
    from server.native.tls import create_client_ssl_context

    create_client_ssl_context(
        config.tls_ca_file, cert_file, key_file
    )
    return {
        "ca_file": str(config.tls_ca_file),
        "cert_file": str(cert_file),
        "key_file": str(key_file),
    }


def _server_tls_kwargs(config: Any) -> Dict[str, Any]:
    """Return public uvicorn TLS options when the API has a certificate."""
    if config.tls_cert_file is None and config.tls_key_file is None:
        return {}
    return {
        "ssl_certfile": str(config.tls_cert_file),
        "ssl_keyfile": str(config.tls_key_file),
        "ssl_ca_certs": str(config.tls_ca_file),
        "ssl_cert_reqs": ssl.CERT_NONE,
    }


def _api_environment(config: Any) -> Dict[str, str]:
    """Read API secrets from the files named by ``cluster.yaml``."""
    auth_secret = _read_secret(config.auth_secret_file, "auth secret file")
    if len(auth_secret.encode("utf-8")) < 32:
        raise ValueError(
            "auth: SDCAL_AUTH_SECRET must be at least 32 bytes"
        )
    internal_token = _read_secret(
        config.internal_token_file, "internal token file"
    )
    try:
        raw_tokens = Path(config.api_tokens_file).read_text(
            encoding="utf-8"
        )
    except OSError as exc:
        raise ValueError(
            f"raft: cannot read API tokens file "
            f"{config.api_tokens_file}: {exc}"
        ) from exc
    try:
        parsed_tokens = json.loads(raw_tokens)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"raft: invalid API tokens file "
            f"{config.api_tokens_file}: {exc}"
        ) from exc
    if not isinstance(parsed_tokens, dict) or not parsed_tokens:
        raise ValueError(
            "raft: API tokens file must contain a non-empty JSON object: "
            f"{config.api_tokens_file}"
        )
    return {
        ENV_AUTH_SECRET: auth_secret,
        ENV_INTERNAL_TOKEN: internal_token,
        ENV_API_TOKENS: json.dumps(parsed_tokens, sort_keys=True),
    }


def _read_secret(path: Any, kind: str) -> str:
    """Read and trim one non-empty secret file."""
    try:
        value = Path(path).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(f"raft: cannot read {kind} {path}: {exc}") from exc
    if not value:
        raise ValueError(f"raft: {kind} is empty: {path}")
    return value


def _is_loopback_host(host: Optional[str]) -> bool:
    """Return whether a bind address only accepts local loopback clients."""
    if not isinstance(host, str):
        return False
    candidate = host.strip().strip("[]").lower()
    if candidate == "localhost":
        return True
    try:
        return ipaddress.ip_address(candidate).is_loopback
    except ValueError:
        return False


def _validate_public_listener(
    host: Optional[str], *, has_tls: bool, environ: Mapping[str, str]
) -> None:
    """Refuse plain HTTP on non-loopback public listeners unless opted in."""
    if has_tls:
        return
    opt_in = str(environ.get(ENV_ALLOW_INSECURE_HTTP, "")).strip().lower()
    if opt_in in ("1", "true", "yes", "on"):
        return
    if _is_loopback_host(host):
        return
    raise ValueError(
        "auth: refusing plain HTTP on non-loopback host "
        f"{host!r}; bind to loopback, configure API TLS, or set "
        f"{ENV_ALLOW_INSECURE_HTTP}=1 explicitly for local deployment"
    )


def main(argv: Optional[Sequence[str]] = None) -> None:
    """Parse command-line options and start the API over native Raft."""
    native_cluster = None
    parser = build_parser()
    args = parser.parse_args(argv)

    from server.ray_app.api import set_cluster

    api_config = None
    env_updates: Dict[str, str] = {}
    server_tls: Dict[str, Any] = {}
    try:
        from server.native.config import api_config_from_args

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

    if args.no_ray or args.raft_replicas <= 0:
        set_cluster(None)
    else:
        try:
            native_cluster = native_cluster_from_args(args, api_config)
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
        set_cluster(native_cluster)

    from server.ray_app.api import app

    runtime_secrets = False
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
