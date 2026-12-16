"""Starts the calendar API over the native HTTP Raft cluster."""

import argparse
import os

import uvicorn

ENV_RAFT_PEERS = "SDCAL_RAFT_PEERS"
DEFAULT_RUNTIME = "native"
RUNTIMES = ("native",)


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for the API process."""
    parser = argparse.ArgumentParser(description="SD Calendario API server")
    parser.add_argument(
        "--runtime",
        choices=RUNTIMES,
        default=DEFAULT_RUNTIME,
        help="Raft runtime: native HTTP replicas (default)",
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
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


def native_cluster_from_args(args: argparse.Namespace):
    """Build the native HTTP cluster facade from CLI arguments or the environment."""
    from server.native.cluster import NativeRaftCluster
    from server.native.config import parse_peers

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


def main() -> None:
    """Parse command-line options and start the API over native Raft."""
    native_cluster = None
    parser = build_parser()
    args = parser.parse_args()

    from server.ray_app.api import set_cluster

    if args.no_ray or args.raft_replicas <= 0:
        set_cluster(None)
    else:
        try:
            native_cluster = native_cluster_from_args(args)
        except ValueError as exc:
            parser.error(str(exc))
        set_cluster(native_cluster)

    from server.ray_app.api import app

    try:
        uvicorn.run(app, host=args.host, port=args.port)
    finally:
        if native_cluster is not None:
            native_cluster.close()


if __name__ == "__main__":
    main()
