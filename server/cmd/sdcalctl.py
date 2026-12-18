"""Operator CLI for multi-host native SD Calendario deployments."""

import argparse
from typing import Optional, Sequence

from server.native.config import load_cluster_config
from server.native.tls import generate_certificates


def build_parser() -> argparse.ArgumentParser:
    """Build the operator command-line parser."""
    parser = argparse.ArgumentParser(
        prog="sdcalctl",
        description="Operate a native SD Calendario cluster",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    gen_certs = commands.add_parser(
        "gen-certs",
        help="generate the project CA and certificates from cluster.yaml",
    )
    gen_certs.add_argument(
        "--config",
        required=True,
        help="path to cluster.yaml",
    )
    gen_certs.add_argument(
        "--force",
        action="store_true",
        help="overwrite existing certificate files",
    )
    return parser


def cmd_gen_certs(args: argparse.Namespace) -> int:
    """Generate certificate material and print only file paths."""
    cluster = load_cluster_config(args.config)
    bundle = generate_certificates(cluster, overwrite=args.force)
    print(f"generated CA certificate: {bundle.ca_cert_file}")
    print(f"generated CA key: {bundle.ca_key_file}")
    for replica_id, (cert_file, key_file) in (
        bundle.replica_certificates.items()
    ):
        print(f"generated replica {replica_id} certificate: {cert_file}")
        print(f"generated replica {replica_id} key: {key_file}")
    for api_id, (cert_file, key_file) in bundle.api_certificates.items():
        print(f"generated API {api_id} certificate: {cert_file}")
        print(f"generated API {api_id} key: {key_file}")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run one operator command and return its process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "gen-certs":
            return cmd_gen_certs(args)
    except (ValueError, OSError) as exc:
        parser.exit(1, f"error: {exc}\n")
    parser.error(f"unknown command {args.command!r}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
