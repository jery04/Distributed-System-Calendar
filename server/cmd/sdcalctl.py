"""Operator CLI for multi-host native SD Calendario deployments."""

import argparse
import shlex
from typing import Optional, Sequence

from server.native.config import load_cluster_config
from server.native.ctl import (
    CtlError,
    DEFAULT_PROBE_SAMPLES,
    DEFAULT_PROBE_TIMEOUT,
    DEFAULT_RUNTIME,
    caddy_config,
    down_host,
    docker_run_command,
    format_status,
    get_status,
    haproxy_config,
    native_replica_command,
    probe_cluster,
    rolling_restart,
    systemd_unit,
    up_host,
    validate_cluster,
)
from server.native.tls import generate_certificates


def build_parser() -> argparse.ArgumentParser:
    """Build the operator command-line parser."""
    parser = argparse.ArgumentParser(
        prog="sdcalctl",
        description="Operate a native SD Calendario cluster",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    validate = commands.add_parser(
        "validate", help="validate cluster.yaml files and placement"
    )
    validate.add_argument("--config", required=True, help="path to cluster.yaml")

    up = commands.add_parser(
        "up", help="start only replicas assigned to one host"
    )
    _add_host_runtime_options(up)
    up.add_argument(
        "--dry-run",
        action="store_true",
        help="print commands without running them",
    )

    down = commands.add_parser(
        "down", help="stop only replicas assigned to one host"
    )
    _add_host_runtime_options(down)
    down.add_argument(
        "--dry-run",
        action="store_true",
        help="print commands without running them",
    )

    status = commands.add_parser(
        "status", help="show leader, term, applied index and replica views"
    )
    status.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )

    rolling = commands.add_parser(
        "rolling-restart",
        help="restart host replicas one at a time, preserving quorum",
    )
    _add_host_runtime_options(rolling)
    rolling.add_argument(
        "--dry-run",
        action="store_true",
        help="print restart plan without running it",
    )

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

    lb = commands.add_parser(
        "load-balancer",
        help="print plain HAProxy or Caddy plumbing for the API entries",
    )
    lb.add_argument("--config", required=True, help="path to cluster.yaml")
    lb.add_argument(
        "--format",
        choices=("haproxy", "caddy"),
        default="haproxy",
        help="load-balancer configuration to print",
    )

    probe = commands.add_parser(
        "probe", help="measure replica RTT and suggest a timeout profile"
    )
    probe.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )
    probe.add_argument(
        "--samples",
        type=int,
        default=DEFAULT_PROBE_SAMPLES,
        help="number of RTT samples to take",
    )
    probe.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_PROBE_TIMEOUT,
        help="per-connection timeout in seconds",
    )

    render = commands.add_parser(
        "render",
        help="print a systemd unit or process command for one replica",
    )
    render.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )
    render.add_argument("--id", required=True, help="replica id n0..n4")
    render.add_argument(
        "--format",
        choices=("systemd", "docker-run", "native-command"),
        default="systemd",
        help="command representation to print (default: systemd)",
    )
    return parser


def _add_host_runtime_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )
    parser.add_argument(
        "--host", required=True, help="placement host name from cluster.yaml"
    )
    parser.add_argument(
        "--runtime",
        choices=("docker", "native"),
        default=DEFAULT_RUNTIME,
        help="process runtime (default: docker)",
    )


def cmd_validate(args: argparse.Namespace) -> int:
    """Validate cluster configuration and print placement warnings."""
    cluster = load_cluster_config(args.config)
    warnings = validate_cluster(cluster)
    for warning in warnings:
        print(f"warning: {warning}")
    print(
        f"valid cluster: {len(cluster.replicas)} replicas, "
        f"{len(cluster.apis)} APIs, profile={cluster.profile}"
    )
    return 0


def cmd_up(args: argparse.Namespace) -> int:
    """Start replicas assigned to one host."""
    cluster = load_cluster_config(args.config)
    lines = up_host(
        cluster,
        args.host,
        runtime=args.runtime,
        dry_run=args.dry_run,
    )
    for line in lines:
        print(line)
    return 0


def cmd_down(args: argparse.Namespace) -> int:
    """Stop replicas assigned to one host."""
    cluster = load_cluster_config(args.config)
    lines = down_host(
        cluster,
        args.host,
        runtime=args.runtime,
        dry_run=args.dry_run,
    )
    for line in lines:
        print(line)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    """Print aggregate consensus status from every replica."""
    cluster = load_cluster_config(args.config)
    print(format_status(get_status(cluster)))
    return 0


def cmd_rolling_restart(args: argparse.Namespace) -> int:
    """Restart host replicas one at a time, preserving quorum."""
    cluster = load_cluster_config(args.config)
    lines = rolling_restart(
        cluster,
        args.host,
        runtime=args.runtime,
        dry_run=args.dry_run,
    )
    for line in lines:
        print(line)
    return 0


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


def cmd_load_balancer(args: argparse.Namespace) -> int:
    """Print optional reverse-proxy plumbing for the API entries."""
    cluster = load_cluster_config(args.config)
    if args.format == "caddy":
        text = caddy_config(cluster)
    else:
        text = haproxy_config(cluster)
    print(text.rstrip())
    return 0


def cmd_probe(args: argparse.Namespace) -> int:
    """Measure RTT and print the suggested timeout profile."""
    cluster = load_cluster_config(args.config)
    result = probe_cluster(
        cluster, samples=args.samples, timeout=args.timeout
    )
    print(
        f"profile={result['profile']} samples={result['samples']} "
        f"p50_ms={result['p50_ms']:.3f} p99_ms={result['p99_ms']:.3f} "
        f"min_ms={result['min_ms']:.3f} max_ms={result['max_ms']:.3f}"
    )
    return 0


def cmd_render(args: argparse.Namespace) -> int:
    """Print one replica's unit, Docker command or native command."""
    cluster = load_cluster_config(args.config)
    if args.format == "systemd":
        print(systemd_unit(cluster, args.id).rstrip())
    elif args.format == "docker-run":
        print(shlex.join(docker_run_command(cluster, args.id)))
    else:
        print(shlex.join(native_replica_command(cluster, args.id)))
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run one operator command and return its process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "validate": cmd_validate,
        "up": cmd_up,
        "down": cmd_down,
        "status": cmd_status,
        "rolling-restart": cmd_rolling_restart,
        "gen-certs": cmd_gen_certs,
        "load-balancer": cmd_load_balancer,
        "probe": cmd_probe,
        "render": cmd_render,
    }
    handler = handlers.get(args.command)
    if handler is None:
        parser.error(f"unknown command {args.command!r}")
    try:
        return handler(args)
    except (CtlError, ValueError, OSError) as exc:
        parser.exit(1, f"error: {exc}\n")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
