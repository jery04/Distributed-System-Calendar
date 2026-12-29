"""Operator CLI for multi-host native SD Calendario deployments."""

import argparse  # Imports argparse for implementation support
import shlex  # Imports shlex for implementation support
from typing import Optional, Sequence  # Imports Optional, Sequence from typing for implementation support

from server.native.config import load_cluster_config  # Imports load_cluster_config from server.native.config for implementation support
from server.native.ctl import (  # Imports CtlError, DEFAULT_PROBE_SAMPLES, DEFAULT_PROBE_TIMEOUT, DEFAULT_RUNTIME, caddy_config, down_host, docker_run_command, format_status, get_status, haproxy_config, native_replica_command, probe_cluster, rolling_restart, systemd_unit, up_host, validate_cluster from server.native.ctl for implementation support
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
from server.native.tls import generate_certificates  # Imports generate_certificates from server.native.tls for implementation support


def build_parser() -> argparse.ArgumentParser:
    """Build the operator command-line parser."""
    # 0. Update or initialize state
    parser = argparse.ArgumentParser(
        prog="sdcalctl",
        description="Operate a native SD Calendario cluster",
    )
    # 1. Update or initialize state
    commands = parser.add_subparsers(dest="command", required=True)

    # 2. Update or initialize state
    validate = commands.add_parser(
        "validate", help="validate cluster.yaml files and placement"
    )
    # 3. Execute the operation
    validate.add_argument("--config", required=True, help="path to cluster.yaml")

    # 4. Update or initialize state
    up = commands.add_parser(
        "up", help="start only replicas assigned to one host"
    )
    # 5. Execute the operation
    _add_host_runtime_options(up)
    # 6. Execute the operation
    up.add_argument(
        "--dry-run",
        action="store_true",
        help="print commands without running them",
    )

    # 7. Update or initialize state
    down = commands.add_parser(
        "down", help="stop only replicas assigned to one host"
    )
    # 8. Execute the operation
    _add_host_runtime_options(down)
    # 9. Execute the operation
    down.add_argument(
        "--dry-run",
        action="store_true",
        help="print commands without running them",
    )

    # 10. Update or initialize state
    status = commands.add_parser(
        "status", help="show leader, term, applied index and replica views"
    )
    # 11. Execute the operation
    status.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )

    # 12. Update or initialize state
    rolling = commands.add_parser(
        "rolling-restart",
        help="restart host replicas one at a time, preserving quorum",
    )
    # 13. Execute the operation
    _add_host_runtime_options(rolling)
    # 14. Execute the operation
    rolling.add_argument(
        "--dry-run",
        action="store_true",
        help="print restart plan without running it",
    )

    # 15. Update or initialize state
    gen_certs = commands.add_parser(
        "gen-certs",
        help="generate the project CA and certificates from cluster.yaml",
    )
    # 16. Execute the operation
    gen_certs.add_argument(
        "--config",
        required=True,
        help="path to cluster.yaml",
    )
    # 17. Execute the operation
    gen_certs.add_argument(
        "--force",
        action="store_true",
        help="overwrite existing certificate files",
    )

    # 18. Update or initialize state
    lb = commands.add_parser(
        "load-balancer",
        help="print plain HAProxy or Caddy plumbing for the API entries",
    )
    # 19. Execute the operation
    lb.add_argument("--config", required=True, help="path to cluster.yaml")
    # 20. Execute the operation
    lb.add_argument(
        "--format",
        choices=("haproxy", "caddy"),
        default="haproxy",
        help="load-balancer configuration to print",
    )

    # 21. Update or initialize state
    probe = commands.add_parser(
        "probe", help="measure replica RTT and suggest a timeout profile"
    )
    # 22. Execute the operation
    probe.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )
    # 23. Execute the operation
    probe.add_argument(
        "--samples",
        type=int,
        default=DEFAULT_PROBE_SAMPLES,
        help="number of RTT samples to take",
    )
    # 24. Execute the operation
    probe.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_PROBE_TIMEOUT,
        help="per-connection timeout in seconds",
    )

    # 25. Update or initialize state
    render = commands.add_parser(
        "render",
        help="print a systemd unit or process command for one replica",
    )
    # 26. Execute the operation
    render.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )
    # 27. Execute the operation
    render.add_argument("--id", required=True, help="replica id n0..n4")
    # 28. Execute the operation
    render.add_argument(
        "--format",
        choices=("systemd", "docker-run", "native-command"),
        default="systemd",
        help="command representation to print (default: systemd)",
    )
    # 29. Return the prepared result
    return parser


def _add_host_runtime_options(parser: argparse.ArgumentParser) -> None:
    """Describe what _add_host_runtime_options function does.
    """
    # 0. Execute the operation
    parser.add_argument(
        "--config", required=True, help="path to cluster.yaml"
    )
    # 1. Execute the operation
    parser.add_argument(
        "--host", required=True, help="placement host name from cluster.yaml"
    )
    # 2. Execute the operation
    parser.add_argument(
        "--runtime",
        choices=("docker", "native"),
        default=DEFAULT_RUNTIME,
        help="process runtime (default: docker)",
    )


def cmd_validate(args: argparse.Namespace) -> int:
    """Validate cluster configuration and print placement warnings."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Update or initialize state
    warnings = validate_cluster(cluster)
    # 2. Iterate through the items
    for warning in warnings:
        print(f"warning: {warning}")
    # 3. Execute the operation
    print(
        f"valid cluster: {len(cluster.replicas)} replicas, "
        f"{len(cluster.apis)} APIs, profile={cluster.profile}"
    )
    # 4. Return the prepared result
    return 0


def cmd_up(args: argparse.Namespace) -> int:
    """Start replicas assigned to one host."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Update or initialize state
    lines = up_host(
        cluster,
        args.host,
        runtime=args.runtime,
        dry_run=args.dry_run,
    )
    # 2. Iterate through the items
    for line in lines:
        print(line)
    # 3. Return the prepared result
    return 0


def cmd_down(args: argparse.Namespace) -> int:
    """Stop replicas assigned to one host."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Update or initialize state
    lines = down_host(
        cluster,
        args.host,
        runtime=args.runtime,
        dry_run=args.dry_run,
    )
    # 2. Iterate through the items
    for line in lines:
        print(line)
    # 3. Return the prepared result
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    """Print aggregate consensus status from every replica."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Execute the operation
    print(format_status(get_status(cluster)))
    # 2. Return the prepared result
    return 0


def cmd_rolling_restart(args: argparse.Namespace) -> int:
    """Restart host replicas one at a time, preserving quorum."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Update or initialize state
    lines = rolling_restart(
        cluster,
        args.host,
        runtime=args.runtime,
        dry_run=args.dry_run,
    )
    # 2. Iterate through the items
    for line in lines:
        print(line)
    # 3. Return the prepared result
    return 0


def cmd_gen_certs(args: argparse.Namespace) -> int:
    """Generate certificate material and print only file paths."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Update or initialize state
    bundle = generate_certificates(cluster, overwrite=args.force)
    # 2. Execute the operation
    print(f"generated CA certificate: {bundle.ca_cert_file}")
    # 3. Execute the operation
    print(f"generated CA key: {bundle.ca_key_file}")
    # 4. Iterate through the items
    for replica_id, (cert_file, key_file) in (
        bundle.replica_certificates.items()
    ):
        print(f"generated replica {replica_id} certificate: {cert_file}")
        print(f"generated replica {replica_id} key: {key_file}")
    # 5. Iterate through the items
    for api_id, (cert_file, key_file) in bundle.api_certificates.items():
        print(f"generated API {api_id} certificate: {cert_file}")
        print(f"generated API {api_id} key: {key_file}")
    # 6. Return the prepared result
    return 0


def cmd_load_balancer(args: argparse.Namespace) -> int:
    """Print optional reverse-proxy plumbing for the API entries."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Apply conditional handling
    if args.format == "caddy":
        text = caddy_config(cluster)
    else:
        text = haproxy_config(cluster)
    # 2. Execute the operation
    print(text.rstrip())
    # 3. Return the prepared result
    return 0


def cmd_probe(args: argparse.Namespace) -> int:
    """Measure RTT and print the suggested timeout profile."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Update or initialize state
    result = probe_cluster(
        cluster, samples=args.samples, timeout=args.timeout
    )
    # 2. Execute the operation
    print(
        f"profile={result['profile']} samples={result['samples']} "
        f"p50_ms={result['p50_ms']:.3f} p99_ms={result['p99_ms']:.3f} "
        f"min_ms={result['min_ms']:.3f} max_ms={result['max_ms']:.3f}"
    )
    # 3. Return the prepared result
    return 0


def cmd_render(args: argparse.Namespace) -> int:
    """Print one replica's unit, Docker command or native command."""
    # 0. Update or initialize state
    cluster = load_cluster_config(args.config)
    # 1. Apply conditional handling
    if args.format == "systemd":
        print(systemd_unit(cluster, args.id).rstrip())
    elif args.format == "docker-run":
        print(shlex.join(docker_run_command(cluster, args.id)))
    else:
        print(shlex.join(native_replica_command(cluster, args.id)))
    # 2. Return the prepared result
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run one operator command and return its process exit code."""
    # 0. Update or initialize state
    parser = build_parser()
    # 1. Update or initialize state
    args = parser.parse_args(argv)
    # 2. Update or initialize state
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
    # 3. Update or initialize state
    handler = handlers.get(args.command)
    # 4. Apply conditional handling
    if handler is None:
        parser.error(f"unknown command {args.command!r}")
    # 5. Handle guarded operations and failures
    try:
        return handler(args)
    except (CtlError, ValueError, OSError) as exc:
        parser.exit(1, f"error: {exc}\n")
    # 6. Return the prepared result
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
