"""Starts the calendar API, connects to Ray, and initializes the Raft cluster."""
import argparse
import os
import queue
import threading
import time
from pathlib import Path

import uvicorn

from server.ray_app.logging_config import get_logger
from server.ray_app.raft_placement import PLACEMENT_MODES, alive_node_count


def connect_ray(address, attempts: int = 2) -> None:
    """Connect to the Ray cluster, retrying transient client-server races."""
    import ray

    logger = get_logger("raft.startup")
    try:
        timeout_s = float(os.getenv("RAY_CLIENT_TIMEOUT_S", "30"))
    except ValueError:
        timeout_s = 30.0
    last_error = None
    for attempt in range(1, attempts + 1):
        try:
            result = queue.Queue(maxsize=1)

            def initialize() -> None:
                """Connect the local Ray client to the configured cluster."""
                try:
                    ray.init(address=address, ignore_reinit_error=True)
                    result.put(None)
                except BaseException as exc:
                    result.put(exc)

            thread = threading.Thread(target=initialize, daemon=True)
            thread.start()
            outcome = result.get(timeout=timeout_s)
            if isinstance(outcome, BaseException):
                raise outcome
            return
        except Exception as exc:
            last_error = exc
            logger.warning(
                "ray connection failed attempt=%d/%d reason=%r",
                attempt,
                attempts,
                exc,
            )
            if attempt == attempts:
                break
            try:
                if ray.is_initialized():
                    ray.shutdown()
            except Exception:
                pass
            time.sleep(min(attempt, 2))
    try:
        if ray.is_initialized():
            ray.shutdown()
    except Exception:
        pass
    raise RuntimeError("ray: could not connect to the cluster") from last_error


def _scan_existing_raft_db_indices(data_dir: str) -> dict[str, tuple[int, int]]:
    """Scan existing raft db indices."""
    import json
    import sqlite3

    databases = {}
    for path in Path(data_dir).glob("n*.db"):
        uri = f"{path.resolve().as_uri()}?mode=ro"
        with sqlite3.connect(uri, uri=True, timeout=5) as connection:
            meta = {
                row[0]: json.loads(row[1])
                for row in connection.execute("SELECT key, value FROM meta")
            }
            last_log_index = connection.execute(
                "SELECT COALESCE(MAX(idx), 0) FROM log"
            ).fetchone()[0]
        databases[path.stem] = (
            max(int(meta.get("snapshot_index", 0)), int(last_log_index)),
            int(meta.get("current_term", 0)),
        )
    return databases


def _wait_for_nodes(count: int, logger, timeout: float = 60.0) -> bool:
    """Wait until the Ray cluster has enough alive nodes to place the replicas."""
    deadline = time.monotonic() + timeout
    alive = 0
    while time.monotonic() < deadline:
        try:
            alive = alive_node_count()
            if alive >= count:
                return True
        except Exception as exc:
            logger.warning(
                "transient Ray node lookup failed while waiting reason=%r",
                exc,
            )
        time.sleep(0.5)
    try:
        alive = alive_node_count()
    except Exception as exc:
        logger.warning(
            "transient Ray node lookup failed while reporting timeout reason=%r",
            exc,
        )
    logger.warning(
        "timed out waiting for Ray nodes alive=%d expected=%d",
        alive,
        count,
    )
    return False


def _recover_strict_placements(node_ids, namespace, timeout: float = 2.0):
    """Recover known targets from live replicas or their detached supervisor."""
    import ray

    from server.ray_app.raft_placement import PlacementError
    from server.ray_app.raft_supervisor import DEFAULT_SUPERVISOR_NAME
    from server.ray_app.raft_transport import actor_name

    placements = {}
    try:
        supervisor = ray.get_actor(DEFAULT_SUPERVISOR_NAME, namespace=namespace)
        known = ray.get(supervisor.placements.remote(), timeout=timeout)
        placements.update(
            {
                node_id: target
                for node_id, target in known.items()
                if node_id in node_ids and target
            }
        )
    except Exception:
        pass

    for node_id in node_ids:
        if node_id in placements:
            continue
        try:
            actor = ray.get_actor(actor_name(node_id), namespace=namespace)
            status = ray.get(actor.status.remote(), timeout=timeout)
        except Exception:
            continue
        target = status.get("placement_key")
        if not target and status.get("ray_node_id"):
            target = f"node:{status['ray_node_id']}"
        if target:
            placements[node_id] = str(target)

    missing = sorted(set(node_ids) - set(placements))
    if missing:
        raise PlacementError(
            "raft: strict placement cannot safely recover targets for "
            + ", ".join(missing)
        )
    if len(set(placements.values())) != len(node_ids):
        raise PlacementError(
            "raft: recovered strict placements are not distinct"
        )
    return placements


def start_raft_cluster(
    replicas: int,
    data_dir: str,
    namespace: str,
    placement_mode: str = "auto",
) -> None:
    """Start (or attach to) the Raft replicas and wire them into the API."""
    import ray

    from server.ray_app.api import set_cluster
    from server.ray_app.logging_config import get_logger
    from server.ray_app.raft_actor import start_raft_cluster as start_replicas
    from server.ray_app.raft_cluster import RaftCluster
    from server.ray_app.raft_placement import (
        PlacementError,
        head_placement_key,
        plan_node_placement,
        stable_worker_resources,
    )
    from server.ray_app.raft_supervisor import start_supervisor
    from server.ray_app.raft_ticker import start_tickers

    node_ids = [f"n{index}" for index in range(replicas)]
    base = Path(data_dir).expanduser().resolve()
    db_paths = {
        node_id: str(base / f"{node_id}.db") for node_id in node_ids
    }
    logger = get_logger("raft.placement")
    try:
        if placement_mode == "strict" and replicas > 1:
            if not _wait_for_nodes(replicas, logger):
                raise PlacementError(
                    "raft: strict placement timed out waiting for alive nodes"
                )
        node_info = ray.nodes()
        node_assignments = plan_node_placement(
            node_ids, placement_mode, node_info
        )
        if (
            placement_mode == "strict"
            and node_assignments
            and all(
                target.startswith("resource:")
                for target in node_assignments.values()
            )
        ):
            resources = stable_worker_resources(node_info)
            if resources:
                scan = ray.remote(num_cpus=0)(_scan_existing_raft_db_indices)
                scan_results = ray.get(
                    [
                        scan.options(resources={resource: 0.001}).remote(data_dir)
                        for resource in resources
                    ],
                    timeout=30.0,
                )
                candidates = []
                for resource, databases in zip(resources, scan_results):
                    for replica_id, score in databases.items():
                        if replica_id in node_ids:
                            candidates.append(
                                (score, replica_id, f"resource:{resource}")
                            )
                candidates.sort(
                    key=lambda item: (
                        -item[0][0],
                        -item[0][1],
                        item[1],
                        item[2],
                    )
                )
                existing_placements = {}
                used_targets = set()
                for _, replica_id, target in candidates:
                    if (
                        replica_id not in existing_placements
                        and target not in used_targets
                    ):
                        existing_placements[replica_id] = target
                        used_targets.add(target)
                if existing_placements:
                    node_assignments = plan_node_placement(
                        node_ids,
                        placement_mode,
                        node_info,
                        existing_placements=existing_placements,
                    )
    except PlacementError as exc:
        if placement_mode != "strict":
            raise
        logger.warning(
            "strict placement planning unavailable; recovering existing "
            "targets reason=%s",
            exc,
        )
        node_assignments = _recover_strict_placements(node_ids, namespace)

    if node_assignments:
        logger.info(
            "strict replica placement planned replicas=%d assignments=%s",
            replicas,
            node_assignments,
        )
    elif placement_mode == "auto" and replicas > 1:
        logger.warning(
            "not enough Ray nodes for strict placement; "
            "using default placement replicas=%d",
            replicas,
        )
    else:
        logger.info(
            "default replica placement selected replicas=%d mode=%s",
            replicas,
            placement_mode,
        )

    actors = start_replicas(
        node_ids,
        db_paths,
        namespace=namespace,
        node_assignments=node_assignments,
    )
    start_tickers(
        actors,
        namespace=namespace,
        node_assignments=node_assignments,
    )
    start_supervisor(
        node_ids,
        db_paths,
        namespace=namespace,
        node_assignments=node_assignments,
        supervisor_node_id=head_placement_key(),
        strict_placement=placement_mode == "strict",
    )
    set_cluster(RaftCluster(node_ids, namespace=namespace))


ENV_RAFT_PEERS = "SDCAL_RAFT_PEERS"
DEFAULT_RUNTIME = "ray"
RUNTIMES = ("ray", "native")


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for the API process."""
    parser = argparse.ArgumentParser(description="SD Calendario API server")
    parser.add_argument(
        "--runtime",
        choices=RUNTIMES,
        default=DEFAULT_RUNTIME,
        help="Raft runtime: ray actors (default) or native HTTP replicas",
    )
    parser.add_argument("--ray-address", default=None)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--no-ray",
        "--embedded",
        dest="no_ray",
        action="store_true",
        help="single-node/dev mode: no Ray and no Raft cluster",
    )
    parser.add_argument(
        "--raft-replicas",
        type=int,
        default=5,
        help="number of Raft replicas (0 disables the Raft cluster)",
    )
    parser.add_argument(
        "--raft-data-dir",
        default="data/raft",
        help="directory that holds one SQLite database per replica",
    )
    parser.add_argument(
        "--raft-namespace",
        default="sdcal",
        help="Ray namespace that holds the Raft actors",
    )
    parser.add_argument(
        "--raft-placement",
        choices=PLACEMENT_MODES,
        default="auto",
        help="replica placement: strict one-per-node, auto, or off",
    )
    parser.add_argument(
        "--raft-peers",
        default=None,
        help=(
            "JSON map of replica id to base URL for --runtime=native "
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
            "raft: --raft-peers or SDCAL_RAFT_PEERS is required with "
            "--runtime=native"
        )
    peers = parse_peers(str(raw))
    if not peers:
        raise ValueError(
            "raft: --raft-peers or SDCAL_RAFT_PEERS must list replicas"
        )
    return NativeRaftCluster(peers)


def main() -> None:
    """Parse command-line options and start the API with Ray or native Raft."""
    ray_monitor = None
    native_cluster = None
    parser = build_parser()
    args = parser.parse_args()

    if args.no_ray and args.runtime == "native":
        parser.error(
            "--no-ray/--embedded cannot be combined with --runtime=native"
        )

    if args.runtime == "native":
        from server.ray_app.api import set_cluster

        if args.raft_replicas > 0:
            try:
                native_cluster = native_cluster_from_args(args)
            except ValueError as exc:
                parser.error(str(exc))
            set_cluster(native_cluster)
        else:
            set_cluster(None)
    elif not args.no_ray:
        connect_ray(args.ray_address)
        if args.raft_replicas > 0:
            start_raft_cluster(
                args.raft_replicas,
                args.raft_data_dir,
                args.raft_namespace,
                args.raft_placement,
            )
        import ray

        from server.ray_app.ray_monitor import RayConnectionMonitor

        def reattach_raft_cluster() -> None:
            """Reattach raft cluster."""
            from server.ray_app.api import reset_coordinator

            reset_coordinator()
            if args.raft_replicas > 0:
                start_raft_cluster(
                    args.raft_replicas,
                    args.raft_data_dir,
                    args.raft_namespace,
                    args.raft_placement,
                )

        ray_monitor = RayConnectionMonitor(
            ray,
            args.ray_address,
            connect_ray,
            reattach_raft_cluster,
        )
        ray_monitor.start()

    from server.ray_app.api import app

    try:
        uvicorn.run(app, host=args.host, port=args.port)
    finally:
        if ray_monitor is not None:
            ray_monitor.stop()
        if native_cluster is not None:
            native_cluster.close()


if __name__ == "__main__":
    main()
