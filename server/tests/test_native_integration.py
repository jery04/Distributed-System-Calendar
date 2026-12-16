"""Multi-process integration tests for the native Raft runtime (no Ray)."""

import itertools
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import httpx
import pytest

from server.native.auth import INTERNAL_TOKEN_HEADER
from server.native.cluster import NativeRaftCluster

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SIZE = 5
DEFAULT_TICK_INTERVAL = 0.05
DEFAULT_ELECTION_TIMEOUT = (0.5, 1.5)
DEFAULT_HEARTBEAT_INTERVAL = 0.05
DEFAULT_TRANSPORT_TIMEOUT = 0.1
DEFAULT_TRANSPORT_COOLDOWN = 0.5
DEFAULT_INTERNAL_TOKEN = "test-native-cluster-internal-token"


def free_port(used: Optional[set] = None) -> int:
    """Return an unused localhost TCP port."""
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        if used is None or port not in used:
            if used is not None:
                used.add(port)
            return port


def request_command(index: int, title: str = "Evento") -> Dict[str, Any]:
    """Build a valid calendar command with a unique sender/msg pair."""
    token = f"01J000000000000000000000{index:02d}"
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": token,
        "type": "REQUEST",
        "uid": f"alice:{token}",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"title": title},
    }


def record_metrics(scenario: str, payload: Dict[str, Any]) -> None:
    """Append one metrics record to the optional JSONL measurement file."""
    path = os.environ.get("SDCAL_T5_METRICS")
    if not path:
        return
    record = {"scenario": scenario, "recorded_at": time.time(), **payload}
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True) + "\n")


class NativeCluster:
    """Launch and control real native replica processes on localhost."""

    def __init__(
        self,
        data_dir: Path,
        size: int = DEFAULT_SIZE,
        snapshot_threshold: int = 1000,
        tick_interval: float = DEFAULT_TICK_INTERVAL,
        election_timeout: tuple = DEFAULT_ELECTION_TIMEOUT,
        heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL,
        transport_timeout: float = DEFAULT_TRANSPORT_TIMEOUT,
        transport_cooldown: float = DEFAULT_TRANSPORT_COOLDOWN,
        internal_token: str = DEFAULT_INTERNAL_TOKEN,
    ) -> None:
        """Reserve one port per replica and prepare the shared settings."""
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.size = size
        self.ids = [f"n{index}" for index in range(size)]
        used: set = set()
        self.ports = {node_id: free_port(used) for node_id in self.ids}
        self.peers = {
            node_id: f"http://127.0.0.1:{self.ports[node_id]}"
            for node_id in self.ids
        }
        self.snapshot_threshold = snapshot_threshold
        self.tick_interval = tick_interval
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.transport_timeout = transport_timeout
        self.transport_cooldown = transport_cooldown
        self.internal_token = internal_token
        self.processes: Dict[str, subprocess.Popen] = {}
        self.log_files: Dict[str, Any] = {}
        self.suspended: set = set()
        self.client = httpx.Client(
            timeout=httpx.Timeout(15.0, connect=2.0),
            headers={INTERNAL_TOKEN_HEADER: internal_token},
        )

    def __enter__(self) -> "NativeCluster":
        """Start every replica when entering a context."""
        return self.start()

    def __exit__(self, *exc_info) -> None:
        """Stop every replica when leaving a context."""
        self.stop()

    def start(self, node_ids: Optional[Iterable[str]] = None) -> "NativeCluster":
        """Start the requested replicas (all by default) and wait for health."""
        started = list(node_ids) if node_ids is not None else list(self.ids)
        for node_id in started:
            self._start_one(node_id)
        self.wait_healthy(started)
        return self

    def _start_one(self, node_id: str) -> None:
        """Spawn one replica process with its own port and database."""
        environment = os.environ.copy()
        environment.update(
            {
                "PYTHONUNBUFFERED": "1",
                "SDCAL_REPLICA_ID": node_id,
                "SDCAL_REPLICA_PEERS": json.dumps(self.peers),
                "SDCAL_REPLICA_DATA_DIR": str(self.data_dir),
                "SDCAL_REPLICA_HOST": "127.0.0.1",
                "SDCAL_REPLICA_PORT": str(self.ports[node_id]),
                "SDCAL_REPLICA_TICK_INTERVAL": str(self.tick_interval),
                "SDCAL_REPLICA_ELECTION_TIMEOUT_LOW": str(
                    self.election_timeout[0]
                ),
                "SDCAL_REPLICA_ELECTION_TIMEOUT_HIGH": str(
                    self.election_timeout[1]
                ),
                "SDCAL_REPLICA_HEARTBEAT_INTERVAL": str(
                    self.heartbeat_interval
                ),
                "SDCAL_REPLICA_SNAPSHOT_THRESHOLD": str(
                    self.snapshot_threshold
                ),
                "SDCAL_RAFT_TRANSPORT_TIMEOUT": str(self.transport_timeout),
                "SDCAL_RAFT_TRANSPORT_FAILURE_COOLDOWN": str(
                    self.transport_cooldown
                ),
                "SDCAL_INTERNAL_TOKEN": self.internal_token,
            }
        )
        log_path = self.data_dir / f"{node_id}.log"
        log_file = open(log_path, "ab", buffering=0)
        self.log_files[node_id] = log_file
        self.processes[node_id] = subprocess.Popen(
            [sys.executable, "-m", "server.cmd.sdcal_replica"],
            cwd=REPO_ROOT,
            env=environment,
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )

    def stop(self) -> None:
        """Terminate every replica and release file handles."""
        for node_id in list(self.processes):
            self._terminate(node_id)
        self.client.close()

    def _terminate(self, node_id: str) -> None:
        """Terminate one replica, resuming it first if it is stopped."""
        process = self.processes.pop(node_id, None)
        if process is None:
            return
        if node_id in self.suspended:
            process.send_signal(signal.SIGCONT)
            self.suspended.discard(node_id)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        log_file = self.log_files.pop(node_id, None)
        if log_file is not None:
            log_file.close()

    def kill(self, node_id: str, sig: int = signal.SIGKILL) -> None:
        """Kill or suspend one replica process."""
        process = self.processes[node_id]
        process.send_signal(sig)
        if sig == signal.SIGSTOP:
            self.suspended.add(node_id)
        else:
            process.wait(timeout=10)
            self.suspended.discard(node_id)

    def resume(self, node_id: str) -> None:
        """Resume a replica previously suspended with SIGSTOP."""
        process = self.processes[node_id]
        process.send_signal(signal.SIGCONT)
        self.suspended.discard(node_id)

    def restart(self, node_id: str) -> None:
        """Stop and start one replica on the same port and database."""
        self._terminate(node_id)
        self._start_one(node_id)
        self.wait_healthy([node_id])

    @property
    def alive(self) -> List[str]:
        """Return replicas that are running and not suspended."""
        return [
            node_id
            for node_id in self.ids
            if node_id in self.processes
            and self.processes[node_id].poll() is None
            and node_id not in self.suspended
        ]

    def url(self, node_id: str, path: str) -> str:
        """Build the internal URL for one replica endpoint."""
        return f"{self.peers[node_id]}{path}"

    def wait_healthy(
        self, node_ids: Iterable[str], timeout: float = 30.0
    ) -> None:
        """Wait until every requested replica answers /health."""
        for node_id in node_ids:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                process = self.processes.get(node_id)
                if process is None or process.poll() is not None:
                    pytest.fail(
                        f"{node_id} exited during startup\n"
                        f"{self.log_tail(node_id)}"
                    )
                try:
                    response = self.client.get(f"{self.url(node_id, '/health')}")
                except httpx.HTTPError:
                    time.sleep(0.02)
                    continue
                if response.status_code == 200:
                    break
                time.sleep(0.02)
            else:
                pytest.fail(
                    f"{node_id} did not become healthy\n{self.log_tail(node_id)}"
                )

    def log_tail(self, node_id: str, lines: int = 40) -> str:
        """Return the tail of one replica's log for failure messages."""
        path = self.data_dir / f"{node_id}.log"
        if not path.exists():
            return ""
        content = path.read_text(encoding="utf-8", errors="replace")
        return "\n".join(content.splitlines()[-lines:])

    def status(self, node_id: str) -> Dict[str, Any]:
        """Return one replica's /status payload."""
        response = self.client.get(self.url(node_id, "/status"))
        response.raise_for_status()
        return response.json()

    def metrics(self, node_id: str) -> Dict[str, Any]:
        """Return one replica's /metrics payload."""
        response = self.client.get(self.url(node_id, "/metrics"))
        response.raise_for_status()
        return response.json()

    def reset_metrics(self) -> None:
        """Reset metrics on every currently running replica."""
        for node_id in self.alive:
            response = self.client.post(
                self.url(node_id, "/metrics/reset")
            )
            response.raise_for_status()

    def raft_cluster(self, client_timeout: float = 0.5) -> NativeRaftCluster:
        """Build the native cluster facade over these replica processes."""
        return NativeRaftCluster(
            self.peers,
            internal_token=self.internal_token,
            client_timeout=client_timeout,
        )

    def propose(self, node_id: str, command: Dict[str, Any]) -> httpx.Response:
        """Send one client command to a replica."""
        return self.client.post(
            self.url(node_id, "/propose"), json=command
        )

    def propose_ok(
        self, node_id: str, command: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Propose a command and require a committed result."""
        response = self.propose(node_id, command)
        assert response.status_code == 200, (
            f"propose on {node_id} failed with {response.status_code}: "
            f"{response.text}\n{self.debug_state()}"
        )
        return response.json()

    def take_snapshot(self, node_id: str) -> Dict[str, Any]:
        """Ask one replica to compact its applied log."""
        response = self.client.post(self.url(node_id, "/snapshot"))
        response.raise_for_status()
        return response.json()

    def wait_for(
        self,
        predicate,
        timeout: float = 15.0,
        interval: float = 0.05,
        description: str = "condition",
    ) -> Any:
        """Poll a predicate until it returns a truthy value."""
        deadline = time.monotonic() + timeout
        last_error: Optional[BaseException] = None
        while time.monotonic() < deadline:
            try:
                value = predicate()
            except Exception as exc:  # transient HTTP failures are retried
                last_error = exc
            else:
                if value:
                    return value
            time.sleep(interval)
        raise AssertionError(
            f"timed out waiting for {description}; last_error={last_error!r}\n"
            f"{self.debug_state()}"
        )

    def wait_leader(self, timeout: float = 20.0) -> str:
        """Wait for exactly one leader known by every running replica."""

        def find_leader():
            statuses = {}
            for node_id in self.alive:
                try:
                    statuses[node_id] = self.status(node_id)
                except httpx.HTTPError:
                    return None
            leaders = [
                node_id
                for node_id, status in statuses.items()
                if status["role"] == "leader"
            ]
            if len(leaders) != 1:
                return None
            leader = leaders[0]
            term = statuses[leader]["term"]
            if any(status["term"] != term for status in statuses.values()):
                return None
            if any(
                status["leader_id"] != leader
                for status in statuses.values()
            ):
                return None
            return leader

        return self.wait_for(
            find_leader, timeout=timeout, description="a stable leader"
        )

    def wait_all_applied(
        self,
        index: int,
        nodes: Optional[Iterable[str]] = None,
        timeout: float = 20.0,
    ) -> None:
        """Wait until every selected replica applied and committed ``index``."""
        selected = list(nodes) if nodes is not None else list(self.alive)

        def applied():
            for node_id in selected:
                status = self.status(node_id)
                if (
                    status["last_applied"] < index
                    or status["commit_index"] < index
                ):
                    return None
            return True

        self.wait_for(
            applied,
            timeout=timeout,
            description=f"index {index} on {selected}",
        )

    def wait_follower_of(
        self, node_id: str, leader: str, timeout: float = 20.0
    ) -> Dict[str, Any]:
        """Wait until a replica follows the expected leader."""

        def follows():
            status = self.status(node_id)
            if status["role"] == "follower" and status["leader_id"] == leader:
                return status
            return None

        return self.wait_for(
            follows,
            timeout=timeout,
            description=f"{node_id} following {leader}",
        )

    def debug_state(self) -> str:
        """Collect statuses and log tails for assertion messages."""
        lines = []
        for node_id in self.alive:
            try:
                lines.append(f"{node_id} status: {self.status(node_id)}")
            except Exception as exc:
                lines.append(f"{node_id} status error: {exc!r}")
        for node_id in self.suspended:
            lines.append(f"{node_id} suspended")
        for node_id in self.processes:
            lines.append(f"--- {node_id} log tail ---")
            lines.append(self.log_tail(node_id, lines=15))
        return "\n".join(lines)


@pytest.mark.integration
def test_cluster_elects_one_leader_and_replicates_writes(tmp_path):
    """Verify election, quorum replication and commit on every replica."""
    with NativeCluster(tmp_path / "election") as cluster:
        leader = cluster.wait_leader()
        leaders = [
            node_id
            for node_id in cluster.alive
            if cluster.status(node_id)["role"] == "leader"
        ]
        assert leaders == [leader]
        initial_term = cluster.status(leader)["term"]
        assert initial_term >= 1

        result = cluster.propose_ok(leader, request_command(1))
        index = cluster.status(leader)["last_log_index"]
        assert result["code"] == 200
        assert result["deduplicated"] is False
        cluster.wait_all_applied(index)

        for node_id in cluster.alive:
            status = cluster.status(node_id)
            assert status["term"] == initial_term
            assert status["leader_id"] == leader
            assert status["commit_index"] >= index


@pytest.mark.integration
def test_leader_failure_triggers_reelection_and_preserves_data(tmp_path):
    """Verify a new leader is elected and the old one catches up on rejoin."""
    with NativeCluster(tmp_path / "leader-failure") as cluster:
        leader = cluster.wait_leader()
        first = cluster.propose_ok(leader, request_command(1))
        first_index = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(first_index)
        old_term = cluster.status(leader)["term"]

        cluster.kill(leader)
        new_leader = cluster.wait_leader()
        assert new_leader != leader
        assert cluster.status(new_leader)["term"] > old_term

        second = cluster.propose_ok(new_leader, request_command(2))
        second_index = cluster.status(new_leader)["last_log_index"]
        cluster.wait_all_applied(second_index)

        cluster.restart(leader)
        cluster.wait_follower_of(leader, new_leader)
        cluster.wait_all_applied(second_index, nodes=[leader])

        status = cluster.status(leader)
        assert status["role"] == "follower"
        assert status["term"] == cluster.status(new_leader)["term"]
        assert status["last_applied"] >= second_index
        assert first["code"] == 200 and second["code"] == 200


@pytest.mark.integration
def test_follower_failure_and_rejoin_catches_up(tmp_path):
    """Verify writes keep committing with four replicas and rejoin works."""
    with NativeCluster(tmp_path / "follower-rejoin") as cluster:
        leader = cluster.wait_leader()
        follower = next(
            node_id for node_id in cluster.alive if node_id != leader
        )

        first = cluster.propose_ok(leader, request_command(1))
        cluster.wait_all_applied(cluster.status(leader)["last_log_index"])

        cluster.kill(follower)
        for index in (2, 3):
            cluster.propose_ok(leader, request_command(index))
        target = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(
            target, nodes=[n for n in cluster.alive if n != follower]
        )

        cluster.restart(follower)
        cluster.wait_follower_of(follower, leader)
        cluster.wait_all_applied(target, nodes=[follower])

        final = cluster.propose_ok(leader, request_command(4))
        final_index = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(final_index)
        assert first["code"] == 200 and final["code"] == 200


@pytest.mark.integration
def test_replica_restart_recovers_its_database(tmp_path):
    """Verify term, log and applied state survive a full process restart."""
    with NativeCluster(tmp_path / "db-recovery") as cluster:
        leader = cluster.wait_leader()
        first = cluster.propose_ok(leader, request_command(1))
        index = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(index)

        follower = next(
            node_id for node_id in cluster.alive if node_id != leader
        )
        before = cluster.status(follower)
        cluster.kill(follower)
        cluster.restart(follower)
        after = cluster.status(follower)

        assert after["term"] >= before["term"]
        assert after["last_log_term"] >= before["last_log_term"]
        assert after["last_log_index"] >= before["last_log_index"]
        assert (tmp_path / "db-recovery" / f"{follower}.db").exists()

        cluster.wait_follower_of(follower, leader)
        cluster.wait_all_applied(index, nodes=[follower])
        assert first["code"] == 200


@pytest.mark.integration
def test_lagging_replica_installs_a_snapshot(tmp_path):
    """Verify a compacted leader sends InstallSnapshot to a lagging peer."""
    with NativeCluster(
        tmp_path / "snapshot", snapshot_threshold=1000
    ) as cluster:
        leader = cluster.wait_leader()
        follower = next(
            node_id for node_id in cluster.alive if node_id != leader
        )
        for index in (1, 2, 3):
            cluster.propose_ok(leader, request_command(index))
        cluster.wait_all_applied(cluster.status(leader)["last_log_index"])

        cluster.kill(follower)
        for index in (4, 5, 6):
            cluster.propose_ok(leader, request_command(index))
        target = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(
            target, nodes=[n for n in cluster.alive if n != follower]
        )

        snapshot = cluster.take_snapshot(leader)
        assert snapshot["taken"] is True
        snapshot_index = cluster.status(leader)["snapshot_index"]
        assert snapshot_index == target

        cluster.restart(follower)
        cluster.wait_follower_of(follower, leader)
        cluster.wait_for(
            lambda: cluster.status(follower)["snapshot_index"]
            >= snapshot_index,
            timeout=25.0,
            description="snapshot install",
        )
        cluster.wait_all_applied(target, nodes=[follower])

        status = cluster.status(follower)
        assert status["snapshot_index"] == snapshot_index
        assert status["snapshot_term"] > 0
        assert status["last_applied"] >= target


@pytest.mark.integration
def test_duplicate_sender_and_msg_id_is_deduplicated(tmp_path):
    """Verify the FSM deduplicates the same sender and msg_id."""
    with NativeCluster(tmp_path / "dedupe") as cluster:
        leader = cluster.wait_leader()
        command = request_command(1)

        first = cluster.propose_ok(leader, command)
        second = cluster.propose_ok(leader, command)
        second_index = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(second_index)

        assert first["deduplicated"] is False
        assert second["deduplicated"] is True
        assert second["applied_index"] == first["applied_index"]
        assert second["result"] == first["result"]

        different = cluster.propose_ok(leader, request_command(2))
        assert different["deduplicated"] is False
        assert different["applied_index"] == first["applied_index"] + 1

        final_index = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(final_index)


@pytest.mark.integration
@pytest.mark.slow
@pytest.mark.parametrize("run", range(5))
def test_quiet_cluster_has_no_term_or_leader_changes(tmp_path, run):
    """Verify zero term or leader changes during five 30 s quiet windows."""
    with NativeCluster(tmp_path / f"quiet-{run}") as cluster:
        leader = cluster.wait_leader()
        term = cluster.status(leader)["term"]
        cluster.wait_for(
            lambda: all(
                cluster.status(node_id)["leader_id"] == leader
                for node_id in cluster.alive
            ),
            description="all followers know the leader",
        )
        cluster.reset_metrics()
        time.sleep(30.0)

        metrics = {
            node_id: cluster.metrics(node_id) for node_id in cluster.alive
        }
        record_metrics(
            "quiet",
            {
                "run": run,
                "leader": leader,
                "term": term,
                "metrics": metrics,
            },
        )

        for node_id, snapshot in metrics.items():
            assert snapshot["term_changes"] == 0, (
                f"{node_id} changed term during quiet window "
                f"{run}: {snapshot}"
            )
            assert snapshot["leader_changes"] == 0, (
                f"{node_id} changed leader during quiet window "
                f"{run}: {snapshot}"
            )
            assert snapshot["transport_errors"] == 0, (
                f"{node_id} saw transport errors during quiet window "
                f"{run}: {snapshot}"
            )
        assert cluster.status(leader)["role"] == "leader"
        assert cluster.status(leader)["term"] == term
        assert all(
            cluster.status(node_id)["leader_id"] == leader
            for node_id in cluster.alive
        )


class ContinuousWriter:
    """Propose commands from a background thread until stopped."""

    def __init__(self, cluster: NativeCluster, leader: str) -> None:
        """Initialize the writer with its own unique command counter."""
        self.cluster = cluster
        self.leader = leader
        self.stop = threading.Event()
        self.results: List[Dict[str, Any]] = []
        self.errors: List[str] = []
        self.counter = itertools.count(1)
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        """Keep proposing unique commands until the stop event is set."""
        while not self.stop.is_set():
            index = next(self.counter)
            try:
                response = self.cluster.propose(
                    self.leader, request_command(index, f"stress-{index}")
                )
            except Exception as exc:
                self.errors.append(repr(exc))
                continue
            if response.status_code == 200:
                self.results.append(response.json())
            else:
                self.errors.append(
                    f"{response.status_code}: {response.text}"
                )

    def __enter__(self) -> "ContinuousWriter":
        """Start the writer thread."""
        self.thread.start()
        return self

    def __exit__(self, *exc_info) -> None:
        """Stop and join the writer thread."""
        self.stop.set()
        self.thread.join(timeout=20)


@pytest.mark.integration
@pytest.mark.slow
def test_concurrent_ticks_with_continuous_writes(tmp_path):
    """Verify all five ticking replicas sustain continuous writes."""
    with NativeCluster(tmp_path / "stress-all") as cluster:
        leader = cluster.wait_leader()
        cluster.reset_metrics()
        started = time.monotonic()
        writer = ContinuousWriter(cluster, leader)
        with writer:
            time.sleep(10.0)
        duration = time.monotonic() - started

        assert writer.errors == []
        assert writer.results
        target = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(target, timeout=30.0)

        metrics = {
            node_id: cluster.metrics(node_id) for node_id in cluster.alive
        }
        record_metrics(
            "concurrent-ticks",
            {
                "leader": leader,
                "duration": duration,
                "writes": len(writer.results),
                "metrics": metrics,
            },
        )

        assert cluster.status(leader)["role"] == "leader"
        for node_id, snapshot in metrics.items():
            assert snapshot["term_changes"] == 0, snapshot
            assert snapshot["leader_changes"] == 0, snapshot
            assert snapshot["tick_lock_held"]["p99"] < 0.05, snapshot
            assert snapshot["rpc_lock_wait"]["p99"] < 0.1, snapshot


@pytest.mark.integration
@pytest.mark.slow
def test_leader_with_two_hung_followers_keeps_quorum(tmp_path):
    """Verify quorum writes and tick bounds with two SIGSTOPped followers."""
    with NativeCluster(
        tmp_path / "stress-hung",
        transport_timeout=DEFAULT_TRANSPORT_TIMEOUT,
        transport_cooldown=DEFAULT_TRANSPORT_COOLDOWN,
    ) as cluster:
        leader = cluster.wait_leader()
        followers = [
            node_id for node_id in cluster.alive if node_id != leader
        ]
        hung = followers[:2]
        for node_id in hung:
            cluster.kill(node_id, signal.SIGSTOP)
        cluster.reset_metrics()

        started = time.monotonic()
        writer = ContinuousWriter(cluster, leader)
        with writer:
            time.sleep(10.0)
        duration = time.monotonic() - started

        assert writer.errors == []
        assert writer.results
        target = cluster.status(leader)["last_log_index"]
        cluster.wait_all_applied(target, timeout=30.0)

        metrics = {
            node_id: cluster.metrics(node_id) for node_id in cluster.alive
        }
        record_metrics(
            "two-hung-followers",
            {
                "leader": leader,
                "hung": hung,
                "duration": duration,
                "writes": len(writer.results),
                "heartbeat_interval": cluster.heartbeat_interval,
                "min_election_timeout": min(cluster.election_timeout),
                "metrics": metrics,
            },
        )

        leader_metrics = metrics[leader]
        assert cluster.status(leader)["role"] == "leader"
        assert leader_metrics["term_changes"] == 0, leader_metrics
        assert leader_metrics["tick"]["max"] < min(cluster.election_timeout)
        # The lock is released while RPCs are in flight, so neither the tick's
        # lock-held time nor the incoming RPC latency may approach the
        # election timeout, even with two followers unresponsive.
        assert leader_metrics["tick_lock_held"]["p99"] < 0.05, leader_metrics
        assert leader_metrics["rpc_lock_wait"]["p99"] < 0.05, leader_metrics

        for node_id in hung:
            cluster.resume(node_id)
        for node_id in hung:
            cluster.wait_follower_of(node_id, leader)
        cluster.wait_all_applied(target, timeout=30.0)


@pytest.mark.integration
def test_native_cluster_facade_serves_real_replica_reads_and_writes(tmp_path):
    """Verify the native cluster facade against five real replicas."""
    with NativeCluster(tmp_path / "cluster-facade") as cluster:
        leader = cluster.wait_leader()
        client = cluster.raft_cluster()
        try:
            cluster.wait_for(
                lambda: client.status()["quorum_available"],
                description="leader quorum confirmation",
            )
            status = client.status()
            assert status["middleware"] == "native"
            assert status["leader_id"] == leader
            assert status["alive_replicas"] == 5
            assert status["quorum_size"] == 3

            command = request_command(1)
            result = client.propose(command)
            assert result["code"] == 200
            assert result["deduplicated"] is False
            index = cluster.status(leader)["last_log_index"]
            cluster.wait_all_applied(index)

            snapshot = client.snapshot()
            assert snapshot["applied_index"] >= result["applied_index"]
            assert command["uid"] in snapshot["events"]
            assert client.accounts_snapshot() == {}

            availability = client.availability(
                ["alice"],
                "2026-11-21T00:00:00Z",
                "2026-11-22T00:00:00Z",
                "alice",
            )
            assert availability["as_of"] == snapshot["applied_index"]
            conflicts = client.conflicts(
                "alice",
                "2026-11-21T00:00:00Z",
                "2026-11-22T00:00:00Z",
            )
            assert conflicts["as_of"] == snapshot["applied_index"]
            page = client.sync(0, 100, "alice", False)
            assert page["as_of"] == snapshot["applied_index"]
            assert any(
                entry["command"]["uid"] == command["uid"]
                for entry in page["entries"]
            )
        finally:
            client.close()


@pytest.mark.integration
def test_native_cluster_facade_follows_a_new_leader(tmp_path):
    """Verify leader discovery moves to the newly elected leader."""
    with NativeCluster(tmp_path / "cluster-leader-loss") as cluster:
        old_leader = cluster.wait_leader()
        client = cluster.raft_cluster()
        try:
            first = client.propose(request_command(1))
            assert first["code"] == 200
            cluster.wait_all_applied(
                cluster.status(old_leader)["last_log_index"]
            )

            cluster.kill(old_leader)
            new_leader = cluster.wait_leader()
            assert new_leader != old_leader
            cluster.wait_for(
                lambda: (
                    client.status()["leader_id"] == new_leader
                    and client.status()["quorum_available"]
                ),
                timeout=20.0,
                description="native cluster facade leader discovery",
            )

            second = client.propose(request_command(2))
            assert second["code"] == 200
            cluster.wait_all_applied(
                cluster.status(new_leader)["last_log_index"]
            )
            snapshot = client.snapshot()
            assert request_command(1)["uid"] in snapshot["events"]
            assert request_command(2)["uid"] in snapshot["events"]
        finally:
            client.close()


@pytest.mark.integration
def test_native_cluster_facade_reports_minority_partition(tmp_path):
    """Verify SIGSTOPped followers remove quorum and writes wait for recovery."""
    with NativeCluster(tmp_path / "cluster-minority") as cluster:
        leader = cluster.wait_leader()
        followers = [
            node_id for node_id in cluster.alive if node_id != leader
        ]
        for node_id in followers[:3]:
            cluster.kill(node_id, signal.SIGSTOP)
        cluster.wait_for(
            lambda: cluster.status(leader).get("quorum_confirmed") is False,
            timeout=10.0,
            description="leader loses recent majority confirmation",
        )

        client = cluster.raft_cluster()
        try:
            status = client.status()
            assert status["alive_replicas"] <= 2
            assert status["quorum_available"] is False
            assert client.propose(request_command(1)) is None

            for node_id in followers[:3]:
                cluster.resume(node_id)
            cluster.wait_leader()
            cluster.wait_for(
                lambda: client.status()["quorum_available"],
                timeout=20.0,
                description="quorum recovery after SIGCONT",
            )
            recovered = client.propose(request_command(2))
            assert recovered["code"] == 200
        finally:
            client.close()


@pytest.mark.integration
def test_native_cluster_facade_continues_after_a_replica_restart(tmp_path):
    """Verify writes continue with four replicas and a restart catches up."""
    with NativeCluster(tmp_path / "cluster-restart") as cluster:
        leader = cluster.wait_leader()
        follower = next(
            node_id for node_id in cluster.alive if node_id != leader
        )
        client = cluster.raft_cluster()
        try:
            first = client.propose(request_command(1))
            assert first["code"] == 200
            cluster.wait_all_applied(
                cluster.status(leader)["last_log_index"]
            )

            cluster.kill(follower)
            second = client.propose(request_command(2))
            assert second["code"] == 200
            target = cluster.status(leader)["last_log_index"]
            cluster.wait_all_applied(
                target, nodes=[n for n in cluster.alive if n != follower]
            )

            cluster.restart(follower)
            cluster.wait_follower_of(follower, leader)
            cluster.wait_all_applied(target, nodes=[follower])
            cluster.wait_for(
                lambda: client.status()["alive_replicas"] == 5,
                timeout=20.0,
                description="restarted replica visible to the facade",
            )
            snapshot = client.snapshot()
            assert request_command(1)["uid"] in snapshot["events"]
            assert request_command(2)["uid"] in snapshot["events"]
        finally:
            client.close()


@pytest.mark.integration
def test_sdcald_native_runtime_serves_api_against_real_replicas(
    tmp_path, monkeypatch
):
    """Verify --runtime=native serves API routes against five real replicas."""
    from fastapi.testclient import TestClient

    from server.cmd import sdcald
    from server.ray_app import api

    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET",
        "test-signing-secret-that-is-at-least-32-bytes",
    )
    token = "a" * 40
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"alice": token}))
    headers = {"Authorization": f"Bearer {token}"}
    outcome = {}

    with NativeCluster(tmp_path / "cluster-api") as cluster:
        monkeypatch.setenv("SDCAL_INTERNAL_TOKEN", cluster.internal_token)
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "sdcald",
                "--runtime",
                "native",
                "--raft-peers",
                json.dumps(cluster.peers),
                "--port",
                "8091",
            ],
        )

        def fake_run(app, *, host, port):
            """Serve the API with a TestClient for the lifetime of main()."""
            del host, port
            with TestClient(app) as client:
                cluster.wait_for(
                    lambda: client.get("/ready").status_code == 200,
                    timeout=20.0,
                    description="native API readiness",
                )
                status = client.get("/v1/status", headers=headers)
                outcome["status"] = (status.status_code, status.json())
                response = client.post(
                    "/v1/commands",
                    json=request_command(1),
                    headers=headers,
                )
                outcome["command"] = (
                    response.status_code,
                    response.json(),
                )
                event_uid = request_command(1)["uid"]
                cluster.wait_for(
                    lambda: event_uid
                    in client.get(
                        "/v1/kv/*", headers=headers
                    ).json()["events"],
                    timeout=20.0,
                    description="event visible through the API",
                )
                sync = client.get("/v1/sync", headers=headers)
                outcome["sync"] = sync.status_code

        monkeypatch.setattr(sdcald.uvicorn, "run", fake_run)
        api.set_cluster(None)
        try:
            sdcald.main()
        finally:
            api.set_cluster(None)

    assert outcome["status"][0] == 200
    assert outcome["status"][1]["middleware"] == "native"
    assert outcome["status"][1]["leader_id"]
    assert outcome["command"][0] == 200, outcome["command"]
    assert outcome["sync"] == 200
