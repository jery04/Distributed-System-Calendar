"""Multi-process integration tests for the native Raft runtime (no Ray)."""

import itertools  # Imports itertools for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import signal  # Imports signal for implementation support
import socket  # Imports socket for implementation support
import subprocess  # Imports subprocess for implementation support
import sys  # Imports sys for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Any, Dict, Iterable, List, Optional  # Imports Any, Dict, Iterable, List, Optional from typing for implementation support

import httpx  # Imports httpx for implementation support
import pytest  # Imports pytest for implementation support

from server.native.auth import INTERNAL_TOKEN_HEADER  # Imports INTERNAL_TOKEN_HEADER from server.native.auth for implementation support
from server.native.cluster import NativeRaftCluster  # Imports NativeRaftCluster from server.native.cluster for implementation support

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
    # 0. Repeat while the condition holds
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
    # 0. Update or initialize state
    token = f"01J000000000000000000000{index:02d}"
    # 1. Return the prepared result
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
    # 0. Update or initialize state
    path = os.environ.get("SDCAL_T5_METRICS")
    # 1. Apply conditional handling
    if not path:
        return
    # 2. Update or initialize state
    record = {"scenario": scenario, "recorded_at": time.time(), **payload}
    # 3. Use resources within a scoped context
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, sort_keys=True) + "\n")


class NativeCluster:
    """Launch and control real native replica processes on localhost."""

    # 0. Define a supporting implementation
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
        # 0. Update or initialize state
        self.data_dir = Path(data_dir)
        # 1. Execute the operation
        self.data_dir.mkdir(parents=True, exist_ok=True)
        # 2. Update or initialize state
        self.size = size
        # 3. Update or initialize state
        self.ids = [f"n{index}" for index in range(size)]
        # 4. Update or initialize typed state
        used: set = set()
        # 5. Update or initialize state
        self.ports = {node_id: free_port(used) for node_id in self.ids}
        # 6. Update or initialize state
        self.peers = {
            node_id: f"http://127.0.0.1:{self.ports[node_id]}"
            for node_id in self.ids
        }
        # 7. Update or initialize state
        self.snapshot_threshold = snapshot_threshold
        # 8. Update or initialize state
        self.tick_interval = tick_interval
        # 9. Update or initialize state
        self.election_timeout = election_timeout
        # 10. Update or initialize state
        self.heartbeat_interval = heartbeat_interval
        # 11. Update or initialize state
        self.transport_timeout = transport_timeout
        # 12. Update or initialize state
        self.transport_cooldown = transport_cooldown
        # 13. Update or initialize state
        self.internal_token = internal_token
        # 14. Update or initialize typed state
        self.processes: Dict[str, subprocess.Popen] = {}
        # 15. Update or initialize typed state
        self.log_files: Dict[str, Any] = {}
        # 16. Update or initialize typed state
        self.suspended: set = set()
        # 17. Update or initialize state
        self.client = httpx.Client(
            timeout=httpx.Timeout(15.0, connect=2.0),
            headers={INTERNAL_TOKEN_HEADER: internal_token},
        )

    # 1. Define a supporting implementation
    def __enter__(self) -> "NativeCluster":
        """Start every replica when entering a context."""
        # 0. Return the prepared result
        return self.start()

    # 2. Define a supporting implementation
    def __exit__(self, *exc_info) -> None:
        """Stop every replica when leaving a context."""
        # 0. Execute the operation
        self.stop()

    # 3. Define a supporting implementation
    def start(self, node_ids: Optional[Iterable[str]] = None) -> "NativeCluster":
        """Start the requested replicas (all by default) and wait for health."""
        # 0. Update or initialize state
        started = list(node_ids) if node_ids is not None else list(self.ids)
        # 1. Iterate through the items
        for node_id in started:
            self._start_one(node_id)
        # 2. Execute the operation
        self.wait_healthy(started)
        # 3. Return the prepared result
        return self

    # 4. Define a supporting implementation
    def _start_one(self, node_id: str) -> None:
        """Spawn one replica process with its own port and database."""
        # 0. Update or initialize state
        environment = os.environ.copy()
        # 1. Execute the operation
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
        # 2. Update or initialize state
        log_path = self.data_dir / f"{node_id}.log"
        # 3. Update or initialize state
        log_file = open(log_path, "ab", buffering=0)
        # 4. Update or initialize state
        self.log_files[node_id] = log_file
        # 5. Update or initialize state
        self.processes[node_id] = subprocess.Popen(
            [sys.executable, "-m", "server.cmd.sdcal_replica"],
            cwd=REPO_ROOT,
            env=environment,
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )

    # 5. Define a supporting implementation
    def stop(self) -> None:
        """Terminate every replica and release file handles."""
        # 0. Iterate through the items
        for node_id in list(self.processes):
            self._terminate(node_id)
        # 1. Execute the operation
        self.client.close()

    # 6. Define a supporting implementation
    def _terminate(self, node_id: str) -> None:
        """Terminate one replica, resuming it first if it is stopped."""
        # 0. Update or initialize state
        process = self.processes.pop(node_id, None)
        # 1. Apply conditional handling
        if process is None:
            return
        # 2. Apply conditional handling
        if node_id in self.suspended:
            process.send_signal(signal.SIGCONT)
            self.suspended.discard(node_id)
        # 3. Apply conditional handling
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        # 4. Update or initialize state
        log_file = self.log_files.pop(node_id, None)
        # 5. Apply conditional handling
        if log_file is not None:
            log_file.close()

    # 7. Define a supporting implementation
    def kill(self, node_id: str, sig: int = signal.SIGKILL) -> None:
        """Kill or suspend one replica process."""
        # 0. Update or initialize state
        process = self.processes[node_id]
        # 1. Execute the operation
        process.send_signal(sig)
        # 2. Apply conditional handling
        if sig == signal.SIGSTOP:
            self.suspended.add(node_id)
        else:
            process.wait(timeout=10)
            self.suspended.discard(node_id)

    # 8. Define a supporting implementation
    def resume(self, node_id: str) -> None:
        """Resume a replica previously suspended with SIGSTOP."""
        # 0. Update or initialize state
        process = self.processes[node_id]
        # 1. Execute the operation
        process.send_signal(signal.SIGCONT)
        # 2. Execute the operation
        self.suspended.discard(node_id)

    # 9. Define a supporting implementation
    def restart(self, node_id: str) -> None:
        """Stop and start one replica on the same port and database."""
        # 0. Execute the operation
        self._terminate(node_id)
        # 1. Execute the operation
        self._start_one(node_id)
        # 2. Execute the operation
        self.wait_healthy([node_id])

    @property
    # 10. Define a supporting implementation
    def alive(self) -> List[str]:
        """Return replicas that are running and not suspended."""
        # 0. Return the prepared result
        return [
            node_id
            for node_id in self.ids
            if node_id in self.processes
            and self.processes[node_id].poll() is None
            and node_id not in self.suspended
        ]

    # 11. Define a supporting implementation
    def url(self, node_id: str, path: str) -> str:
        """Build the internal URL for one replica endpoint."""
        # 0. Return the prepared result
        return f"{self.peers[node_id]}{path}"

    # 12. Define a supporting implementation
    def wait_healthy(
        self, node_ids: Iterable[str], timeout: float = 30.0
    ) -> None:
        """Wait until every requested replica answers /health."""
        # 0. Iterate through the items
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

    # 13. Define a supporting implementation
    def log_tail(self, node_id: str, lines: int = 40) -> str:
        """Return the tail of one replica's log for failure messages."""
        # 0. Update or initialize state
        path = self.data_dir / f"{node_id}.log"
        # 1. Apply conditional handling
        if not path.exists():
            return ""
        # 2. Update or initialize state
        content = path.read_text(encoding="utf-8", errors="replace")
        # 3. Return the prepared result
        return "\n".join(content.splitlines()[-lines:])

    # 14. Define a supporting implementation
    def status(self, node_id: str) -> Dict[str, Any]:
        """Return one replica's /status payload."""
        # 0. Update or initialize state
        response = self.client.get(self.url(node_id, "/status"))
        # 1. Execute the operation
        response.raise_for_status()
        # 2. Return the prepared result
        return response.json()

    # 15. Define a supporting implementation
    def metrics(self, node_id: str) -> Dict[str, Any]:
        """Return one replica's /metrics payload."""
        # 0. Update or initialize state
        response = self.client.get(self.url(node_id, "/metrics"))
        # 1. Execute the operation
        response.raise_for_status()
        # 2. Return the prepared result
        return response.json()

    # 16. Define a supporting implementation
    def reset_metrics(self) -> None:
        """Reset metrics on every currently running replica."""
        # 0. Iterate through the items
        for node_id in self.alive:
            response = self.client.post(
                self.url(node_id, "/metrics/reset")
            )
            response.raise_for_status()

    # 17. Define a supporting implementation
    def raft_cluster(self, client_timeout: float = 0.5) -> NativeRaftCluster:
        """Build the native cluster facade over these replica processes."""
        # 0. Return the prepared result
        return NativeRaftCluster(
            self.peers,
            internal_token=self.internal_token,
            client_timeout=client_timeout,
        )

    # 18. Define a supporting implementation
    def propose(self, node_id: str, command: Dict[str, Any]) -> httpx.Response:
        """Send one client command to a replica."""
        # 0. Return the prepared result
        return self.client.post(
            self.url(node_id, "/propose"), json=command
        )

    # 19. Define a supporting implementation
    def propose_ok(
        self, node_id: str, command: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Propose a command and require a committed result."""
        # 0. Update or initialize state
        response = self.propose(node_id, command)
        # 1. Validate the expected condition
        assert response.status_code == 200, (
            f"propose on {node_id} failed with {response.status_code}: "
            f"{response.text}\n{self.debug_state()}"
        )
        # 2. Return the prepared result
        return response.json()

    # 20. Define a supporting implementation
    def take_snapshot(self, node_id: str) -> Dict[str, Any]:
        """Ask one replica to compact its applied log."""
        # 0. Update or initialize state
        response = self.client.post(self.url(node_id, "/snapshot"))
        # 1. Execute the operation
        response.raise_for_status()
        # 2. Return the prepared result
        return response.json()

    # 21. Define a supporting implementation
    def wait_for(
        self,
        predicate,
        timeout: float = 15.0,
        interval: float = 0.05,
        description: str = "condition",
    ) -> Any:
        """Poll a predicate until it returns a truthy value."""
        # 0. Update or initialize state
        deadline = time.monotonic() + timeout
        # 1. Update or initialize typed state
        last_error: Optional[BaseException] = None
        # 2. Repeat while the condition holds
        while time.monotonic() < deadline:
            try:
                value = predicate()
            except Exception as exc:  # transient HTTP failures are retried
                last_error = exc
            else:
                if value:
                    return value
            time.sleep(interval)
        # 3. Report the error condition
        raise AssertionError(
            f"timed out waiting for {description}; last_error={last_error!r}\n"
            f"{self.debug_state()}"
        )

    # 22. Define a supporting implementation
    def wait_leader(self, timeout: float = 20.0) -> str:
        """Wait for exactly one leader known by every running replica."""

        # 0. Define a supporting implementation
        def find_leader():
            """Describe what find_leader function does.
            """
            # 0. Update or initialize state
            statuses = {}
            # 1. Iterate through the items
            for node_id in self.alive:
                try:
                    statuses[node_id] = self.status(node_id)
                except httpx.HTTPError:
                    return None
            # 2. Update or initialize state
            leaders = [
                node_id
                for node_id, status in statuses.items()
                if status["role"] == "leader"
            ]
            # 3. Apply conditional handling
            if len(leaders) != 1:
                return None
            # 4. Update or initialize state
            leader = leaders[0]
            # 5. Update or initialize state
            term = statuses[leader]["term"]
            # 6. Apply conditional handling
            if any(status["term"] != term for status in statuses.values()):
                return None
            # 7. Apply conditional handling
            if any(
                status["leader_id"] != leader
                for status in statuses.values()
            ):
                return None
            # 8. Return the prepared result
            return leader

        # 1. Return the prepared result
        return self.wait_for(
            find_leader, timeout=timeout, description="a stable leader"
        )

    # 23. Define a supporting implementation
    def wait_all_applied(
        self,
        index: int,
        nodes: Optional[Iterable[str]] = None,
        timeout: float = 20.0,
    ) -> None:
        """Wait until every selected replica applied and committed ``index``."""
        # 0. Update or initialize state
        selected = list(nodes) if nodes is not None else list(self.alive)

        # 1. Define a supporting implementation
        def applied():
            """Describe what applied function does.
            """
            # 0. Iterate through the items
            for node_id in selected:
                status = self.status(node_id)
                if (
                    status["last_applied"] < index
                    or status["commit_index"] < index
                ):
                    return None
            # 1. Return the prepared result
            return True

        # 2. Execute the operation
        self.wait_for(
            applied,
            timeout=timeout,
            description=f"index {index} on {selected}",
        )

    # 24. Define a supporting implementation
    def wait_follower_of(
        self, node_id: str, leader: str, timeout: float = 20.0
    ) -> Dict[str, Any]:
        """Wait until a replica follows the expected leader."""

        # 0. Define a supporting implementation
        def follows():
            """Describe what follows function does.
            """
            # 0. Update or initialize state
            status = self.status(node_id)
            # 1. Apply conditional handling
            if status["role"] == "follower" and status["leader_id"] == leader:
                return status
            # 2. Return the prepared result
            return None

        # 1. Return the prepared result
        return self.wait_for(
            follows,
            timeout=timeout,
            description=f"{node_id} following {leader}",
        )

    # 25. Define a supporting implementation
    def debug_state(self) -> str:
        """Collect statuses and log tails for assertion messages."""
        # 0. Update or initialize state
        lines = []
        # 1. Iterate through the items
        for node_id in self.alive:
            try:
                lines.append(f"{node_id} status: {self.status(node_id)}")
            except Exception as exc:
                lines.append(f"{node_id} status error: {exc!r}")
        # 2. Iterate through the items
        for node_id in self.suspended:
            lines.append(f"{node_id} suspended")
        # 3. Iterate through the items
        for node_id in self.processes:
            lines.append(f"--- {node_id} log tail ---")
            lines.append(self.log_tail(node_id, lines=15))
        # 4. Return the prepared result
        return "\n".join(lines)


@pytest.mark.integration
def test_cluster_elects_one_leader_and_replicates_writes(tmp_path):
    """Verify election, quorum replication and commit on every replica."""
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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

    # 0. Define a supporting implementation
    def __init__(self, cluster: NativeCluster, leader: str) -> None:
        """Initialize the writer with its own unique command counter."""
        # 0. Update or initialize state
        self.cluster = cluster
        # 1. Update or initialize state
        self.leader = leader
        # 2. Update or initialize state
        self.stop = threading.Event()
        # 3. Update or initialize typed state
        self.results: List[Dict[str, Any]] = []
        # 4. Update or initialize typed state
        self.errors: List[str] = []
        # 5. Update or initialize state
        self.counter = itertools.count(1)
        # 6. Update or initialize state
        self.thread = threading.Thread(target=self._run, daemon=True)

    # 1. Define a supporting implementation
    def _run(self) -> None:
        """Keep proposing unique commands until the stop event is set."""
        # 0. Repeat while the condition holds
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

    # 2. Define a supporting implementation
    def __enter__(self) -> "ContinuousWriter":
        """Start the writer thread."""
        # 0. Execute the operation
        self.thread.start()
        # 1. Return the prepared result
        return self

    # 3. Define a supporting implementation
    def __exit__(self, *exc_info) -> None:
        """Stop and join the writer thread."""
        # 0. Execute the operation
        self.stop.set()
        # 1. Execute the operation
        self.thread.join(timeout=20)


@pytest.mark.integration
@pytest.mark.slow
def test_concurrent_ticks_with_continuous_writes(tmp_path):
    """Verify all five ticking replicas sustain continuous writes."""
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
    # 0. Use resources within a scoped context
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
def test_calendar_api_options_survive_two_replica_failures(tmp_path, monkeypatch):
    """Exercise auth, keys, lifecycle, shares, busy and sync with 3/5 replicas."""
    # 0. Load required implementation dependencies
    from cryptography.hazmat.primitives import serialization  # Imports serialization from cryptography.hazmat.primitives for implementation support
    # 1. Load required implementation dependencies
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey  # Imports Ed25519PrivateKey from cryptography.hazmat.primitives.asymmetric.ed25519 for implementation support
    # 2. Load required implementation dependencies
    from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

    # 3. Load required implementation dependencies
    from pkg.protocol.envelope import Envelope  # Imports Envelope from pkg.protocol.envelope for implementation support
    # 4. Load required implementation dependencies
    from server.ray_app import api  # Imports api from server.ray_app for implementation support

    # 5. Execute the operation
    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET",
        "test-signing-secret-that-is-at-least-32-bytes",
    )
    # 6. Execute the operation
    monkeypatch.setattr(api.auth_limiter, "allow", lambda key: True)

    # 7. Use resources within a scoped context
    with NativeCluster(tmp_path / "api-options") as cluster:
        raft = cluster.raft_cluster()
        api.set_cluster(raft)
        try:
            old_leader = cluster.wait_leader()
            cluster.wait_for(
                lambda: raft.status()["quorum_available"],
                timeout=20.0,
                description="initial facade quorum",
            )
            with TestClient(api.app) as client:
                def register(user_id, password):
                    """Register one replicated account through the API."""
                    # 0. Update or initialize state
                    response = client.post(
                        "/v1/auth/register",
                        json={"user_id": user_id, "password": password},
                    )
                    # 1. Validate the expected condition
                    assert response.status_code == 201, response.text
                    # 2. Return the prepared result
                    return response.json()

                def headers(token):
                    """Build authorization headers for one user token."""
                    # 0. Return the prepared result
                    return {"Authorization": f"Bearer {token}"}

                def alice_command(msg_id, kind, uid, sequence, payload):
                    """Build an unsigned alice command envelope."""
                    # 0. Return the prepared result
                    return {
                        "deployment_id": "dep1",
                        "group_id": "team",
                        "msg_id": msg_id,
                        "type": kind,
                        "uid": uid,
                        "sender_id": "alice",
                        "key_id": "key1",
                        "sequence": sequence,
                        "seen_sequence": 0,
                        "client_sent_at": "2026-12-01T00:00:00Z",
                        "payload": payload,
                    }

                alice = register("alice", "alice-password-123")
                bob = register("bob", "bob-password-123")
                alice_headers = headers(alice["access_token"])
                bob_headers = headers(bob["access_token"])

                failed = [
                    old_leader,
                    next(node for node in cluster.alive if node != old_leader),
                ]
                for node_id in failed:
                    cluster.kill(node_id)
                new_leader = cluster.wait_leader()
                assert new_leader not in failed
                cluster.wait_for(
                    lambda: raft.status()["quorum_available"],
                    timeout=20.0,
                    description="quorum after two replica failures",
                )

                ready = client.get("/ready")
                assert ready.status_code == 200, ready.text
                status = client.get("/v1/status", headers=alice_headers)
                assert status.status_code == 200
                assert status.json()["alive_replicas"] == 3
                assert status.json()["quorum_available"] is True

                carol = register("carol", "carol-password-123")
                login = client.post(
                    "/v1/auth/login",
                    json={"user_id": "bob", "password": "bob-password-123"},
                )
                assert login.status_code == 200, login.text
                assert client.get(
                    "/v1/auth/me", headers=headers(login.json()["access_token"])
                ).json() == {"user_id": "bob"}
                for user_id, exists in (("carol", True), ("missing", False)):
                    validated = client.post(
                        "/v1/users/validate",
                        json={"user_id": user_id},
                        headers=headers(carol["access_token"]),
                    )
                    assert validated.status_code == 200
                    assert validated.json() == {"exists": exists}

                bob_private = Ed25519PrivateKey.generate()
                bob_public = bob_private.public_key().public_bytes(
                    serialization.Encoding.Raw,
                    serialization.PublicFormat.Raw,
                ).hex()
                bob_key_id = f"did:bob:{bob_public[:12]}"
                key_response = client.post(
                    "/v1/keys",
                    json={"key_id": bob_key_id, "public_key": bob_public},
                    headers=bob_headers,
                )
                assert key_response.status_code == 200, key_response.text

                def bob_command(msg_id, kind, uid, sequence, payload):
                    """Build a signed bob command envelope."""
                    # 0. Update or initialize state
                    body = alice_command(
                        msg_id, kind, uid, sequence, payload
                    )
                    # 1. Update or initialize state
                    body["sender_id"] = "bob"
                    # 2. Update or initialize state
                    body["key_id"] = bob_key_id
                    # 3. Update or initialize state
                    envelope = Envelope.from_dict(body)
                    # 4. Execute the operation
                    envelope.sign(bob_private)
                    # 5. Return the prepared result
                    return envelope.to_dict()

                unsigned = alice_command(
                    "api-bob-unsigned",
                    "REQUEST",
                    "bob:unsigned-event",
                    1,
                    {"title": "Sin firma"},
                )
                unsigned["sender_id"] = "bob"
                unsigned["key_id"] = bob_key_id
                rejected = client.post(
                    "/v1/commands", json=unsigned, headers=bob_headers
                )
                assert rejected.status_code == 403
                assert rejected.json()["detail"]["reason"] == "signature_required"

                personal_uid = "alice:personal-api-options"
                personal_payload = {
                    "kind": "personal",
                    "title": "Evento personal",
                    "description": "Origen",
                    "start": "2030-01-10T10:00:00Z",
                    "end": "2030-01-10T11:00:00Z",
                    "visibility": "private",
                }
                created = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-personal-1", "REQUEST", personal_uid, 1,
                        personal_payload,
                    ),
                    headers=alice_headers,
                )
                assert created.status_code == 200, created.text
                edited = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-personal-2",
                        "REQUEST",
                        personal_uid,
                        2,
                        {**personal_payload, "title": "Evento editado"},
                    ),
                    headers=alice_headers,
                )
                assert edited.status_code == 200, edited.text

                group_uid = "alice:group-api-options"
                group = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-1",
                        "REQUEST",
                        group_uid,
                        1,
                        {
                            "kind": "group",
                            "title": "Reunion",
                            "start": "2030-01-10T12:00:00Z",
                            "end": "2030-01-10T13:00:00Z",
                            "participants": ["bob"],
                            "confirmation_rule": "ALL",
                        },
                    ),
                    headers=alice_headers,
                )
                assert group.status_code == 200, group.text
                counter_payload = {
                    "proposed_start": "2030-01-10T14:00:00Z",
                    "proposed_end": "2030-01-10T15:00:00Z",
                }
                counter1 = client.post(
                    "/v1/commands",
                    json=bob_command(
                        "api-group-2", "COUNTER", group_uid, 2,
                        counter_payload,
                    ),
                    headers=bob_headers,
                )
                assert counter1.status_code == 200, counter1.text
                decline = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-3", "DECLINECOUNTER", group_uid, 3,
                        {"counter_user": "bob"},
                    ),
                    headers=alice_headers,
                )
                assert decline.status_code == 200, decline.text
                counter2 = client.post(
                    "/v1/commands",
                    json=bob_command(
                        "api-group-4", "COUNTER", group_uid, 4,
                        counter_payload,
                    ),
                    headers=bob_headers,
                )
                assert counter2.status_code == 200, counter2.text
                reanchor = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-5", "REANCHOR", group_uid, 5,
                        {"counter_user": "bob"},
                    ),
                    headers=alice_headers,
                )
                assert reanchor.status_code == 200, reanchor.text
                reply = client.post(
                    "/v1/commands",
                    json=bob_command(
                        "api-group-reply", "REPLY", group_uid, 5,
                        {"partstat": "ACCEPTED"},
                    ),
                    headers=bob_headers,
                )
                assert reply.status_code == 200, reply.text
                # Reply confirmed the event after REANCHOR; reopen, close the
                # poll without attendance, reopen and confirm it again.
                reopen = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-6", "REOPEN", group_uid, 6,
                        {"reask": True},
                    ),
                    headers=alice_headers,
                )
                assert reopen.status_code == 200, reopen.text
                close = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-7", "CLOSE_POLL", group_uid, 7, {}
                    ),
                    headers=alice_headers,
                )
                assert close.status_code == 200, close.text
                closed_view = client.get(
                    f"/v1/kv/{group_uid}", headers=alice_headers
                )
                assert closed_view.json()["value"]["state"] == "NOT_CONFIRMED"
                reopen_not_confirmed = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-8", "REOPEN", group_uid, 8,
                        {"reask": True},
                    ),
                    headers=alice_headers,
                )
                assert reopen_not_confirmed.status_code == 200, (
                    reopen_not_confirmed.text
                )
                final_reply = client.post(
                    "/v1/commands",
                    json=bob_command(
                        "api-group-reply-2", "REPLY", group_uid, 8,
                        {"partstat": "ACCEPTED"},
                    ),
                    headers=bob_headers,
                )
                assert final_reply.status_code == 200, final_reply.text
                cancel = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-group-9", "CANCEL", group_uid, 9, {}
                    ),
                    headers=alice_headers,
                )
                assert cancel.status_code == 200, cancel.text
                group_view = client.get(
                    f"/v1/kv/{group_uid}", headers=alice_headers
                )
                assert group_view.status_code == 200
                assert group_view.json()["value"]["state"] == "CANCELLED"

                share = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-share-1",
                        "SHARE_CALENDAR",
                        "alice:calendar:health",
                        1,
                        {
                            "calendar": "health",
                            "users": ["bob"],
                            "permission": "freebusy",
                        },
                    ),
                    headers=alice_headers,
                )
                assert share.status_code == 200, share.text
                accept_share = client.post(
                    "/v1/commands",
                    json=bob_command(
                        "api-share-accept-1",
                        "RESPOND_CALENDAR_SHARE",
                        "alice:calendar:health",
                        9,
                        {
                            "owner": "alice",
                            "calendar": "health",
                            "response": "ACCEPTED",
                        },
                    ),
                    headers=bob_headers,
                )
                assert accept_share.status_code == 200, accept_share.text
                busy = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-busy-1",
                        "BUSY_UPDATE",
                        "alice:busy-api",
                        1,
                        {
                            "pub_seq": 1,
                            "windows": [
                                {
                                    "start": "2030-01-10T16:00:00Z",
                                    "end": "2030-01-10T17:00:00Z",
                                    "availability": "busy",
                                }
                            ],
                        },
                    ),
                    headers=alice_headers,
                )
                assert busy.status_code == 200, busy.text
                window = {
                    "start": "2030-01-10T16:15:00Z",
                    "end": "2030-01-10T16:45:00Z",
                }
                bob_availability = client.get(
                    "/v1/availability",
                    params={"users": "alice", **window},
                    headers=bob_headers,
                )
                assert bob_availability.status_code == 200
                assert bob_availability.json()["users"] == {"alice": "busy"}
                carol_availability = client.get(
                    "/v1/availability",
                    params={"users": "alice", **window},
                    headers=headers(carol["access_token"]),
                )
                assert carol_availability.status_code == 200
                assert "alice" not in carol_availability.json()["users"]

                conflicts = client.get(
                    "/v1/conflicts",
                    params={"user": "alice", **window},
                    headers=alice_headers,
                )
                assert conflicts.status_code == 200
                assert conflicts.json()["conflicts"]

                expired_uid = "alice:expired-api-options"
                expired_event = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-expired-1",
                        "REQUEST",
                        expired_uid,
                        1,
                        {
                            "kind": "group",
                            "title": "Expirado",
                            "start": "2020-01-01T10:00:00Z",
                            "end": "2020-01-01T11:00:00Z",
                            "deadline_utc": "2020-01-01T10:00:00Z",
                            "participants": ["bob"],
                            "confirmation_rule": "ALL",
                        },
                    ),
                    headers=alice_headers,
                )
                assert expired_event.status_code == 200, expired_event.text

                def is_expired():
                    """Return whether the leader ticker replicated EVALUATE."""
                    # 0. Update or initialize state
                    response = client.get(
                        f"/v1/kv/{expired_uid}", headers=alice_headers
                    )
                    # 1. Apply conditional handling
                    if response.status_code != 200:
                        return False
                    # 2. Update or initialize state
                    value = response.json().get("value") or {}
                    # 3. Return the prepared result
                    return value.get("state") == "EXPIRED"

                cluster.wait_for(
                    is_expired,
                    timeout=15.0,
                    description="automatic EVALUATE expiration",
                )

                synced = client.get(
                    "/v1/sync",
                    params={
                        "since": 0,
                        "limit": 1000,
                        "include_snapshot": True,
                    },
                    headers=alice_headers,
                )
                assert synced.status_code == 200, synced.text
                events = synced.json()["snapshot"]["events"]
                assert personal_uid in events
                assert group_uid in events
                duplicate = client.post(
                    "/v1/commands",
                    json=alice_command(
                        "api-personal-1", "REQUEST", personal_uid, 1,
                        personal_payload,
                    ),
                    headers=alice_headers,
                )
                assert duplicate.status_code == 200
                assert duplicate.json()["deduplicated"] is True

                target = cluster.status(new_leader)["last_log_index"]
                for node_id in failed:
                    cluster.restart(node_id)
                leader_after = cluster.wait_leader(timeout=30.0)
                for node_id in failed:
                    if node_id != leader_after:
                        cluster.wait_follower_of(node_id, leader_after)
                cluster.wait_all_applied(target, timeout=30.0)
                cluster.wait_for(
                    lambda: raft.status()["alive_replicas"] == 5
                    and raft.status()["quorum_available"],
                    timeout=20.0,
                    description="five healthy replicas after rejoin",
                )
                persisted = client.get(
                    f"/v1/kv/{personal_uid}", headers=alice_headers
                )
                assert persisted.status_code == 200
                assert persisted.json()["found"] is True
        finally:
            api.set_cluster(None)
            raft.close()


@pytest.mark.integration
def test_sdcald_native_runtime_serves_api_against_real_replicas(
    tmp_path, monkeypatch
):
    """Verify --runtime=native serves API routes against five real replicas."""
    # 0. Load required implementation dependencies
    from fastapi.testclient import TestClient  # Imports TestClient from fastapi.testclient for implementation support

    # 1. Load required implementation dependencies
    from server.cmd import sdcald  # Imports sdcald from server.cmd for implementation support
    # 2. Load required implementation dependencies
    from server.ray_app import api  # Imports api from server.ray_app for implementation support

    # 3. Execute the operation
    monkeypatch.setenv(
        "SDCAL_AUTH_SECRET",
        "test-signing-secret-that-is-at-least-32-bytes",
    )
    # 4. Update or initialize state
    token = "a" * 40
    # 5. Execute the operation
    monkeypatch.setenv("SDCAL_API_TOKENS", json.dumps({"alice": token}))
    # 6. Update or initialize state
    headers = {"Authorization": f"Bearer {token}"}
    # 7. Update or initialize state
    outcome = {}

    # 8. Use resources within a scoped context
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

        def fake_run(app, **kwargs):
            """Serve the API with a TestClient for the lifetime of main()."""
            # 0. Remove state that is no longer needed
            del kwargs
            # 1. Use resources within a scoped context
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

    # 9. Validate the expected condition
    assert outcome["status"][0] == 200
    # 10. Validate the expected condition
    assert outcome["status"][1]["middleware"] == "native"
    # 11. Validate the expected condition
    assert outcome["status"][1]["leader_id"]
    # 12. Validate the expected condition
    assert outcome["command"][0] == 200, outcome["command"]
    # 13. Validate the expected condition
    assert outcome["sync"] == 200
