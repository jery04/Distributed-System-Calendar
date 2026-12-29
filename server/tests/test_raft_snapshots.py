"""Tests raft snapshots behavior and its edge cases."""
import json  # Imports json for implementation support
import random  # Imports random for implementation support

import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.clock import FakeClock  # Imports FakeClock from server.ray_app.consensus.clock for implementation support
from server.ray_app.consensus.messages import InstallSnapshot, LogEntry, RequestVote  # Imports InstallSnapshot, LogEntry, RequestVote from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.node import RaftNode, Role  # Imports RaftNode, Role from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.storage import SQLiteStorage  # Imports SQLiteStorage from server.ray_app.consensus.storage for implementation support
from server.ray_app.consensus.transport import InMemoryNetwork  # Imports InMemoryNetwork from server.ray_app.consensus.transport for implementation support
from server.ray_app.state import CalendarState  # Imports CalendarState from server.ray_app.state for implementation support


class Counter:
    """Tiny deterministic state machine with a JSON snapshot format."""

    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize the instance and its required state."""
        # 0. Update or initialize state
        self.value = 0

    # 1. Define a supporting implementation
    def apply(self, command):
        """Apply a command and return its result."""
        # 0. Apply an in-place state update
        self.value += int(command.get("delta", 1))
        # 1. Return the prepared result
        return {"value": self.value}

    # 2. Define a supporting implementation
    def snapshot(self) -> bytes:
        """Serialize the current state for durable snapshot storage."""
        # 0. Return the prepared result
        return json.dumps(
            {"value": self.value}, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")

    # 3. Define a supporting implementation
    def restore(self, data: bytes) -> None:
        """Replace the current state with the supplied snapshot."""
        # 0. Update or initialize state
        self.value = int(json.loads(data.decode("utf-8"))["value"])


def cluster(size: int = 5, seed: int = 7):
    """Create a test Raft cluster with the supplied state machine."""
    # 0. Update or initialize state
    clock = FakeClock()
    # 1. Update or initialize state
    network = InMemoryNetwork()
    # 2. Update or initialize state
    nodes = {}
    # 3. Update or initialize state
    machines = {}
    # 4. Iterate through the items
    for index in range(size):
        node_id = f"n{index}"
        peers = [f"n{other}" for other in range(size) if other != index]
        machine = Counter()
        node = RaftNode(
            node_id,
            peers,
            network,
            clock=clock,
            random_source=random.Random(seed + index),
            apply_command=machine.apply,
            snapshot_provider=machine.snapshot,
            snapshot_restorer=machine.restore,
        )
        nodes[node_id] = node
        machines[node_id] = machine
        network.register(node_id, node.handle_message)
    # 5. Return the prepared result
    return clock, network, nodes, machines


def elect_leader(clock, nodes, leader_id: str = "n0"):
    """Elect leader."""
    # 0. Execute the operation
    clock.advance(1.0)
    # 1. Execute the operation
    nodes[leader_id].tick()
    # 2. Validate the expected condition
    assert nodes[leader_id].role is Role.LEADER


def test_take_snapshot_compacts_applied_prefix():
    """Verify that take snapshot compacts applied prefix."""
    # 0. Update or initialize state
    clock, _, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Iterate through the items
    for _ in range(3):
        assert nodes["n0"].propose({"delta": 1}) is not None

    # 3. Validate the expected condition
    assert nodes["n0"].take_snapshot() is True
    # 4. Validate the expected condition
    assert nodes["n0"].log.snapshot_index == 3
    # 5. Validate the expected condition
    assert nodes["n0"].log.snapshot_term == 1
    # 6. Validate the expected condition
    assert nodes["n0"].log.entries == []
    # 7. Validate the expected condition
    assert nodes["n0"].status()["snapshot_index"] == 3
    # 8. Validate the expected condition
    assert nodes["n0"].take_snapshot() is False
    # 9. Validate the expected condition
    assert machines["n0"].value == 3


def test_lagging_follower_installs_snapshot_and_catches_up():
    """Verify that lagging follower installs snapshot and catches up."""
    # 0. Update or initialize state
    clock, network, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Execute the operation
    network.cut("n0", "n4")
    # 3. Iterate through the items
    for _ in range(3):
        assert nodes["n0"].propose({"delta": 1}) is not None
    # 4. Validate the expected condition
    assert machines["n4"].value == 0

    # 5. Validate the expected condition
    assert nodes["n0"].take_snapshot() is True
    # 6. Execute the operation
    network.heal()
    # 7. Validate the expected condition
    assert nodes["n0"].propose({"delta": 1}) is not None
    # 8. Execute the operation
    nodes["n0"].send_heartbeats()

    # 9. Validate the expected condition
    assert nodes["n4"].log.snapshot_index == 3
    # 10. Validate the expected condition
    assert nodes["n4"].log.snapshot_term == 1
    # 11. Validate the expected condition
    assert nodes["n4"].log.entries == [LogEntry(4, 1, {"delta": 1})]
    # 12. Validate the expected condition
    assert nodes["n4"].commit_index == 4
    # 13. Validate the expected condition
    assert nodes["n4"].last_applied == 4
    # 14. Validate the expected condition
    assert machines["n4"].value == 4


def test_stale_snapshot_term_is_rejected():
    """Verify that stale snapshot term is rejected."""
    # 0. Update or initialize state
    _, _, nodes, _ = cluster()
    # 1. Update or initialize state
    node = nodes["n0"]
    # 2. Execute the operation
    node.handle_request_vote(
        RequestVote(term=2, candidate_id="n1", last_log_index=0, last_log_term=0)
    )
    # 3. Update or initialize state
    response = node.handle_install_snapshot(
        InstallSnapshot(
            term=1,
            leader_id="n1",
            last_included_index=1,
            last_included_term=1,
            data=b'{"value":1}',
        )
    )
    # 4. Validate the expected condition
    assert response.success is False
    # 5. Validate the expected condition
    assert node.log.snapshot_index == 0


def test_snapshot_below_commit_index_is_ignored():
    """Verify that snapshot below commit index is ignored."""
    # 0. Update or initialize state
    clock, _, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Validate the expected condition
    assert nodes["n0"].propose({"delta": 1}) is not None
    # 3. Execute the operation
    nodes["n0"].send_heartbeats()
    # 4. Update or initialize state
    follower = nodes["n1"]
    # 5. Validate the expected condition
    assert follower.commit_index == 1
    # 6. Update or initialize state
    before = follower.log.entries

    # 7. Update or initialize state
    response = follower.handle_install_snapshot(
        InstallSnapshot(
            term=1,
            leader_id="n0",
            last_included_index=1,
            last_included_term=1,
            data=b'{"value":99}',
        )
    )
    # 8. Validate the expected condition
    assert response.success is True
    # 9. Validate the expected condition
    assert follower.log.entries == before
    # 10. Validate the expected condition
    assert machines["n1"].value == 1


def test_save_snapshot_drops_compacted_entries(tmp_path):
    """Verify that save snapshot drops compacted entries."""
    # 0. Update or initialize state
    path = tmp_path / "raft.db"
    # 1. Use resources within a scoped context
    with SQLiteStorage(path) as storage:
        storage.save_meta(1, "n0")
        storage.save_log(
            [
                LogEntry(1, 1, {"msg_id": "m1"}),
                LogEntry(2, 1, {"msg_id": "m2"}),
                LogEntry(3, 1, {"msg_id": "m3"}),
            ]
        )
        storage.save_snapshot(2, 1, b'{"value":2}')

        assert storage.load_snapshot() == (2, 1, b'{"value":2}')
        assert storage.load_meta()["snapshot_index"] == 2
        assert storage.load_log() == [LogEntry(3, 1, {"msg_id": "m3"})]


def test_snapshot_without_restorer_fails_fast(tmp_path):
    """Verify that snapshot without restorer fails fast."""
    # 0. Update or initialize state
    path = tmp_path / "raft.db"
    # 1. Update or initialize state
    storage = SQLiteStorage(path)
    # 2. Execute the operation
    storage.save_snapshot(1, 1, b'{"value":2}')
    # 3. Handle guarded operations and failures
    try:
        with pytest.raises(ValueError, match="snapshot restorer"):
            RaftNode(
                "n0",
                [],
                InMemoryNetwork(),
                clock=FakeClock(),
                storage=storage,
            )
    finally:
        storage.close()


def test_snapshot_survives_restart_and_restores_state(tmp_path):
    """Verify that snapshot survives restart and restores state."""
    # 0. Update or initialize state
    path = tmp_path / "raft.db"
    # 1. Update or initialize state
    machine = Counter()
    # 2. Update or initialize state
    storage = SQLiteStorage(path)
    # 3. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        apply_command=machine.apply,
        storage=storage,
        snapshot_provider=machine.snapshot,
        snapshot_restorer=machine.restore,
    )
    # 4. Execute the operation
    node.start_election()
    # 5. Validate the expected condition
    assert node.propose({"delta": 2}) == {"value": 2}
    # 6. Validate the expected condition
    assert node.take_snapshot() is True
    # 7. Execute the operation
    storage.close()

    # 8. Update or initialize state
    storage = SQLiteStorage(path)
    # 9. Handle guarded operations and failures
    try:
        assert storage.load_snapshot() == (1, 1, b'{"value":2}')
        restored = Counter()
        restarted = RaftNode(
            "n0",
            [],
            InMemoryNetwork(),
            clock=FakeClock(),
            apply_command=restored.apply,
            storage=storage,
            snapshot_provider=restored.snapshot,
            snapshot_restorer=restored.restore,
        )
        assert restarted.log.snapshot_index == 1
        assert restarted.log.snapshot_term == 1
        assert restarted.log.entries == []
        assert restarted.commit_index == 1
        assert restarted.last_applied == 1
        assert restored.value == 2
    finally:
        storage.close()


def test_restart_and_new_leader_commits_recovered_calendar_state(tmp_path):
    """Verify that restart and new leader commits recovered calendar state."""
    # 0. Update or initialize state
    clock = FakeClock()
    # 1. Update or initialize state
    network = InMemoryNetwork()
    # 2. Update or initialize state
    node_ids = ("n0", "n1", "n2")

    # 3. Define a supporting implementation
    def create_replicas():
        """Create replicas."""
        # 0. Update or initialize state
        nodes = {}
        # 1. Update or initialize state
        machines = {}
        # 2. Update or initialize state
        storages = {}
        # 3. Iterate through the items
        for node_id in node_ids:
            machine = CalendarState()
            storage = SQLiteStorage(tmp_path / f"{node_id}.db")
            node = RaftNode(
                node_id,
                [peer for peer in node_ids if peer != node_id],
                network,
                clock=clock,
                random_source=random.Random(20 + int(node_id[1:])),
                apply_command=machine.apply,
                storage=storage,
                snapshot_provider=machine.snapshot,
                snapshot_restorer=machine.restore,
            )
            network.register(node_id, node.handle_message)
            nodes[node_id] = node
            machines[node_id] = machine
            storages[node_id] = storage
        # 4. Return the prepared result
        return nodes, machines, storages

    # 4. Update or initialize state
    nodes, _, storages = create_replicas()
    # 5. Execute the operation
    nodes["n0"].start_election()
    # 6. Update or initialize state
    command = {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": "01J00000000000000000000050",
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000051",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"kind": "personal", "title": "Recovered"},
    }
    # 7. Validate the expected condition
    assert nodes["n0"].propose(command)["code"] == 200
    # 8. Execute the operation
    nodes["n0"].send_heartbeats()
    # 9. Iterate through the items
    for node_id in node_ids:
        storages[node_id].close()
        network.unregister(node_id)

    # 10. Update or initialize state
    restarted, machines, storages = create_replicas()
    # 11. Handle guarded operations and failures
    try:
        assert all(node.commit_index == node.last_applied == 0 for node in restarted.values())
        restarted["n1"].start_election()

        assert restarted["n1"].role is Role.LEADER
        assert restarted["n1"].commit_index == 2
        assert restarted["n1"].last_applied == 2
        assert command["uid"] in machines["n1"].fsm.events
        assert machines["n1"].fsm.applied_index == 1
        assert len(machines["n1"].fsm.log) == 1
        assert all(
            command["uid"] in machine.fsm.events for machine in machines.values()
        )
        noop = restarted["n1"].log.entry(2)
        assert noop.command == {"_raft_internal": "noop"}
        assert noop.term == 2
        assert restarted["n1"]._results[2] == {"ok": True, "internal": "noop"}
    finally:
        for storage in storages.values():
            storage.close()


def test_snapshot_threshold_compacts_automatically(tmp_path):
    """Verify that snapshot threshold compacts automatically."""
    # 0. Update or initialize state
    path = tmp_path / "raft.db"
    # 1. Update or initialize state
    machine = Counter()
    # 2. Update or initialize state
    storage = SQLiteStorage(path)
    # 3. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        apply_command=machine.apply,
        storage=storage,
        snapshot_provider=machine.snapshot,
        snapshot_restorer=machine.restore,
        snapshot_threshold=2,
    )
    # 4. Handle guarded operations and failures
    try:
        node.start_election()
        for _ in range(3):
            assert node.propose({"delta": 1}) is not None

        assert node.log.snapshot_index == 3
        assert node.log.entries == []
        assert storage.load_snapshot() == (3, 1, b'{"value":3}')
        assert storage.load_log() == []
    finally:
        storage.close()


class _FailingSnapshotStorage:
    """Storage whose snapshot write always fails."""

    # 0. Define a supporting implementation
    def load_meta(self):
        """Load meta."""
        # 0. Return the prepared result
        return {}

    # 1. Define a supporting implementation
    def save_meta(self, *args, **kwargs):
        """Persist meta."""
        # 0. Complete the branch without additional work
        pass

    # 2. Define a supporting implementation
    def load_log(self):
        """Load log."""
        # 0. Return the prepared result
        return []

    # 3. Define a supporting implementation
    def save_log(self, *args, **kwargs):
        """Persist log."""
        # 0. Complete the branch without additional work
        pass

    # 4. Define a supporting implementation
    def save_snapshot(self, *args, **kwargs):
        """Persist snapshot."""
        # 0. Report the error condition
        raise OSError("disk full")

    # 5. Define a supporting implementation
    def load_snapshot(self):
        """Load snapshot."""
        # 0. Return the prepared result
        return None


class _FailingLogClearStorage(_FailingSnapshotStorage):
    """Storage whose snapshot write succeeds but whose log clear fails."""

    # 0. Define a supporting implementation
    def save_snapshot(self, *args, **kwargs):
        """Persist snapshot."""
        # 0. Complete the branch without additional work
        pass

    # 1. Define a supporting implementation
    def save_log(self, *args, **kwargs):
        """Persist log."""
        # 0. Report the error condition
        raise OSError("disk full")


def test_failed_snapshot_persistence_does_not_restore_the_state_machine():
    """Verify that failed snapshot persistence does not restore the state machine."""
    # 0. Update or initialize state
    restored = []
    # 1. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=_FailingSnapshotStorage(),
        snapshot_restorer=restored.append,
    )

    # 2. Use resources within a scoped context
    with pytest.raises(OSError, match="disk full"):
        node.handle_install_snapshot(
            InstallSnapshot(
                term=1,
                leader_id="n1",
                last_included_index=5,
                last_included_term=1,
                data=b'{"value":5}',
            )
        )

    # 3. Validate the expected condition
    assert restored == []
    # 4. Validate the expected condition
    assert node.log.snapshot_index == 0
    # 5. Validate the expected condition
    assert node.commit_index == 0
    # 6. Validate the expected condition
    assert node.last_applied == 0


def test_failed_log_clear_does_not_restore_the_state_machine():
    """Verify that failed log clear does not restore the state machine."""
    # 0. Update or initialize state
    restored = []
    # 1. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=_FailingLogClearStorage(),
        snapshot_restorer=restored.append,
    )

    # 2. Use resources within a scoped context
    with pytest.raises(OSError, match="disk full"):
        node.handle_install_snapshot(
            InstallSnapshot(
                term=1,
                leader_id="n1",
                last_included_index=5,
                last_included_term=1,
                data=b'{"value":5}',
            )
        )

    # 3. Validate the expected condition
    assert restored == []
    # 4. Validate the expected condition
    assert node.log.snapshot_index == 0
    # 5. Validate the expected condition
    assert node.commit_index == 0
    # 6. Validate the expected condition
    assert node.last_applied == 0
