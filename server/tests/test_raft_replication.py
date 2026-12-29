"""Tests raft replication behavior and its edge cases."""
import random  # Imports random for implementation support

import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.clock import FakeClock  # Imports FakeClock from server.ray_app.consensus.clock for implementation support
from server.ray_app.consensus.node import NotLeaderError, RaftNode, Role  # Imports NotLeaderError, RaftNode, Role from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.transport import InMemoryNetwork  # Imports InMemoryNetwork from server.ray_app.consensus.transport for implementation support
from server.ray_app.fsm import CalendarFSM  # Imports CalendarFSM from server.ray_app.fsm for implementation support
from server.ray_app.state import CalendarState  # Imports CalendarState from server.ray_app.state for implementation support


class Recorder:
    """State-machine test double that records applied commands."""
    # 0. Define a supporting implementation
    def __init__(self):
        """Initialize the instance and its required state."""
        # 0. Update or initialize state
        self.applied = []

    # 1. Define a supporting implementation
    def apply(self, command):
        """Apply a command and return its result."""
        # 0. Execute the operation
        self.applied.append(command)
        # 1. Return the prepared result
        return {"ok": True, "value": command}


def cluster(size: int = 5, seed: int = 7, apply_factory=None):
    """Create a test Raft cluster and its replicas."""
    # 0. Update or initialize state
    clock = FakeClock()
    # 1. Update or initialize state
    network = InMemoryNetwork()
    # 2. Update or initialize state
    nodes = {}
    # 3. Update or initialize state
    machines = {}
    # 4. Update or initialize state
    factory = apply_factory or Recorder
    # 5. Iterate through the items
    for index in range(size):
        node_id = f"n{index}"
        peers = [f"n{other}" for other in range(size) if other != index]
        machine = factory()
        node = RaftNode(
            node_id,
            peers,
            network,
            clock=clock,
            random_source=random.Random(seed + index),
            apply_command=machine.apply,
        )
        nodes[node_id] = node
        machines[node_id] = machine
        network.register(node_id, node.handle_message)
    # 6. Return the prepared result
    return clock, network, nodes, machines


def elect_leader(clock, nodes, leader_id: str = "n0"):
    """Elect leader."""
    # 0. Execute the operation
    clock.advance(1.0)
    # 1. Execute the operation
    nodes[leader_id].tick()
    # 2. Validate the expected condition
    assert nodes[leader_id].role is Role.LEADER


def request_command(msg_id: str):
    """Build a request command for the test cluster."""
    # 0. Return the prepared result
    return {
        "deployment_id": "dep1",
        "group_id": "team",
        "msg_id": msg_id,
        "type": "REQUEST",
        "uid": "alice:01J00000000000000000000001",
        "sender_id": "alice",
        "key_id": "key1",
        "sequence": 1,
        "seen_sequence": 0,
        "client_sent_at": "2026-11-21T00:00:00Z",
        "payload": {"title": "Diseño"},
    }


def test_propose_commits_and_applies_with_majority():
    """Verify that propose commits and applies with majority."""
    # 0. Update or initialize state
    clock, _, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)

    # 2. Update or initialize state
    result = nodes["n0"].propose({"msg_id": "m1"})
    # 3. Validate the expected condition
    assert result == {"ok": True, "value": {"msg_id": "m1"}}
    # 4. Validate the expected condition
    assert nodes["n0"].commit_index == 1
    # 5. Validate the expected condition
    assert nodes["n0"].last_applied == 1
    # 6. Validate the expected condition
    assert machines["n0"].applied == [{"msg_id": "m1"}]

    # 7. Execute the operation
    nodes["n0"].send_heartbeats()
    # 8. Iterate through the items
    for node_id, node in nodes.items():
        assert node.commit_index == 1
        assert node.last_applied == 1
        assert machines[node_id].applied == [{"msg_id": "m1"}]


def test_propose_without_quorum_does_not_commit():
    """Verify that propose without quorum does not commit."""
    # 0. Update or initialize state
    clock, network, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Iterate through the items
    for peer in ("n2", "n3", "n4"):
        network.cut("n0", peer)

    # 3. Validate the expected condition
    assert nodes["n0"].propose({"msg_id": "m1"}) is None
    # 4. Validate the expected condition
    assert nodes["n0"].commit_index == 0
    # 5. Validate the expected condition
    assert nodes["n0"].last_applied == 0
    # 6. Validate the expected condition
    assert machines["n0"].applied == []
    # 7. Validate the expected condition
    assert nodes["n0"].log.last_index == 1


def test_follower_catches_up_after_partition():
    """Verify that follower catches up after partition."""
    # 0. Update or initialize state
    clock, network, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Iterate through the items
    for peer in nodes:
        if peer != "n2":
            network.cut("n2", peer)

    # 3. Validate the expected condition
    assert nodes["n0"].propose({"msg_id": "m1"}) is not None
    # 4. Validate the expected condition
    assert nodes["n2"].last_applied == 0

    # 5. Execute the operation
    network.heal()
    # 6. Execute the operation
    nodes["n0"].send_heartbeats()
    # 7. Validate the expected condition
    assert nodes["n2"].commit_index == 1
    # 8. Validate the expected condition
    assert machines["n2"].applied == [{"msg_id": "m1"}]


def test_follower_cannot_propose():
    """Verify that follower cannot propose."""
    # 0. Update or initialize state
    clock, _, nodes, _ = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Use resources within a scoped context
    with pytest.raises(NotLeaderError):
        nodes["n1"].propose({"msg_id": "m1"})


def test_commands_apply_in_order_on_every_replica():
    """Verify that commands apply in order on every replica."""
    # 0. Update or initialize state
    clock, _, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Iterate through the items
    for index in range(3):
        assert nodes["n0"].propose({"msg_id": f"m{index}"}) is not None

    # 3. Execute the operation
    nodes["n0"].send_heartbeats()
    # 4. Update or initialize state
    expected = [{"msg_id": "m0"}, {"msg_id": "m1"}, {"msg_id": "m2"}]
    # 5. Iterate through the items
    for machine in machines.values():
        assert machine.applied == expected


def test_new_leader_keeps_committed_entries():
    """Verify that new leader keeps committed entries."""
    # 0. Update or initialize state
    clock, network, nodes, machines = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Validate the expected condition
    assert nodes["n0"].propose({"msg_id": "m1"}) is not None
    # 3. Execute the operation
    nodes["n0"].send_heartbeats()

    # 4. Execute the operation
    network.unregister("n0")
    # 5. Execute the operation
    clock.advance(1.0)
    # 6. Execute the operation
    nodes["n2"].tick()
    # 7. Validate the expected condition
    assert nodes["n2"].role is Role.LEADER
    # 8. Validate the expected condition
    assert nodes["n2"].propose({"msg_id": "m2"}) is not None
    # 9. Execute the operation
    nodes["n2"].send_heartbeats()

    # 10. Validate the expected condition
    assert machines["n2"].applied == [{"msg_id": "m1"}, {"msg_id": "m2"}]
    # 11. Validate the expected condition
    assert machines["n3"].applied == [{"msg_id": "m1"}, {"msg_id": "m2"}]


def test_duplicate_command_is_deduplicated_by_fsm():
    """Verify that duplicate command is deduplicated by fsm."""
    # 0. Update or initialize state
    clock, _, nodes, machines = cluster(apply_factory=CalendarFSM)
    # 1. Execute the operation
    elect_leader(clock, nodes)

    # 2. Update or initialize state
    first = nodes["n0"].propose(request_command("01J00000000000000000000002"))
    # 3. Update or initialize state
    second = nodes["n0"].propose(request_command("01J00000000000000000000002"))

    # 4. Validate the expected condition
    assert first["deduplicated"] is False
    # 5. Validate the expected condition
    assert second["deduplicated"] is True
    # 6. Validate the expected condition
    assert nodes["n0"].last_applied == 2
    # 7. Validate the expected condition
    assert machines["n0"].applied_index == 1


def test_status_includes_last_applied():
    """Verify that status includes last applied."""
    # 0. Update or initialize state
    clock, _, nodes, _ = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Execute the operation
    nodes["n0"].propose({"msg_id": "m1"})
    # 3. Validate the expected condition
    assert nodes["n0"].status()["last_applied"] == 1


def test_malformed_sequence_cannot_wedge_the_committed_log():
    """Verify that malformed sequence cannot wedge the committed log."""
    # 0. Update or initialize state
    clock, _, nodes, machines = cluster(apply_factory=CalendarState)
    # 1. Execute the operation
    elect_leader(clock, nodes)

    # 2. Update or initialize state
    poisoned = request_command("01J00000000000000000000061")
    # 3. Update or initialize state
    poisoned["sequence"] = float("inf")
    # 4. Update or initialize state
    rejected = nodes["n0"].propose(poisoned)

    # 5. Validate the expected condition
    assert rejected["code"] == 422
    # 6. Validate the expected condition
    assert nodes["n0"].commit_index == 1
    # 7. Validate the expected condition
    assert nodes["n0"].last_applied == 1

    # 8. Update or initialize state
    applied = nodes["n0"].propose(request_command("01J00000000000000000000062"))
    # 9. Validate the expected condition
    assert applied["code"] == 200
    # 10. Validate the expected condition
    assert nodes["n0"].last_applied == 2
    # 11. Validate the expected condition
    assert machines["n0"].fsm.events

    # 12. Execute the operation
    nodes["n0"].send_heartbeats()
    # 13. Iterate through the items
    for node_id, node in nodes.items():
        assert node.last_applied == 2
        assert machines[node_id].fsm.events
