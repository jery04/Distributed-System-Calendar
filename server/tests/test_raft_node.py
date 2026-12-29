"""Tests raft node behavior and its edge cases."""
import random  # Imports random for implementation support

import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.clock import FakeClock  # Imports FakeClock from server.ray_app.consensus.clock for implementation support
from server.ray_app.consensus.messages import AppendEntries, LogEntry, RequestVote  # Imports AppendEntries, LogEntry, RequestVote from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.node import RaftNode, Role  # Imports RaftNode, Role from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.transport import InMemoryNetwork  # Imports InMemoryNetwork from server.ray_app.consensus.transport for implementation support


def cluster(size: int = 5, seed: int = 7):
    """Create a test Raft cluster and its replicas."""
    # 0. Update or initialize state
    clock = FakeClock()
    # 1. Update or initialize state
    network = InMemoryNetwork()
    # 2. Update or initialize state
    nodes = {}
    # 3. Iterate through the items
    for index in range(size):
        node_id = f"n{index}"
        peers = [f"n{other}" for other in range(size) if other != index]
        node = RaftNode(
            node_id,
            peers,
            network,
            clock=clock,
            random_source=random.Random(seed + index),
        )
        nodes[node_id] = node
        network.register(node_id, node.handle_message)
    # 4. Return the prepared result
    return clock, network, nodes


def leaders(nodes):
    """Return IDs of replicas currently reporting the leader role."""
    # 0. Return the prepared result
    return [node for node in nodes.values() if node.role is Role.LEADER]


def test_elects_a_single_leader():
    """Verify that elects a single leader."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Execute the operation
    nodes["n0"].tick()
    # 3. Validate the expected condition
    assert nodes["n0"].role is Role.LEADER
    # 4. Validate the expected condition
    assert nodes["n0"].current_term == 1
    # 5. Validate the expected condition
    assert nodes["n0"].leader_id == "n0"
    # 6. Validate the expected condition
    assert all(node.leader_id == "n0" for node in nodes.values())


def test_only_one_leader_when_every_node_ticks():
    """Verify that only one leader when every node ticks."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Iterate through the items
    for node in nodes.values():
        node.tick()
    # 3. Validate the expected condition
    assert len(leaders(nodes)) == 1


def test_pre_candidate_without_quorum_does_not_change_term():
    """Verify that pre candidate without quorum does not change term."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Iterate through the items
    for peer in ("n2", "n3", "n4"):
        network.cut("n0", peer)
    # 2. Execute the operation
    clock.advance(1.0)
    # 3. Execute the operation
    nodes["n0"].tick()
    # 4. Validate the expected condition
    assert nodes["n0"].role is Role.PRE_CANDIDATE
    # 5. Validate the expected condition
    assert nodes["n0"].current_term == 0


def test_split_vote_is_resolved_after_healing():
    """Verify that split vote is resolved after healing."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Update or initialize state
    ids = list(nodes)
    # 2. Iterate through the items
    for left in range(len(ids)):
        for right in range(left + 1, len(ids)):
            network.cut(ids[left], ids[right])
    # 3. Execute the operation
    clock.advance(1.0)
    # 4. Execute the operation
    nodes["n0"].tick()
    # 5. Execute the operation
    nodes["n1"].tick()
    # 6. Validate the expected condition
    assert nodes["n0"].role is Role.PRE_CANDIDATE
    # 7. Validate the expected condition
    assert nodes["n1"].role is Role.PRE_CANDIDATE
    # 8. Validate the expected condition
    assert nodes["n0"].current_term == 0
    # 9. Validate the expected condition
    assert nodes["n1"].current_term == 0

    # 10. Execute the operation
    network.heal()
    # 11. Execute the operation
    clock.advance(1.0)
    # 12. Execute the operation
    nodes["n0"].tick()
    # 13. Validate the expected condition
    assert nodes["n0"].role is Role.LEADER
    # 14. Validate the expected condition
    assert nodes["n0"].current_term == 1


def test_follower_elects_new_leader_after_leader_failure():
    """Verify that follower elects new leader after leader failure."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Execute the operation
    nodes["n0"].tick()
    # 3. Validate the expected condition
    assert nodes["n0"].role is Role.LEADER

    # 4. Execute the operation
    network.unregister("n0")
    # 5. Execute the operation
    clock.advance(1.0)
    # 6. Execute the operation
    nodes["n1"].tick()
    # 7. Validate the expected condition
    assert nodes["n1"].role is Role.LEADER
    # 8. Validate the expected condition
    assert nodes["n1"].current_term == 2


def test_stale_candidate_is_rejected():
    """Verify that stale candidate is rejected."""
    # 0. Update or initialize state
    _, _, nodes = cluster()
    # 1. Update or initialize state
    follower = nodes["n0"]
    # 2. Execute the operation
    follower.log.append(LogEntry(index=1, term=2, command={"msg_id": "m1"}))
    # 3. Update or initialize state
    response = follower.handle_request_vote(
        RequestVote(term=3, candidate_id="n1", last_log_index=0, last_log_term=0)
    )
    # 4. Validate the expected condition
    assert response.vote_granted is False


def test_voter_grants_once_per_term():
    """Verify that voter grants once per term."""
    # 0. Update or initialize state
    _, _, nodes = cluster()
    # 1. Update or initialize state
    voter = nodes["n2"]
    # 2. Update or initialize state
    first = voter.handle_request_vote(RequestVote(1, "n0", 0, 0))
    # 3. Update or initialize state
    second = voter.handle_request_vote(RequestVote(1, "n1", 0, 0))
    # 4. Validate the expected condition
    assert first.vote_granted is True
    # 5. Validate the expected condition
    assert second.vote_granted is False


def test_leader_steps_down_on_higher_term():
    """Verify that leader steps down on higher term."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Execute the operation
    nodes["n0"].tick()
    # 3. Update or initialize state
    response = nodes["n0"].handle_append_entries(
        AppendEntries(
            term=2,
            leader_id="n1",
            prev_log_index=0,
            prev_log_term=0,
            entries=[],
            leader_commit=0,
        )
    )
    # 4. Validate the expected condition
    assert response.success is True
    # 5. Validate the expected condition
    assert nodes["n0"].role is Role.FOLLOWER
    # 6. Validate the expected condition
    assert nodes["n0"].current_term == 2
    # 7. Validate the expected condition
    assert nodes["n0"].leader_id == "n1"


def test_heartbeat_keeps_followers_passive():
    """Verify that heartbeat keeps followers passive."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Execute the operation
    nodes["n0"].tick()
    # 3. Execute the operation
    clock.advance(0.1)
    # 4. Execute the operation
    nodes["n1"].tick()
    # 5. Validate the expected condition
    assert nodes["n1"].role is Role.FOLLOWER


def test_status_reports_election_state():
    """Verify that status reports election state."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Execute the operation
    nodes["n0"].tick()
    # 3. Update or initialize state
    status = nodes["n0"].status()
    # 4. Validate the expected condition
    assert status["role"] == "leader"
    # 5. Validate the expected condition
    assert status["term"] == 1
    # 6. Validate the expected condition
    assert status["leader_id"] == "n0"


def test_leader_quorum_confirmation_requires_recent_majority_acks():
    """Verify leader only claims quorum after recent majority heartbeats."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Execute the operation
    clock.advance(1.0)
    # 2. Execute the operation
    nodes["n0"].tick()
    # 3. Validate the expected condition
    assert nodes["n0"].status()["quorum_confirmed"] is True
    # 4. Validate the expected condition
    assert nodes["n1"].status()["quorum_confirmed"] is False

    # 5. Iterate through the items
    for peer in ("n2", "n3", "n4"):
        network.cut("n0", peer)
    # 6. Execute the operation
    clock.advance(0.6)
    # 7. Execute the operation
    nodes["n0"].send_heartbeats()
    # 8. Validate the expected condition
    assert nodes["n0"].status()["quorum_confirmed"] is False

    # 9. Execute the operation
    network.heal()
    # 10. Execute the operation
    nodes["n0"].send_heartbeats()
    # 11. Validate the expected condition
    assert nodes["n0"].status()["quorum_confirmed"] is True

    # 12. Execute the operation
    clock.advance(0.6)
    # 13. Validate the expected condition
    assert nodes["n0"].status()["quorum_confirmed"] is False


class FailingStorage:
    """Storage test double that simulates persistence failures."""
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
        # 0. Report the error condition
        raise OSError("disk full")

    # 4. Define a supporting implementation
    def save_snapshot(self, *args, **kwargs):
        """Persist snapshot."""
        # 0. Complete the branch without additional work
        pass

    # 5. Define a supporting implementation
    def load_snapshot(self):
        """Load snapshot."""
        # 0. Return the prepared result
        return None


def test_failed_log_persistence_does_not_leave_a_phantom_entry():
    """Verify that failed log persistence does not leave a phantom entry."""
    # 0. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=FailingStorage(),
    )
    # 1. Execute the operation
    node.start_election()
    # 2. Validate the expected condition
    assert node.role is Role.LEADER

    # 3. Use resources within a scoped context
    with pytest.raises(OSError, match="disk full"):
        node.propose({"msg_id": "m1"})

    # 4. Validate the expected condition
    assert node.log.last_index == 0


def test_failed_replication_persistence_does_not_mutate_the_follower_log():
    """Verify that failed replication persistence does not mutate the follower log."""
    # 0. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=FailingStorage(),
    )
    # 1. Update or initialize state
    message = AppendEntries(
        term=1,
        leader_id="n1",
        prev_log_index=0,
        prev_log_term=0,
        entries=[LogEntry(index=1, term=1, command={"msg_id": "m1"})],
        leader_commit=0,
    )

    # 2. Use resources within a scoped context
    with pytest.raises(OSError, match="disk full"):
        node.handle_append_entries(message)

    # 3. Validate the expected condition
    assert node.log.last_index == 0
    # 4. Validate the expected condition
    assert node.commit_index == 0


def test_failed_replication_persistence_keeps_the_previous_suffix():
    """Verify that failed replication persistence keeps the previous suffix."""
    # 0. Update or initialize state
    node = RaftNode(
        "n0",
        [],
        InMemoryNetwork(),
        clock=FakeClock(),
        storage=FailingStorage(),
    )
    # 1. Execute the operation
    node.log.append(LogEntry(index=1, term=1, command={"msg_id": "old"}))
    # 2. Update or initialize state
    message = AppendEntries(
        term=2,
        leader_id="n1",
        prev_log_index=0,
        prev_log_term=0,
        entries=[LogEntry(index=1, term=2, command={"msg_id": "new"})],
        leader_commit=0,
    )

    # 3. Use resources within a scoped context
    with pytest.raises(OSError, match="disk full"):
        node.handle_append_entries(message)

    # 4. Validate the expected condition
    assert [entry.command["msg_id"] for entry in node.log.entries] == ["old"]
