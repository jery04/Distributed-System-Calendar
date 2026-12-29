"""Tests raft pre vote behavior and its edge cases."""
import random  # Imports random for implementation support

from server.ray_app.consensus.clock import FakeClock  # Imports FakeClock from server.ray_app.consensus.clock for implementation support
from server.ray_app.consensus.messages import AppendEntries, LogEntry, PreVote  # Imports AppendEntries, LogEntry, PreVote from server.ray_app.consensus.messages for implementation support
from server.ray_app.consensus.node import RaftNode, Role  # Imports RaftNode, Role from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.storage import SQLiteStorage  # Imports SQLiteStorage from server.ray_app.consensus.storage for implementation support
from server.ray_app.consensus.transport import InMemoryNetwork  # Imports InMemoryNetwork from server.ray_app.consensus.transport for implementation support


def cluster(size: int = 5):
    """Create a test cluster with the specified replica configuration."""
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
            election_timeout=(0.2, 0.2),
            heartbeat_interval=0.05,
            random_source=random.Random(index),
        )
        nodes[node_id] = node
        network.register(node_id, node.handle_message)
    # 4. Return the prepared result
    return clock, network, nodes


def elect_leader(clock, nodes, leader_id: str = "n0"):
    """Elect leader."""
    # 0. Execute the operation
    clock.advance(1.0)
    # 1. Execute the operation
    nodes[leader_id].tick()
    # 2. Validate the expected condition
    assert nodes[leader_id].role is Role.LEADER
    # 3. Return the prepared result
    return nodes[leader_id]


def send_heartbeat(node, term: int = 1, leader_id: str = "n0"):
    """Send heartbeat."""
    # 0. Return the prepared result
    return node.handle_append_entries(
        AppendEntries(
            term=term,
            leader_id=leader_id,
            prev_log_index=node.log.last_index,
            prev_log_term=node.log.last_term,
            entries=[],
            leader_commit=node.commit_index,
        )
    )


def replace_with_restarted_node(network, nodes, node_id, term, path):
    """Replace a replica with a restarted node in the test cluster."""
    # 0. Execute the operation
    network.unregister(node_id)
    # 1. Update or initialize state
    storage = SQLiteStorage(path)
    # 2. Execute the operation
    storage.save_meta(term, "n0")
    # 3. Update or initialize state
    peers = [peer for peer in nodes if peer != node_id]
    # 4. Update or initialize state
    node = RaftNode(
        node_id,
        peers,
        network,
        clock=nodes[node_id].clock,
        election_timeout=(0.2, 0.2),
        heartbeat_interval=0.05,
        random_source=random.Random(99),
        storage=storage,
    )
    # 5. Update or initialize state
    nodes[node_id] = node
    # 6. Execute the operation
    network.register(node_id, node.handle_message)
    # 7. Return the prepared result
    return node, storage


def test_pre_vote_quorum_is_required_before_incrementing_term():
    """Verify that pre vote quorum is required before incrementing term."""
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
    # 6. Validate the expected condition
    assert nodes["n1"].current_term == 0
    # 7. Validate the expected condition
    assert nodes["n1"].voted_for is None

    # 8. Execute the operation
    network.heal()
    # 9. Execute the operation
    clock.advance(1.0)
    # 10. Execute the operation
    nodes["n0"].tick()
    # 11. Validate the expected condition
    assert nodes["n0"].role is Role.LEADER
    # 12. Validate the expected condition
    assert nodes["n0"].current_term == 1


def test_pre_vote_does_not_mutate_voter_term_or_vote():
    """Verify that pre vote does not mutate voter term or vote."""
    # 0. Update or initialize state
    _, _, nodes = cluster()
    # 1. Update or initialize state
    voter = nodes["n1"]
    # 2. Update or initialize state
    voter.current_term = 4
    # 3. Update or initialize state
    voter.voted_for = "n2"

    # 4. Update or initialize state
    response = voter.handle_message(
        PreVote(
            prospective_term=5,
            candidate_id="n0",
            last_log_index=0,
            last_log_term=0,
        )
    )

    # 5. Validate the expected condition
    assert response.vote_granted is True
    # 6. Validate the expected condition
    assert voter.current_term == 4
    # 7. Validate the expected condition
    assert voter.voted_for == "n2"


def test_voter_refuses_pre_vote_during_the_leader_lease():
    """Verify that voter refuses pre vote during the leader lease."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Execute the operation
    elect_leader(clock, nodes)
    # 2. Update or initialize state
    follower = nodes["n1"]
    # 3. Update or initialize state
    request = PreVote(
        prospective_term=2,
        candidate_id="n2",
        last_log_index=0,
        last_log_term=0,
    )

    # 4. Update or initialize state
    denied = follower.handle_message(request)
    # 5. Validate the expected condition
    assert denied.vote_granted is False

    # 6. Execute the operation
    clock.advance(0.21)
    # 7. Update or initialize state
    granted = follower.handle_message(request)
    # 8. Validate the expected condition
    assert granted.vote_granted is True


def test_leader_refuses_pre_vote():
    """Verify that leader refuses pre vote."""
    # 0. Update or initialize state
    clock, _, nodes = cluster()
    # 1. Update or initialize state
    leader = elect_leader(clock, nodes)

    # 2. Update or initialize state
    response = leader.handle_message(
        PreVote(
            prospective_term=2,
            candidate_id="n1",
            last_log_index=0,
            last_log_term=0,
        )
    )

    # 3. Validate the expected condition
    assert response.vote_granted is False
    # 4. Validate the expected condition
    assert leader.role is Role.LEADER


def test_pre_vote_requires_an_up_to_date_candidate_log():
    """Verify that pre vote requires an up to date candidate log."""
    # 0. Update or initialize state
    _, _, nodes = cluster()
    # 1. Update or initialize state
    voter = nodes["n1"]
    # 2. Execute the operation
    voter.log.append(LogEntry(index=1, term=2, command={"msg_id": "m1"}))

    # 3. Update or initialize state
    response = voter.handle_message(
        PreVote(
            prospective_term=3,
            candidate_id="n0",
            last_log_index=0,
            last_log_term=1,
        )
    )

    # 4. Validate the expected condition
    assert response.vote_granted is False


def test_isolated_replica_does_not_depose_a_healthy_leader():
    """Verify that isolated replica does not depose a healthy leader."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Update or initialize state
    leader = elect_leader(clock, nodes)
    # 2. Iterate through the items
    for peer in ("n1", "n3", "n4"):
        network.cut("n2", peer)

    # 3. Execute the operation
    clock.advance(0.21)
    # 4. Execute the operation
    nodes["n2"].tick()

    # 5. Validate the expected condition
    assert nodes["n2"].role is Role.PRE_CANDIDATE
    # 6. Validate the expected condition
    assert nodes["n2"].current_term == 1
    # 7. Validate the expected condition
    assert leader.role is Role.LEADER
    # 8. Validate the expected condition
    assert leader.current_term == 1


def test_restarted_replica_does_not_depose_a_healthy_leader(tmp_path):
    """Verify that restarted replica does not depose a healthy leader."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Update or initialize state
    leader = elect_leader(clock, nodes)
    # 2. Update or initialize state
    restarted, storage = replace_with_restarted_node(
        network, nodes, "n2", 1, tmp_path / "n2.db"
    )
    # 3. Handle guarded operations and failures
    try:
        clock.advance(0.21)
        for peer in ("n1", "n3", "n4"):
            send_heartbeat(nodes[peer])
        restarted.tick()

        assert restarted.role is Role.PRE_CANDIDATE
        assert restarted.current_term == 1
        assert leader.role is Role.LEADER
        assert leader.current_term == 1
    finally:
        storage.close()


def test_restarted_replica_with_a_higher_term_does_not_depose_a_healthy_leader(
    tmp_path,
):
    """Verify that restarted replica with a higher term does not depose a healthy leader."""
    # 0. Update or initialize state
    clock, network, nodes = cluster()
    # 1. Update or initialize state
    leader = elect_leader(clock, nodes)
    # 2. Update or initialize state
    restarted, storage = replace_with_restarted_node(
        network, nodes, "n2", 5, tmp_path / "n2.db"
    )
    # 3. Handle guarded operations and failures
    try:
        clock.advance(0.21)
        for peer in ("n1", "n3", "n4"):
            send_heartbeat(nodes[peer])
        restarted.tick()

        assert restarted.role is Role.PRE_CANDIDATE
        assert restarted.current_term == 5
        assert leader.role is Role.LEADER
        assert leader.current_term == 1
    finally:
        storage.close()
