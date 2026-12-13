"""Tests for the transport seam of a Raft replica."""
from server.ray_app.consensus.node import Role
from server.ray_app.consensus.transport import InMemoryNetwork
from server.ray_app.raft_actor import RaftReplica
from server.ray_app.raft_transport import RayTransport


def test_replica_uses_injected_in_memory_transport(tmp_path):
    """Verify that replicas communicate through an injected in-memory transport."""
    network = InMemoryNetwork()
    replicas = [
        RaftReplica(
            node_id,
            [peer for peer in ("n0", "n1") if peer != node_id],
            str(tmp_path / f"{node_id}.db"),
            transport=network,
        )
        for node_id in ("n0", "n1")
    ]

    try:
        for replica in replicas:
            network.register(replica.node.node_id, replica.handle_message)

        replicas[0].start_election()

        assert replicas[0].node.transport is network
        assert replicas[0].node.role is Role.LEADER
        assert replicas[1].node.leader_id == "n0"
    finally:
        for replica in replicas:
            replica.close()


def test_replica_defaults_to_ray_transport(tmp_path):
    """Verify that omitting the transport preserves the Ray-backed default."""
    replica = RaftReplica("n0", [], str(tmp_path / "n0.db"))

    try:
        assert isinstance(replica.node.transport, RayTransport)
    finally:
        replica.close()
