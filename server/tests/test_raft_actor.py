"""Tests for the transport seam of a Raft replica."""
import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.node import Role  # Imports Role from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.transport import InMemoryNetwork  # Imports InMemoryNetwork from server.ray_app.consensus.transport for implementation support
from server.ray_app.raft_actor import RaftReplica  # Imports RaftReplica from server.ray_app.raft_actor for implementation support


def test_replica_uses_injected_in_memory_transport(tmp_path):
    """Verify that replicas communicate through an injected in-memory transport."""
    # 0. Update or initialize state
    network = InMemoryNetwork()
    # 1. Update or initialize state
    replicas = [
        RaftReplica(
            node_id,
            [peer for peer in ("n0", "n1") if peer != node_id],
            str(tmp_path / f"{node_id}.db"),
            transport=network,
        )
        for node_id in ("n0", "n1")
    ]

    # 2. Handle guarded operations and failures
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


def test_replica_requires_an_explicit_transport(tmp_path):
    """Verify that a replica refuses to start without an injected transport."""
    # 0. Use resources within a scoped context
    with pytest.raises(ValueError, match="transport"):
        RaftReplica("n0", [], str(tmp_path / "n0.db"))


class _ExpiredState:
    """Minimal state double that always reports expired proposals."""

    # 0. Define a supporting implementation
    def apply(self, command):
        """Apply a command and return a successful result."""
        # 0. Return the prepared result
        return {"ok": True}

    # 1. Define a supporting implementation
    def snapshot(self):
        """Return an empty durable snapshot."""
        # 0. Return the prepared result
        return b"{}"

    # 2. Define a supporting implementation
    def restore(self, data):
        """Restore from a snapshot without changing state."""
        # 0. Return the prepared result
        return None

    # 3. Define a supporting implementation
    def has_expired_events(self, now):
        """Always report an expired proposal for the test."""
        # 0. Return the prepared result
        return True


def test_leader_without_quorum_does_not_append_evaluate_entries(
    tmp_path, monkeypatch
):
    """Verify an isolated leader does not grow its log with EVALUATE retries."""
    # 0. Update or initialize state
    now = [100.0]
    # 1. Execute the operation
    monkeypatch.setattr(
        "server.ray_app.raft_actor.time.monotonic", lambda: now[0]
    )
    # 2. Update or initialize state
    network = InMemoryNetwork()
    # 3. Update or initialize state
    replicas = [
        RaftReplica(
            node_id,
            [peer for peer in ("n0", "n1") if peer != node_id],
            str(tmp_path / f"{node_id}.db"),
            state_factory=_ExpiredState,
            transport=network,
        )
        for node_id in ("n0", "n1")
    ]
    # 4. Handle guarded operations and failures
    try:
        for replica in replicas:
            network.register(replica.node.node_id, replica.handle_message)

        replicas[0].start_election()
        assert replicas[0].node.role is Role.LEADER
        assert replicas[0].node.status()["quorum_confirmed"] is True

        network.cut("n0", "n1")
        now[0] += 2.0
        initial_last_index = replicas[0].node.log.last_index
        for _ in range(3):
            replicas[0].tick()
            now[0] += 2.0

        assert replicas[0].node.status()["quorum_confirmed"] is False
        assert replicas[0].node.log.last_index == initial_last_index
        assert not any(
            entry.command.get("type") == "EVALUATE"
            for entry in replicas[0].node.log.entries
        )

        network.heal()
        replicas[0].tick()
        assert any(
            entry.command.get("type") == "EVALUATE"
            and entry.index <= replicas[0].node.commit_index
            for entry in replicas[0].node.log.entries
        )
    finally:
        for replica in replicas:
            replica.close()
