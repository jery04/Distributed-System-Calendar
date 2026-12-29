"""Tests raft network behavior and its edge cases."""
import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.transport import InMemoryNetwork, TransportError  # Imports InMemoryNetwork, TransportError from server.ray_app.consensus.transport for implementation support


def test_send_dispatches_to_handler():
    """Verify that send dispatches to handler."""
    # 0. Update or initialize state
    network = InMemoryNetwork()
    # 1. Execute the operation
    network.register("a", lambda message: ("reply", message))
    # 2. Validate the expected condition
    assert network.send("b", "a", "ping") == ("reply", "ping")
    # 3. Validate the expected condition
    assert set(network.nodes()) == {"a"}


def test_unknown_node_raises():
    """Verify that unknown node raises."""
    # 0. Update or initialize state
    network = InMemoryNetwork()
    # 1. Use resources within a scoped context
    with pytest.raises(TransportError):
        network.send("a", "missing", "ping")


def test_register_twice_raises():
    """Verify that register twice raises."""
    # 0. Update or initialize state
    network = InMemoryNetwork()
    # 1. Execute the operation
    network.register("a", lambda message: None)
    # 2. Use resources within a scoped context
    with pytest.raises(ValueError):
        network.register("a", lambda message: None)


def test_cut_drops_both_directions_and_heal_restores():
    """Verify that cut drops both directions and heal restores."""
    # 0. Update or initialize state
    network = InMemoryNetwork()
    # 1. Execute the operation
    network.register("a", lambda message: "a")
    # 2. Execute the operation
    network.register("b", lambda message: "b")
    # 3. Execute the operation
    network.cut("a", "b")
    # 4. Use resources within a scoped context
    with pytest.raises(TransportError):
        network.send("a", "b", "ping")
    # 5. Use resources within a scoped context
    with pytest.raises(TransportError):
        network.send("b", "a", "ping")
    # 6. Execute the operation
    network.heal("a", "b")
    # 7. Validate the expected condition
    assert network.send("a", "b", "ping") == "b"


def test_unregister_removes_node():
    """Verify that unregister removes node."""
    # 0. Update or initialize state
    network = InMemoryNetwork()
    # 1. Execute the operation
    network.register("a", lambda message: None)
    # 2. Execute the operation
    network.unregister("a")
    # 3. Use resources within a scoped context
    with pytest.raises(TransportError):
        network.send("b", "a", "ping")
