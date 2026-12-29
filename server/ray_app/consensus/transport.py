"""Transport abstraction for Raft RPCs."""

from typing import Any, Callable, Dict, Iterable, Optional, Set, Tuple  # Imports Any, Callable, Dict, Iterable, Optional, Set, Tuple from typing for implementation support


class TransportError(Exception):
    """Raised when a message cannot be delivered."""


class InMemoryNetwork:
    """Synchronous message bus with controllable cuts between nodes."""

    # 0. Define a supporting implementation
    def __init__(self) -> None:
        """Initialize the instance and its required state."""
        # 0. Update or initialize typed state
        self._handlers: Dict[str, Callable[[Any], Any]] = {}
        # 1. Update or initialize typed state
        self._cuts: Set[Tuple[str, str]] = set()

    # 1. Define a supporting implementation
    def register(self, node_id: str, handler: Callable[[Any], Any]) -> None:
        """Register the handler or identity for the requested operation."""
        # 0. Apply conditional handling
        if node_id in self._handlers:
            raise ValueError(f"raft: node {node_id!r} already registered")
        # 1. Update or initialize state
        self._handlers[node_id] = handler

    # 2. Define a supporting implementation
    def unregister(self, node_id: str) -> None:
        """Remove the handler or identity registered for the requested operation."""
        # 0. Execute the operation
        self._handlers.pop(node_id, None)

    # 3. Define a supporting implementation
    def nodes(self) -> Iterable[str]:
        """Return the IDs of nodes currently registered with the network."""
        # 0. Return the prepared result
        return tuple(self._handlers)

    # 4. Define a supporting implementation
    def send(self, source: str, target: str, message: Any) -> Any:
        """Deliver ``message`` from ``source`` to ``target`` and return its reply."""
        # 0. Apply conditional handling
        if self._blocked(source, target):
            raise TransportError(f"raft: message from {source} to {target} dropped")
        # 1. Update or initialize state
        handler = self._handlers.get(target)
        # 2. Apply conditional handling
        if handler is None:
            raise TransportError(f"raft: unknown node {target!r}")
        # 3. Return the prepared result
        return handler(message)

    # 5. Define a supporting implementation
    def cut(self, a: str, b: str) -> None:
        """Drop every message between ``a`` and ``b`` in both directions."""
        # 0. Execute the operation
        self._cuts.add((a, b))
        # 1. Execute the operation
        self._cuts.add((b, a))

    # 6. Define a supporting implementation
    def heal(self, a: Optional[str] = None, b: Optional[str] = None) -> None:
        """Remove one cut, or every cut when no nodes are given."""
        # 0. Apply conditional handling
        if a is None or b is None:
            self._cuts.clear()
            return
        # 1. Execute the operation
        self._cuts.discard((a, b))
        # 2. Execute the operation
        self._cuts.discard((b, a))

    # 7. Define a supporting implementation
    def _blocked(self, source: str, target: str) -> bool:
        """Check whether the network is blocking messages between the nodes."""
        # 0. Return the prepared result
        return (source, target) in self._cuts
