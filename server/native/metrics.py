"""Lightweight in-process metrics for one native replica."""

import math  # Imports math for implementation support
import threading  # Imports threading for implementation support
from typing import Any, Dict, List, Optional  # Imports Any, Dict, List, Optional from typing for implementation support


def _summary(values: List[float]) -> Dict[str, Any]:
    """Summarize a list of seconds with nearest-rank percentiles."""
    # 0. Apply conditional handling
    if not values:
        return {"count": 0, "p50": 0.0, "p99": 0.0, "max": 0.0}
    # 1. Update or initialize state
    ordered = sorted(values)

    # 2. Define a supporting implementation
    def percentile(fraction: float) -> float:
        """Describe what percentile function does.
        """
        # 0. Update or initialize state
        rank = max(1, math.ceil(fraction * len(ordered)))
        # 1. Return the prepared result
        return ordered[rank - 1]

    # 3. Return the prepared result
    return {
        "count": len(ordered),
        "p50": percentile(0.50),
        "p99": percentile(0.99),
        "max": ordered[-1],
    }


class ReplicaMetrics:
    """Collect tick, lock-wait and consensus-transition metrics."""

    # 0. Define a supporting implementation
    def __init__(self) -> None:
        """Initialize empty metric series."""
        # 0. Update or initialize state
        self._lock = threading.Lock()
        # 1. Update or initialize typed state
        self._tick_total: List[float] = []
        # 2. Update or initialize typed state
        self._tick_wait: List[float] = []
        # 3. Update or initialize typed state
        self._tick_held: List[float] = []
        # 4. Update or initialize typed state
        self._rpc_wait: List[float] = []
        # 5. Update or initialize typed state
        self._heartbeat_gaps: List[float] = []
        # 6. Update or initialize state
        self.term_changes = 0
        # 7. Update or initialize state
        self.leader_changes = 0
        # 8. Update or initialize typed state
        self.term: Optional[int] = None
        # 9. Update or initialize typed state
        self.leader_id: Optional[str] = None
        # 10. Update or initialize typed state
        self.role: Optional[str] = None
        # 11. Update or initialize state
        self._observed = False

    # 1. Define a supporting implementation
    def record_tick(self, wait: float, held: float, total: float) -> None:
        """Record one tick's lock wait, lock-held time and wall duration."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._tick_wait.append(wait)
            self._tick_held.append(held)
            self._tick_total.append(total)

    # 2. Define a supporting implementation
    def record_rpc_wait(self, wait: float) -> None:
        """Record how long an incoming RPC waited for the consensus lock."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._rpc_wait.append(wait)

    # 3. Define a supporting implementation
    def record_heartbeat_gap(self, gap: float) -> None:
        """Record the time between two consecutive AppendEntries arrivals."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._heartbeat_gaps.append(gap)

    # 4. Define a supporting implementation
    def observe(self, term: int, leader_id: Optional[str], role: str) -> None:
        """Observe consensus state and count term or leader transitions."""
        # 0. Use resources within a scoped context
        with self._lock:
            if self._observed and term != self.term:
                self.term_changes += 1
            if self._observed and leader_id != self.leader_id:
                self.leader_changes += 1
            self.term = term
            self.leader_id = leader_id
            self.role = role
            self._observed = True

    # 5. Define a supporting implementation
    def reset(self) -> None:
        """Clear samples and counters while keeping the current state baseline."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._tick_total.clear()
            self._tick_wait.clear()
            self._tick_held.clear()
            self._rpc_wait.clear()
            self._heartbeat_gaps.clear()
            self.term_changes = 0
            self.leader_changes = 0

    # 6. Define a supporting implementation
    def snapshot(self, transport_errors: int = 0) -> Dict[str, Any]:
        """Return a JSON-serializable snapshot of all metrics."""
        # 0. Use resources within a scoped context
        with self._lock:
            return {
                "tick": _summary(self._tick_total),
                "tick_lock_wait": _summary(self._tick_wait),
                "tick_lock_held": _summary(self._tick_held),
                "rpc_lock_wait": _summary(self._rpc_wait),
                "heartbeat_gap": _summary(self._heartbeat_gaps),
                "term_changes": self.term_changes,
                "leader_changes": self.leader_changes,
                "term": self.term,
                "leader_id": self.leader_id,
                "role": self.role,
                "transport_errors": transport_errors,
            }
