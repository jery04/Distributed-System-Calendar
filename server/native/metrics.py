"""Lightweight in-process metrics for one native replica."""

import math
import threading
from typing import Any, Dict, List, Optional


def _summary(values: List[float]) -> Dict[str, Any]:
    """Summarize a list of seconds with nearest-rank percentiles."""
    if not values:
        return {"count": 0, "p50": 0.0, "p99": 0.0, "max": 0.0}
    ordered = sorted(values)

    def percentile(fraction: float) -> float:
        rank = max(1, math.ceil(fraction * len(ordered)))
        return ordered[rank - 1]

    return {
        "count": len(ordered),
        "p50": percentile(0.50),
        "p99": percentile(0.99),
        "max": ordered[-1],
    }


class ReplicaMetrics:
    """Collect tick, lock-wait and consensus-transition metrics."""

    def __init__(self) -> None:
        """Initialize empty metric series."""
        self._lock = threading.Lock()
        self._tick_total: List[float] = []
        self._tick_wait: List[float] = []
        self._tick_held: List[float] = []
        self._rpc_wait: List[float] = []
        self._heartbeat_gaps: List[float] = []
        self.term_changes = 0
        self.leader_changes = 0
        self.term: Optional[int] = None
        self.leader_id: Optional[str] = None
        self.role: Optional[str] = None
        self._observed = False

    def record_tick(self, wait: float, held: float, total: float) -> None:
        """Record one tick's lock wait, lock-held time and wall duration."""
        with self._lock:
            self._tick_wait.append(wait)
            self._tick_held.append(held)
            self._tick_total.append(total)

    def record_rpc_wait(self, wait: float) -> None:
        """Record how long an incoming RPC waited for the consensus lock."""
        with self._lock:
            self._rpc_wait.append(wait)

    def record_heartbeat_gap(self, gap: float) -> None:
        """Record the time between two consecutive AppendEntries arrivals."""
        with self._lock:
            self._heartbeat_gaps.append(gap)

    def observe(self, term: int, leader_id: Optional[str], role: str) -> None:
        """Observe consensus state and count term or leader transitions."""
        with self._lock:
            if self._observed and term != self.term:
                self.term_changes += 1
            if self._observed and leader_id != self.leader_id:
                self.leader_changes += 1
            self.term = term
            self.leader_id = leader_id
            self.role = role
            self._observed = True

    def reset(self) -> None:
        """Clear samples and counters while keeping the current state baseline."""
        with self._lock:
            self._tick_total.clear()
            self._tick_wait.clear()
            self._tick_held.clear()
            self._rpc_wait.clear()
            self._heartbeat_gaps.clear()
            self.term_changes = 0
            self.leader_changes = 0

    def snapshot(self, transport_errors: int = 0) -> Dict[str, Any]:
        """Return a JSON-serializable snapshot of all metrics."""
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
