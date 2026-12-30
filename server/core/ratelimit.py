"""Small in-process rate limiter for the unauthenticated auth endpoints."""

import os  # Imports os for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
from typing import Dict, Optional, Tuple  # Imports Dict, Optional, Tuple from typing for implementation support

DEFAULT_LIMIT = 30
DEFAULT_WINDOW_SECONDS = 60.0
MAX_TRACKED_KEYS = 10_000


class SlidingWindowLimiter:
    """Fixed-window counter per key with a bounded amount of memory."""

    # 0. Define a supporting implementation
    def __init__(
        self, limit: int = DEFAULT_LIMIT, window_seconds: float = DEFAULT_WINDOW_SECONDS
    ) -> None:
        """Initialize the instance and its required state."""
        # 0. Apply conditional handling
        if limit < 1:
            raise ValueError("rate limit must be at least 1")
        # 1. Apply conditional handling
        if window_seconds <= 0:
            raise ValueError("rate window must be positive")
        # 2. Update or initialize state
        self.limit = limit
        # 3. Update or initialize state
        self.window_seconds = window_seconds
        # 4. Update or initialize typed state
        self._hits: Dict[str, Tuple[float, int]] = {}
        # 5. Update or initialize state
        self._lock = threading.Lock()

    # 1. Define a supporting implementation
    def allow(self, key: str) -> bool:
        """Check whether the key is still within its request limit."""
        # 0. Update or initialize state
        now = time.monotonic()
        # 1. Use resources within a scoped context
        with self._lock:
            started, count = self._hits.get(key, (now, 0))
            if now - started >= self.window_seconds:
                started, count = now, 0
            count += 1
            self._hits[key] = (started, count)
            if len(self._hits) > MAX_TRACKED_KEYS:
                self._prune(now, keep=key)
            return count <= self.limit

    # 2. Define a supporting implementation
    def _prune(self, now: float, keep: Optional[str] = None) -> None:
        """Remove expired keys, then evict the oldest buckets above the cap."""
        # 0. Update or initialize state
        expired = [
            key
            for key, (started, _count) in self._hits.items()
            if now - started >= self.window_seconds
        ]
        # 1. Iterate through the items
        for key in expired:
            self._hits.pop(key, None)
        # 2. Repeat while the condition holds
        while len(self._hits) > MAX_TRACKED_KEYS:
            candidates = [
                (started, key)
                for key, (started, _count) in self._hits.items()
                if key != keep
            ]
            if not candidates:
                break
            _started, oldest = min(candidates)
            self._hits.pop(oldest, None)


def _positive_int(value: Optional[str], default: int) -> int:
    """Parse a positive integer environment value or use the supplied default."""
    # 0. Handle guarded operations and failures
    try:
        parsed = int(value) if value is not None else default
    except (TypeError, ValueError):
        return default
    # 1. Return the prepared result
    return parsed if parsed > 0 else default


def _positive_float(value: Optional[str], default: float) -> float:
    """Parse a positive floating-point environment value or use the supplied default."""
    # 0. Handle guarded operations and failures
    try:
        parsed = float(value) if value is not None else default
    except (TypeError, ValueError):
        return default
    # 1. Return the prepared result
    return parsed if parsed > 0 else default


def limiter_from_environment() -> SlidingWindowLimiter:
    """Create a rate limiter from the configured environment values."""
    # 0. Return the prepared result
    return SlidingWindowLimiter(
        limit=_positive_int(os.environ.get("SDCAL_AUTH_RATE_LIMIT"), DEFAULT_LIMIT),
        window_seconds=_positive_float(
            os.environ.get("SDCAL_AUTH_RATE_WINDOW_S"), DEFAULT_WINDOW_SECONDS
        ),
    )
