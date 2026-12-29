"""Defines response codes and client-side handling classifications."""
from enum import IntEnum  # Imports IntEnum from enum for implementation support


class Code(IntEnum):
    """Defines response codes and their client-side handling properties."""
    # 0. Update or initialize state
    OK = 200
    # 1. Update or initialize state
    UNAUTHORIZED = 401
    # 2. Update or initialize state
    FORBIDDEN = 403
    # 3. Update or initialize state
    CONFLICT = 409
    # 4. Update or initialize state
    GONE = 410
    # 5. Update or initialize state
    UNPROCESSABLE = 422
    # 6. Update or initialize state
    TOO_MANY_REQUESTS = 429
    # 7. Update or initialize state
    UNAVAILABLE = 503

    @property
    # 8. Define a supporting implementation
    def is_success(self) -> bool:
        """Report whether this response code indicates success."""
        # 0. Return the prepared result
        return self == Code.OK

    @property
    # 9. Define a supporting implementation
    def is_retryable(self) -> bool:
        """Report whether this response code should be retried."""
        # 0. Return the prepared result
        return self in (Code.UNAVAILABLE, Code.TOO_MANY_REQUESTS)

    @property
    # 10. Define a supporting implementation
    def should_discard(self) -> bool:
        """Report whether the client should discard this command."""
        # 0. Return the prepared result
        return self == Code.GONE

    @property
    # 11. Define a supporting implementation
    def needs_refresh(self) -> bool:
        """Report whether the client should refresh its state."""
        # 0. Return the prepared result
        return self == Code.CONFLICT
