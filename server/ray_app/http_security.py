"""Security headers and bounded request bodies shared by HTTP services."""

import json  # Imports json for implementation support
import os  # Imports os for implementation support
from typing import Any, List, Optional, Tuple  # Imports Any, List, Optional, Tuple from typing for implementation support

DEFAULT_MAX_REQUEST_BYTES = 64 * 1024
ENV_MAX_REQUEST_BYTES = "SDCAL_MAX_REQUEST_BYTES"

SECURITY_HEADERS: Tuple[Tuple[bytes, bytes], ...] = (
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"referrer-policy", b"no-referrer"),
    (b"cache-control", b"no-store"),
    (b"permissions-policy", b"geolocation=(), microphone=(), camera=()"),
)


def max_request_bytes_from_environment(
    default: int = DEFAULT_MAX_REQUEST_BYTES,
    env_name: str = ENV_MAX_REQUEST_BYTES,
    environ: Optional[Any] = None,
) -> int:
    """Read a positive request-size limit from the environment."""
    # 0. Update or initialize state
    env = os.environ if environ is None else environ
    # 1. Update or initialize state
    raw = env.get(env_name)
    # 2. Apply conditional handling
    if raw is None or not str(raw).strip():
        return default
    # 3. Handle guarded operations and failures
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    # 4. Return the prepared result
    return value if value > 0 else default


class SecurityMiddleware:
    """Enforce a request body limit and add defensive response headers.

    The body is buffered only up to ``max_body_bytes``. Requests whose
    ``Content-Length`` or streamed body exceeds the limit receive a 413 without
    entering the application.
    """

    # 0. Define a supporting implementation
    def __init__(
        self,
        app: Any,
        max_body_bytes: int = DEFAULT_MAX_REQUEST_BYTES,
    ) -> None:
        """Wrap ``app`` with the configured body limit."""
        # 0. Apply conditional handling
        if not isinstance(max_body_bytes, int) or max_body_bytes <= 0:
            raise ValueError("max_body_bytes must be a positive integer")
        # 1. Update or initialize state
        self.app = app
        # 2. Update or initialize state
        self.max_body_bytes = max_body_bytes

    # 1. Define an asynchronous supporting implementation
    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        """Filter non-HTTP scopes and enforce limits on HTTP requests."""
        # 0. Apply conditional handling
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        # 1. Update or initialize state
        declared = _content_length(scope)
        # 2. Apply conditional handling
        if declared is not None and declared > self.max_body_bytes:
            await _send_error(send, 413, "request_too_large")
            return

        # 3. Update or initialize typed state
        chunks: List[bytes] = []
        # 4. Update or initialize state
        total = 0
        # 5. Update or initialize state
        more_body = True
        # 6. Repeat while the condition holds
        while more_body:
            message = await receive()
            message_type = message.get("type")
            if message_type == "http.disconnect":
                return
            chunk = message.get("body", b"")
            total += len(chunk)
            if total > self.max_body_bytes:
                await _send_error(send, 413, "request_too_large")
                return
            if chunk:
                chunks.append(chunk)
            more_body = bool(message.get("more_body", False))
        # 7. Update or initialize state
        body = b"".join(chunks)

        # 8. Update or initialize state
        delivered = False

        # 9. Define an asynchronous supporting implementation
        async def replay_receive() -> dict:
            """Deliver the buffered body once, then pass through disconnects."""
            # 0. Process the next implementation step
            nonlocal delivered
            # 1. Apply conditional handling
            if not delivered:
                delivered = True
                return {
                    "type": "http.request",
                    "body": body,
                    "more_body": False,
                }
            # 2. Return the prepared result
            return await receive()

        # 10. Define an asynchronous supporting implementation
        async def send_with_headers(message: dict) -> None:
            """Inject security headers on response start."""
            # 0. Apply conditional handling
            if message.get("type") == "http.response.start":
                headers = list(message.get("headers", []))
                present = {
                    name.lower() for name, _value in headers
                }
                for name, value in SECURITY_HEADERS:
                    if name not in present:
                        headers.append((name, value))
                if scope.get("scheme") == "https" and b"strict-transport-security" not in present:
                    headers.append(
                        (
                            b"strict-transport-security",
                            b"max-age=31536000; includeSubDomains",
                        )
                    )
                message = {**message, "headers": headers}
            # 1. Execute the operation
            await send(message)

        # 11. Execute the operation
        await self.app(scope, replay_receive, send_with_headers)


def _content_length(scope: dict) -> Optional[int]:
    """Parse a strict non-negative Content-Length header when present."""
    # 0. Iterate through the items
    for name, value in scope.get("headers", []):
        if name.lower() == b"content-length":
            try:
                parsed = int(value.decode("ascii"))
            except (UnicodeDecodeError, ValueError):
                return None
            return parsed if parsed >= 0 else None
    # 1. Return the prepared result
    return None


async def _send_error(send: Any, status: int, reason: str) -> None:
    """Send a minimal JSON error response with security headers."""
    # 0. Update or initialize state
    body = json.dumps({"detail": {"reason": reason}}).encode("utf-8")
    # 1. Update or initialize state
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
        *SECURITY_HEADERS,
    ]
    # 2. Execute the operation
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": headers,
        }
    )
    # 3. Execute the operation
    await send({"type": "http.response.body", "body": body})
