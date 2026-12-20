"""Security headers and bounded request bodies shared by HTTP services."""

import json
import os
from typing import Any, List, Optional, Tuple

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
    env = os.environ if environ is None else environ
    raw = env.get(env_name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


class SecurityMiddleware:
    """Enforce a request body limit and add defensive response headers.

    The body is buffered only up to ``max_body_bytes``. Requests whose
    ``Content-Length`` or streamed body exceeds the limit receive a 413 without
    entering the application.
    """

    def __init__(
        self,
        app: Any,
        max_body_bytes: int = DEFAULT_MAX_REQUEST_BYTES,
    ) -> None:
        """Wrap ``app`` with the configured body limit."""
        if not isinstance(max_body_bytes, int) or max_body_bytes <= 0:
            raise ValueError("max_body_bytes must be a positive integer")
        self.app = app
        self.max_body_bytes = max_body_bytes

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        """Filter non-HTTP scopes and enforce limits on HTTP requests."""
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        declared = _content_length(scope)
        if declared is not None and declared > self.max_body_bytes:
            await _send_error(send, 413, "request_too_large")
            return

        chunks: List[bytes] = []
        total = 0
        more_body = True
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
        body = b"".join(chunks)

        delivered = False

        async def replay_receive() -> dict:
            """Deliver the buffered body once, then pass through disconnects."""
            nonlocal delivered
            if not delivered:
                delivered = True
                return {
                    "type": "http.request",
                    "body": body,
                    "more_body": False,
                }
            return await receive()

        async def send_with_headers(message: dict) -> None:
            """Inject security headers on response start."""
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
            await send(message)

        await self.app(scope, replay_receive, send_with_headers)


def _content_length(scope: dict) -> Optional[int]:
    """Parse a strict non-negative Content-Length header when present."""
    for name, value in scope.get("headers", []):
        if name.lower() == b"content-length":
            try:
                parsed = int(value.decode("ascii"))
            except (UnicodeDecodeError, ValueError):
                return None
            return parsed if parsed >= 0 else None
    return None


async def _send_error(send: Any, status: int, reason: str) -> None:
    """Send a minimal JSON error response with security headers."""
    body = json.dumps({"detail": {"reason": reason}}).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
        *SECURITY_HEADERS,
    ]
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": headers,
        }
    )
    await send({"type": "http.response.body", "body": body})
