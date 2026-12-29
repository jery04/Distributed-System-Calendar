"""Synchronous HTTP transport for native Raft RPCs."""

import math  # Imports math for implementation support
import os  # Imports os for implementation support
import ssl  # Imports ssl for implementation support
import threading  # Imports threading for implementation support
import time  # Imports time for implementation support
import urllib.parse  # Imports urllib.parse for implementation support
import urllib.request  # Imports urllib.request for implementation support
from typing import Any, Dict, Mapping, Optional  # Imports Any, Dict, Mapping, Optional from typing for implementation support

from server.ray_app.consensus.codec import CodecError, decode, encode  # Imports CodecError, decode, encode from server.ray_app.consensus.codec for implementation support
from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support

from .auth import (  # Imports ENV_INTERNAL_TOKEN, INTERNAL_TOKEN_HEADER, normalize_internal_token from auth for implementation support
    ENV_INTERNAL_TOKEN,
    INTERNAL_TOKEN_HEADER,
    normalize_internal_token,
)
from .tls import create_client_ssl_context  # Imports create_client_ssl_context from tls for implementation support

DEFAULT_TIMEOUT = 0.1
DEFAULT_FAILURE_THRESHOLD = 2
DEFAULT_FAILURE_COOLDOWN = 0.5
DEFAULT_MESSAGE_PATH = "/message"

ENV_TIMEOUT = "SDCAL_RAFT_TRANSPORT_TIMEOUT"
ENV_FAILURE_THRESHOLD = "SDCAL_RAFT_TRANSPORT_FAILURE_THRESHOLD"
ENV_FAILURE_COOLDOWN = "SDCAL_RAFT_TRANSPORT_FAILURE_COOLDOWN"


class NativeTransport:
    """Deliver versioned Raft messages to peer replicas over HTTP."""

    # 0. Define a supporting implementation
    def __init__(
        self,
        peers: Optional[Mapping[str, str]] = None,
        timeout: float = DEFAULT_TIMEOUT,
        failure_threshold: int = DEFAULT_FAILURE_THRESHOLD,
        failure_cooldown: float = DEFAULT_FAILURE_COOLDOWN,
        message_path: str = DEFAULT_MESSAGE_PATH,
        internal_token: Optional[str] = None,
        ca_file: Any = None,
        cert_file: Any = None,
        key_file: Any = None,
        ssl_context: Optional[ssl.SSLContext] = None,
    ) -> None:
        """Validate the peer map and the failure policy."""
        # 0. Apply conditional handling
        if peers is None:
            peers = {}
        # 1. Apply conditional handling
        if not isinstance(peers, Mapping):
            raise ValueError("raft: transport peers must be a mapping")
        # 2. Apply conditional handling
        if ssl_context is not None and any(
            value is not None for value in (ca_file, cert_file, key_file)
        ):
            raise ValueError(
                "raft: transport TLS must use either ssl_context or cert paths"
            )
        # 3. Update or initialize state
        self.timeout = _positive_float(timeout, "transport timeout")
        # 4. Apply conditional handling
        if ca_file is not None:
            if ssl_context is None:
                ssl_context = create_client_ssl_context(
                    ca_file, cert_file, key_file
                )
        elif cert_file is not None or key_file is not None:
            raise ValueError(
                "raft: transport TLS requires ca_file with optional client cert"
            )
        # 5. Update or initialize state
        self.ssl_context = ssl_context
        # 6. Update or initialize state
        self.failure_threshold = _positive_int(
            failure_threshold, "transport failure threshold"
        )
        # 7. Update or initialize state
        self.failure_cooldown = _non_negative_float(
            failure_cooldown, "transport failure cooldown"
        )
        # 8. Apply conditional handling
        if (
            not isinstance(message_path, str)
            or not message_path.startswith("/")
        ):
            raise ValueError("raft: transport message path must start with /")
        # 9. Update or initialize state
        self.message_path = message_path
        # 10. Update or initialize state
        self.internal_token = normalize_internal_token(internal_token)
        # 11. Update or initialize typed state
        self.peers: Dict[str, str] = {}
        # 12. Iterate through the items
        for peer_id, address in peers.items():
            self.peers[str(peer_id)] = _peer_address(peer_id, address)
        # 13. Update or initialize typed state
        self._failures: Dict[str, int] = {}
        # 14. Update or initialize typed state
        self._blocked_until: Dict[str, float] = {}
        # 15. Update or initialize state
        self._lock = threading.Lock()
        # 16. Update or initialize state
        self.error_count = 0
        # Ignore HTTP(S)_PROXY: Raft peers are addressed directly.
        # 17. Update or initialize typed state
        handlers: list = [urllib.request.ProxyHandler({})]
        # 18. Apply conditional handling
        if self.ssl_context is not None:
            handlers.append(
                urllib.request.HTTPSHandler(context=self.ssl_context)
            )
        # 19. Update or initialize state
        self._opener = urllib.request.build_opener(*handlers)

    # 1. Define a supporting implementation
    def send(self, source: str, target: str, message: Any) -> Any:
        """Deliver ``message`` to ``target`` and return its decoded reply."""
        # 0. Update or initialize state
        now = time.monotonic()
        # 1. Use resources within a scoped context
        with self._lock:
            if self._blocked_until.get(target, 0.0) > now:
                self.error_count += 1
                raise TransportError(
                    f"raft: target {target} is marked as down"
                )

        # 2. Update or initialize state
        address = self.peers.get(target)
        # 3. Apply conditional handling
        if address is None:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: "
                f"unknown peer {target!r}"
            )

        # 4. Handle guarded operations and failures
        try:
            payload = encode(message)
        except CodecError as exc:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: {exc}"
            ) from exc

        # 5. Update or initialize state
        headers = {
            "Content-Type": "application/octet-stream",
            "Accept": "application/octet-stream",
        }
        # 6. Apply conditional handling
        if self.internal_token is not None:
            headers[INTERNAL_TOKEN_HEADER] = self.internal_token
        # 7. Update or initialize state
        request = urllib.request.Request(
            f"{address}{self.message_path}",
            data=payload,
            method="POST",
            headers=headers,
        )
        # 8. Handle guarded operations and failures
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                reply_body = response.read()
        except Exception as exc:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: {exc!r}"
            ) from exc

        # 9. Handle guarded operations and failures
        try:
            reply = decode(reply_body)
        except CodecError as exc:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: {exc}"
            ) from exc

        # 10. Execute the operation
        self._clear_failures(target)
        # 11. Return the prepared result
        return reply

    # 2. Define a supporting implementation
    def reset(self, target: str) -> None:
        """Forget the failures recorded for ``target``."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._failures.pop(target, None)
            self._blocked_until.pop(target, None)

    # 3. Define a supporting implementation
    def reset_metrics(self) -> None:
        """Reset the transport error counter."""
        # 0. Use resources within a scoped context
        with self._lock:
            self.error_count = 0

    # 4. Define a supporting implementation
    def is_blocked(self, target: str) -> bool:
        """Report whether ``target`` is currently in its failure cooldown."""
        # 0. Use resources within a scoped context
        with self._lock:
            return self._blocked_until.get(target, 0.0) > time.monotonic()

    # 5. Define a supporting implementation
    def is_degraded(self, target: str) -> bool:
        """Report whether ``target`` is cooling down or has recent failures."""
        # 0. Use resources within a scoped context
        with self._lock:
            if self._blocked_until.get(target, 0.0) > time.monotonic():
                return True
            return self._failures.get(target, 0) > 0

    # 6. Define a supporting implementation
    def _record_error(self) -> None:
        """Count one raised TransportError."""
        # 0. Use resources within a scoped context
        with self._lock:
            self.error_count += 1

    # 7. Define a supporting implementation
    def _register_failure(self, target: str, now: float) -> None:
        """Count one failure and enter cooldown at the threshold."""
        # 0. Use resources within a scoped context
        with self._lock:
            failures = self._failures.get(target, 0) + 1
            if failures >= self.failure_threshold:
                self._blocked_until[target] = now + self.failure_cooldown
                self._failures[target] = 0
            else:
                self._failures[target] = failures

    # 8. Define a supporting implementation
    def _clear_failures(self, target: str) -> None:
        """Clear the failure state after a successful reply."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._failures.pop(target, None)
            self._blocked_until.pop(target, None)


def transport_from_environment(
    peers: Optional[Mapping[str, str]] = None,
    environ: Optional[Mapping[str, str]] = None,
    default_timeout: float = DEFAULT_TIMEOUT,
    default_failure_cooldown: float = DEFAULT_FAILURE_COOLDOWN,
    ca_file: Any = None,
    cert_file: Any = None,
    key_file: Any = None,
    ssl_context: Optional[ssl.SSLContext] = None,
    internal_token: Any = None,
) -> NativeTransport:
    """Build a transport whose policy can be tuned through the environment."""
    # 0. Update or initialize state
    env = os.environ if environ is None else environ
    # 1. Update or initialize state
    raw_timeout = env.get(ENV_TIMEOUT)
    # 2. Update or initialize state
    raw_threshold = env.get(ENV_FAILURE_THRESHOLD)
    # 3. Update or initialize state
    raw_cooldown = env.get(ENV_FAILURE_COOLDOWN)
    # 4. Update or initialize state
    timeout = (
        _positive_float(default_timeout, "transport timeout")
        if raw_timeout is None
        else _positive_float(raw_timeout, "transport timeout")
    )
    # 5. Update or initialize state
    threshold = (
        DEFAULT_FAILURE_THRESHOLD
        if raw_threshold is None
        else _positive_int(raw_threshold, "transport failure threshold")
    )
    # 6. Update or initialize state
    cooldown = (
        _non_negative_float(
            default_failure_cooldown, "transport failure cooldown"
        )
        if raw_cooldown is None
        else _non_negative_float(raw_cooldown, "transport failure cooldown")
    )
    # 7. Update or initialize state
    token = (
        env.get(ENV_INTERNAL_TOKEN)
        if internal_token is None
        else internal_token
    )
    # 8. Return the prepared result
    return NativeTransport(
        peers,
        timeout=timeout,
        failure_threshold=threshold,
        failure_cooldown=cooldown,
        internal_token=normalize_internal_token(token),
        ca_file=ca_file,
        cert_file=cert_file,
        key_file=key_file,
        ssl_context=ssl_context,
    )


def _peer_address(peer_id: Any, address: Any) -> str:
    """Validate one peer endpoint and remove a trailing slash."""
    # 0. Apply conditional handling
    if not isinstance(address, str) or not address.strip():
        raise ValueError(f"raft: peer {peer_id} must have an address")
    # 1. Update or initialize state
    parsed = urllib.parse.urlsplit(address)
    # 2. Apply conditional handling
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            f"raft: peer {peer_id} must be an http(s) URL"
        )
    # 3. Apply conditional handling
    if parsed.query or parsed.fragment:
        raise ValueError(
            f"raft: peer {peer_id} must not contain a query or fragment"
        )
    # 4. Return the prepared result
    return address.rstrip("/")


def _positive_float(value: Any, field: str) -> float:
    """Parse a finite floating-point setting greater than zero."""
    # 0. Handle guarded operations and failures
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
    # 1. Apply conditional handling
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"raft: {field} must be positive")
    # 2. Return the prepared result
    return number


def _non_negative_float(value: Any, field: str) -> float:
    """Parse a finite floating-point setting that may be zero."""
    # 0. Handle guarded operations and failures
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
    # 1. Apply conditional handling
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"raft: {field} must not be negative")
    # 2. Return the prepared result
    return number


def _positive_int(value: Any, field: str) -> int:
    """Parse an integer setting greater than or equal to one."""
    # 0. Handle guarded operations and failures
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be an integer") from exc
    # 1. Apply conditional handling
    if isinstance(value, bool) or number < 1:
        raise ValueError(f"raft: {field} must be at least 1")
    # 2. Return the prepared result
    return number
