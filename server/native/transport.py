"""Synchronous HTTP transport for native Raft RPCs."""

import math
import os
import ssl
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, Mapping, Optional

from server.ray_app.consensus.codec import CodecError, decode, encode
from server.ray_app.consensus.transport import TransportError

from .auth import (
    ENV_INTERNAL_TOKEN,
    INTERNAL_TOKEN_HEADER,
    normalize_internal_token,
)
from .tls import create_client_ssl_context

DEFAULT_TIMEOUT = 0.1
DEFAULT_FAILURE_THRESHOLD = 2
DEFAULT_FAILURE_COOLDOWN = 0.5
DEFAULT_MESSAGE_PATH = "/message"

ENV_TIMEOUT = "SDCAL_RAFT_TRANSPORT_TIMEOUT"
ENV_FAILURE_THRESHOLD = "SDCAL_RAFT_TRANSPORT_FAILURE_THRESHOLD"
ENV_FAILURE_COOLDOWN = "SDCAL_RAFT_TRANSPORT_FAILURE_COOLDOWN"


class NativeTransport:
    """Deliver versioned Raft messages to peer replicas over HTTP."""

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
        if peers is None:
            peers = {}
        if not isinstance(peers, Mapping):
            raise ValueError("raft: transport peers must be a mapping")
        if ssl_context is not None and any(
            value is not None for value in (ca_file, cert_file, key_file)
        ):
            raise ValueError(
                "raft: transport TLS must use either ssl_context or cert paths"
            )
        self.timeout = _positive_float(timeout, "transport timeout")
        if ca_file is not None:
            if ssl_context is None:
                ssl_context = create_client_ssl_context(
                    ca_file, cert_file, key_file
                )
        elif cert_file is not None or key_file is not None:
            raise ValueError(
                "raft: transport TLS requires ca_file with optional client cert"
            )
        self.ssl_context = ssl_context
        self.failure_threshold = _positive_int(
            failure_threshold, "transport failure threshold"
        )
        self.failure_cooldown = _non_negative_float(
            failure_cooldown, "transport failure cooldown"
        )
        if (
            not isinstance(message_path, str)
            or not message_path.startswith("/")
        ):
            raise ValueError("raft: transport message path must start with /")
        self.message_path = message_path
        self.internal_token = normalize_internal_token(internal_token)
        self.peers: Dict[str, str] = {}
        for peer_id, address in peers.items():
            self.peers[str(peer_id)] = _peer_address(peer_id, address)
        self._failures: Dict[str, int] = {}
        self._blocked_until: Dict[str, float] = {}
        self._lock = threading.Lock()
        self.error_count = 0
        # Ignore HTTP(S)_PROXY: Raft peers are addressed directly.
        handlers: list = [urllib.request.ProxyHandler({})]
        if self.ssl_context is not None:
            handlers.append(
                urllib.request.HTTPSHandler(context=self.ssl_context)
            )
        self._opener = urllib.request.build_opener(*handlers)

    def send(self, source: str, target: str, message: Any) -> Any:
        """Deliver ``message`` to ``target`` and return its decoded reply."""
        now = time.monotonic()
        with self._lock:
            if self._blocked_until.get(target, 0.0) > now:
                self.error_count += 1
                raise TransportError(
                    f"raft: target {target} is marked as down"
                )

        address = self.peers.get(target)
        if address is None:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: "
                f"unknown peer {target!r}"
            )

        try:
            payload = encode(message)
        except CodecError as exc:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: {exc}"
            ) from exc

        headers = {
            "Content-Type": "application/octet-stream",
            "Accept": "application/octet-stream",
        }
        if self.internal_token is not None:
            headers[INTERNAL_TOKEN_HEADER] = self.internal_token
        request = urllib.request.Request(
            f"{address}{self.message_path}",
            data=payload,
            method="POST",
            headers=headers,
        )
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                reply_body = response.read()
        except Exception as exc:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: {exc!r}"
            ) from exc

        try:
            reply = decode(reply_body)
        except CodecError as exc:
            self._register_failure(target, now)
            self._record_error()
            raise TransportError(
                f"raft: message from {source} to {target} dropped: {exc}"
            ) from exc

        self._clear_failures(target)
        return reply

    def reset(self, target: str) -> None:
        """Forget the failures recorded for ``target``."""
        with self._lock:
            self._failures.pop(target, None)
            self._blocked_until.pop(target, None)

    def reset_metrics(self) -> None:
        """Reset the transport error counter."""
        with self._lock:
            self.error_count = 0

    def is_blocked(self, target: str) -> bool:
        """Report whether ``target`` is currently in its failure cooldown."""
        with self._lock:
            return self._blocked_until.get(target, 0.0) > time.monotonic()

    def is_degraded(self, target: str) -> bool:
        """Report whether ``target`` is cooling down or has recent failures."""
        with self._lock:
            if self._blocked_until.get(target, 0.0) > time.monotonic():
                return True
            return self._failures.get(target, 0) > 0

    def _record_error(self) -> None:
        """Count one raised TransportError."""
        with self._lock:
            self.error_count += 1

    def _register_failure(self, target: str, now: float) -> None:
        """Count one failure and enter cooldown at the threshold."""
        with self._lock:
            failures = self._failures.get(target, 0) + 1
            if failures >= self.failure_threshold:
                self._blocked_until[target] = now + self.failure_cooldown
                self._failures[target] = 0
            else:
                self._failures[target] = failures

    def _clear_failures(self, target: str) -> None:
        """Clear the failure state after a successful reply."""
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
    env = os.environ if environ is None else environ
    raw_timeout = env.get(ENV_TIMEOUT)
    raw_threshold = env.get(ENV_FAILURE_THRESHOLD)
    raw_cooldown = env.get(ENV_FAILURE_COOLDOWN)
    timeout = (
        _positive_float(default_timeout, "transport timeout")
        if raw_timeout is None
        else _positive_float(raw_timeout, "transport timeout")
    )
    threshold = (
        DEFAULT_FAILURE_THRESHOLD
        if raw_threshold is None
        else _positive_int(raw_threshold, "transport failure threshold")
    )
    cooldown = (
        _non_negative_float(
            default_failure_cooldown, "transport failure cooldown"
        )
        if raw_cooldown is None
        else _non_negative_float(raw_cooldown, "transport failure cooldown")
    )
    token = (
        env.get(ENV_INTERNAL_TOKEN)
        if internal_token is None
        else internal_token
    )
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
    if not isinstance(address, str) or not address.strip():
        raise ValueError(f"raft: peer {peer_id} must have an address")
    parsed = urllib.parse.urlsplit(address)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            f"raft: peer {peer_id} must be an http(s) URL"
        )
    if parsed.query or parsed.fragment:
        raise ValueError(
            f"raft: peer {peer_id} must not contain a query or fragment"
        )
    return address.rstrip("/")


def _positive_float(value: Any, field: str) -> float:
    """Parse a finite floating-point setting greater than zero."""
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"raft: {field} must be positive")
    return number


def _non_negative_float(value: Any, field: str) -> float:
    """Parse a finite floating-point setting that may be zero."""
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"raft: {field} must not be negative")
    return number


def _positive_int(value: Any, field: str) -> int:
    """Parse an integer setting greater than or equal to one."""
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be an integer") from exc
    if isinstance(value, bool) or number < 1:
        raise ValueError(f"raft: {field} must be at least 1")
    return number
