"""Cluster facade over the native HTTP replicas, with no Ray dependency."""

import http.client
import json
import os
import select
import ssl
import threading
import urllib.parse
from typing import Any, Dict, List, Mapping, Optional, Tuple

from server.ray_app.consensus.transport import TransportError
from server.ray_app.fsm import MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS
from server.ray_app.raft_cluster import NoLeaderError, _run_calendar_query

from .auth import (
    ENV_INTERNAL_TOKEN,
    INTERNAL_TOKEN_HEADER,
    normalize_internal_token,
)
from .tls import create_client_ssl_context

DEFAULT_CLIENT_TIMEOUT = 3.0
ENV_CLIENT_TIMEOUT = "SDCAL_CLUSTER_CLIENT_TIMEOUT"


class PooledHttpClient:
    """Small synchronous HTTP client that keeps one connection per origin."""

    def __init__(
        self, ssl_context: Optional[ssl.SSLContext] = None
    ) -> None:
        """Initialize an empty keep-alive connection pool."""
        self._pool: Dict[Tuple[str, str, int], List[Any]] = {}
        self._lock = threading.Lock()
        self._closed = False
        self.ssl_context = ssl_context

    def request_json(
        self,
        method: str,
        url: str,
        *,
        body: Optional[Dict[str, Any]] = None,
        headers: Optional[Mapping[str, str]] = None,
        timeout: float,
    ) -> Tuple[int, Any]:
        """Perform one request and return its status and decoded JSON body."""
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("raft: cluster request must target an http(s) URL")
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        target = urllib.parse.urlunsplit(
            ("", "", parsed.path or "/", parsed.query, "")
        )
        key = (parsed.scheme, parsed.hostname, port)
        request_headers = {
            "Accept": "application/json",
            "Connection": "keep-alive",
        }
        request_headers.update(dict(headers or {}))
        encoded = None
        if body is not None:
            encoded = json.dumps(body, sort_keys=True).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        for attempt in range(2):
            connection, reused = self._acquire(key, timeout)
            try:
                connection.request(
                    method, target, body=encoded, headers=request_headers
                )
                response = connection.getresponse()
                raw = response.read()
                reusable = not response.will_close
                status = response.status
            except (
                OSError,
                TimeoutError,
                http.client.HTTPException,
            ) as exc:
                self._discard(connection)
                if (
                    attempt == 0
                    and reused
                    and method.upper() in ("GET", "HEAD", "OPTIONS")
                    and _is_stale_connection_error(exc)
                ):
                    continue
                raise TransportError(
                    f"raft: cluster request to {url} failed: {exc!r}"
                ) from exc
            if reusable:
                self._release(key, connection)
            else:
                connection.close()
            payload: Any = None
            if raw:
                try:
                    payload = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise TransportError(
                        f"raft: cluster response from {url} was not JSON"
                    ) from exc
            return status, payload
        raise AssertionError("unreachable")

    def close(self) -> None:
        """Close every idle pooled connection."""
        with self._lock:
            self._closed = True
            connections = [
                connection
                for pool in self._pool.values()
                for connection in pool
            ]
            self._pool.clear()
        for connection in connections:
            connection.close()

    def _acquire(
        self, key: Tuple[str, str, int], timeout: float
    ) -> Tuple[Any, bool]:
        """Take an idle connection or create a new one for ``key``."""
        with self._lock:
            if self._closed:
                raise RuntimeError("raft: cluster HTTP client is closed")
            pool = self._pool.setdefault(key, [])
            while pool:
                connection = pool.pop()
                if _idle_connection_is_stale(connection):
                    self._discard(connection)
                    continue
                connection.timeout = timeout
                if getattr(connection, "sock", None) is not None:
                    connection.sock.settimeout(timeout)
                return connection, True
        scheme, host, port = key
        if scheme == "https":
            return (
                http.client.HTTPSConnection(
                    host,
                    port,
                    timeout=timeout,
                    context=self.ssl_context,
                ),
                False,
            )
        return http.client.HTTPConnection(host, port, timeout=timeout), False

    def _release(
        self, key: Tuple[str, str, int], connection: Any
    ) -> None:
        """Return a reusable connection to its origin pool."""
        with self._lock:
            if self._closed:
                connection.close()
                return
            self._pool.setdefault(key, []).append(connection)

    def _discard(self, connection: Any) -> None:
        """Close a connection that cannot be reused."""
        try:
            connection.close()
        except OSError:
            pass


class NativeRaftCluster:
    """Facade with the same operations as ``RaftCluster`` over HTTP replicas."""

    def __init__(
        self,
        replicas: Mapping[str, str],
        timeout: float = DEFAULT_CLIENT_TIMEOUT,
        client_timeout: Optional[float] = None,
        internal_token: Optional[str] = None,
        client: Optional[PooledHttpClient] = None,
        ca_file: Any = None,
        cert_file: Any = None,
        key_file: Any = None,
        ssl_context: Optional[ssl.SSLContext] = None,
    ) -> None:
        """Validate replica endpoints and the independent HTTP timeout."""
        if not isinstance(replicas, Mapping):
            raise ValueError("raft: native replicas must be a mapping")
        self.urls: Dict[str, str] = {}
        for node_id, address in replicas.items():
            key = str(node_id)
            self.urls[key] = _base_url(key, address)
        self.node_ids: List[str] = list(self.urls)
        self.timeout = _positive_float(timeout, "client timeout")
        configured = client_timeout
        if configured is None:
            configured = os.environ.get(ENV_CLIENT_TIMEOUT, self.timeout)
        self.client_timeout = _positive_float(configured, "client timeout")
        token = internal_token
        if token is None:
            token = os.environ.get(ENV_INTERNAL_TOKEN)
        self.internal_token = normalize_internal_token(token)
        if ssl_context is not None and any(
            value is not None for value in (ca_file, cert_file, key_file)
        ):
            raise ValueError(
                "raft: cluster TLS must use either ssl_context or cert paths"
            )
        if ca_file is not None and ssl_context is None:
            ssl_context = create_client_ssl_context(
                ca_file, cert_file, key_file
            )
        elif cert_file is not None or key_file is not None:
            raise ValueError(
                "raft: cluster TLS requires ca_file with optional client cert"
            )
        self.ssl_context = ssl_context
        self._client = (
            client
            if client is not None
            else PooledHttpClient(ssl_context=ssl_context)
        )
        self._owns_client = client is None

    def __enter__(self) -> "NativeRaftCluster":
        """Return the cluster handle as a context manager."""
        return self

    def __exit__(self, *exc_info) -> None:
        """Close the pooled HTTP client."""
        self.close()

    def close(self) -> None:
        """Release the pooled HTTP connections."""
        if self._owns_client:
            self._client.close()

    def statuses(self) -> Dict[str, Dict[str, Any]]:
        """Return the status of every reachable native replica."""
        result: Dict[str, Dict[str, Any]] = {}
        for node_id in self.node_ids:
            try:
                status, payload = self._request(node_id, "GET", "/status")
            except (TransportError, ValueError, OSError):
                continue
            if status == 200 and isinstance(payload, dict):
                result[node_id] = payload
        return result

    def leader(
        self, statuses: Optional[Dict[str, Dict[str, Any]]] = None
    ) -> Optional[str]:
        """Return the leader confirmed by two consecutive status sweeps."""
        leader_id, _ = self._confirmed_leader_with_statuses(statuses)
        return leader_id

    def propose(self, command: Dict[str, Any], attempts: int = 3) -> Any:
        """Forward a command to the confirmed leader and retry on failure."""
        last_error: Optional[BaseException] = None
        for _ in range(attempts):
            leader_id = self.leader()
            if leader_id is None:
                raise NoLeaderError("raft: no leader available")
            try:
                status, payload = self._request(
                    leader_id, "POST", "/propose", body=command
                )
            except TransportError as exc:
                last_error = exc
                continue
            if status == 200 and isinstance(payload, dict):
                return payload
            if status == 503 and _detail_reason(payload) == (
                "raft: command not committed"
            ):
                # The leader accepted the command but could not commit it.
                # The API turns this into the existing no-quorum 503.
                return None
            last_error = _request_error(status, payload)
        raise NoLeaderError("raft: leader unavailable") from last_error

    def status(self) -> Dict[str, Any]:
        """Aggregate native replica status and leader-confirmed quorum."""
        leader_id, statuses = self._confirmed_leader_with_statuses()
        quorum_size = len(self.node_ids) // 2 + 1
        alive_replicas = len(statuses)
        leader_status = statuses.get(leader_id, {}) if leader_id else {}
        quorum_available = bool(
            leader_id
            and alive_replicas >= quorum_size
            and leader_status.get("quorum_confirmed") is True
        )
        return {
            "service": "sd-calendario",
            "middleware": "native",
            "leader_id": leader_id,
            "replicas": statuses,
            "expected_replicas": len(self.node_ids),
            "alive_replicas": alive_replicas,
            "quorum_size": quorum_size,
            "quorum_available": quorum_available,
            "applied_index": (
                leader_status.get("last_applied", 0)
                if leader_id is not None
                else max(
                    (
                        status.get("last_applied", 0)
                        for status in statuses.values()
                    ),
                    default=0,
                )
            ),
        }

    def call_leader(
        self, method: str, *args: Any, attempts: int = 3
    ) -> Any:
        """Call one read-only endpoint on a quorum-confirmed leader."""
        last_error: Optional[BaseException] = None
        for _ in range(attempts):
            status = self.status()
            leader_id = status["leader_id"]
            if leader_id is None:
                last_error = None
                continue
            if not status["quorum_available"]:
                last_error = NoLeaderError(
                    "raft: leader has no confirmed quorum"
                )
                continue
            try:
                status_code, payload = self._leader_request(
                    leader_id, method, args
                )
            except (TransportError, ValueError) as exc:
                last_error = exc
                continue
            if status_code == 200:
                return payload
            last_error = _request_error(status_code, payload)
        if isinstance(last_error, NoLeaderError):
            raise last_error
        raise NoLeaderError("raft: leader unavailable") from last_error

    def snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Return the calendar snapshot held by the leader."""
        return self.call_leader("state_snapshot", include_log)

    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credentials from the leader."""
        return self.call_leader("accounts_snapshot")

    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys from the leader."""
        return self.call_leader("device_keys_snapshot", user_id)

    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute availability from one leader snapshot locally."""
        snapshot = self.snapshot()
        return _run_calendar_query(
            snapshot, "availability", (users, start, end, viewer, exclude_uid)
        )

    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute conflicts from one leader snapshot locally."""
        snapshot = self.snapshot()
        return _run_calendar_query(
            snapshot, "conflicts", (user, start, end, exclude_uid)
        )

    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = 0,
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise ValueError("invalid_sync_cursor")
        if (
            not isinstance(wait_timeout, (int, float))
            or isinstance(wait_timeout, bool)
            or wait_timeout < 0
            or wait_timeout > MAX_SYNC_WAIT_SECONDS
        ):
            raise ValueError("invalid_sync_wait")
        # Leave time for the response to travel before the internal HTTP
        # request timeout expires.
        bounded_wait = min(wait_timeout, max(0.0, self.client_timeout - 0.25))
        return self.call_leader(
            "sync", since, limit, user_id, include_snapshot, bounded_wait
        )

    def sync_wait(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = MAX_SYNC_WAIT_SECONDS,
    ) -> Dict[str, Any]:
        """Use long polling for an incremental sync request."""
        return self.sync(since, limit, user_id, include_snapshot, wait_timeout)

    def _confirmed_leader_with_statuses(
        self,
        statuses: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> Tuple[Optional[str], Dict[str, Dict[str, Any]]]:
        """Pick a leader, then require a second sweep to agree."""
        first = self.statuses() if statuses is None else statuses
        picked = self._pick_leader(first)
        if picked is None:
            return None, first
        candidate, term = picked
        if any(
            int(status.get("term", 0)) > term
            for status in first.values()
        ):
            return None, first

        second = self.statuses()
        confirmed = self._pick_leader(second)
        if confirmed is None:
            return None, second
        second_candidate, second_term = confirmed
        if second_candidate != candidate or second_term != term:
            return None, second
        if any(
            int(status.get("term", 0)) > term
            for status in second.values()
        ):
            return None, second
        if second[candidate].get("role") != "leader":
            return None, second
        return candidate, second

    @staticmethod
    def _pick_leader(
        statuses: Mapping[str, Dict[str, Any]]
    ) -> Optional[Tuple[str, int]]:
        """Return the highest-term leader from one status sweep."""
        candidates = [
            (int(status.get("term", 0)), node_id)
            for node_id, status in statuses.items()
            if status.get("role") == "leader"
        ]
        if not candidates:
            return None
        term, node_id = max(candidates)
        return node_id, term

    def _request(
        self,
        node_id: str,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
    ) -> Tuple[int, Any]:
        """Issue one request against a replica endpoint."""
        headers: Dict[str, str] = {}
        if self.internal_token is not None:
            headers[INTERNAL_TOKEN_HEADER] = self.internal_token
        return self._client.request_json(
            method,
            f"{self.urls[node_id]}{path}",
            body=body,
            headers=headers,
            timeout=self.client_timeout,
        )

    def _leader_request(
        self, leader_id: str, method: str, args: Tuple[Any, ...]
    ) -> Tuple[int, Any]:
        """Translate a facade read call into its leader HTTP endpoint."""
        if method == "state_snapshot":
            include_log = bool(args[0]) if args else False
            return self._request(
                leader_id,
                "GET",
                "/state?" + urllib.parse.urlencode(
                    {"include_log": _bool(include_log)}
                ),
            )
        if method == "accounts_snapshot":
            return self._request(leader_id, "GET", "/accounts")
        if method == "device_keys_snapshot":
            user_id = args[0] if args else None
            path = "/keys"
            if user_id is not None:
                path += "?" + urllib.parse.urlencode({"user_id": str(user_id)})
            return self._request(leader_id, "GET", path)
        if method == "sync":
            since = args[0] if len(args) > 0 else 0
            limit = args[1] if len(args) > 1 else 100
            user_id = args[2] if len(args) > 2 else None
            include_snapshot = args[3] if len(args) > 3 else True
            wait_timeout = args[4] if len(args) > 4 else 0
            query = {
                "since": str(since),
                "limit": str(limit),
                "include_snapshot": _bool(include_snapshot),
                "wait_timeout": str(wait_timeout),
            }
            if user_id is not None:
                query["user_id"] = str(user_id)
            return self._request(
                leader_id,
                "GET",
                "/sync?" + urllib.parse.urlencode(query),
            )
        raise ValueError(f"raft: unsupported leader method {method!r}")


def _idle_connection_is_stale(connection: Any) -> bool:
    """Detect an idle keep-alive socket already closed by the server."""
    sock = getattr(connection, "sock", None)
    if sock is None:
        return True
    try:
        readable, _, _ = select.select([sock], [], [], 0)
    except (OSError, ValueError):
        return True
    return bool(readable)


def _is_stale_connection_error(exc: BaseException) -> bool:
    """Identify errors caused by a keep-alive socket closed by the peer."""
    return isinstance(
        exc,
        (
            http.client.RemoteDisconnected,
            http.client.BadStatusLine,
            ConnectionResetError,
            ConnectionAbortedError,
            BrokenPipeError,
        ),
    )


def _base_url(node_id: str, address: Any) -> str:
    """Validate one replica base URL and remove a trailing slash."""
    if not isinstance(address, str) or not address.strip():
        raise ValueError(f"raft: replica {node_id} must have an address")
    parsed = urllib.parse.urlsplit(address)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"raft: replica {node_id} must be an http(s) URL")
    if parsed.query or parsed.fragment:
        raise ValueError(
            f"raft: replica {node_id} must not contain a query or fragment"
        )
    return address.rstrip("/")


def _positive_float(value: Any, field: str) -> float:
    """Parse a finite positive floating-point setting."""
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
    if not number > 0 or number != number or number == float("inf"):
        raise ValueError(f"raft: {field} must be positive")
    return number


def _bool(value: Any) -> str:
    """Encode a boolean as a lowercase query-string value."""
    return "true" if value else "false"


def _detail_reason(payload: Any) -> Optional[str]:
    """Extract the API's nested ``detail.reason`` value."""
    if not isinstance(payload, dict):
        return None
    detail = payload.get("detail")
    if isinstance(detail, dict):
        reason = detail.get("reason")
        return reason if isinstance(reason, str) else None
    return None


def _request_error(status: int, payload: Any) -> BaseException:
    """Build a retryable error for a non-successful HTTP response."""
    reason = _detail_reason(payload)
    if reason is None:
        reason = f"HTTP {status}"
    return TransportError(f"raft: cluster request failed: {reason}")
