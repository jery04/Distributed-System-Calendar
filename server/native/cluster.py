"""Cluster facade over the native HTTP replicas, with no Ray dependency."""

import http.client  # Imports http.client for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import select  # Imports select for implementation support
import ssl  # Imports ssl for implementation support
import threading  # Imports threading for implementation support
import urllib.parse  # Imports urllib.parse for implementation support
from typing import Any, Dict, List, Mapping, Optional, Tuple  # Imports Any, Dict, List, Mapping, Optional, Tuple from typing for implementation support

from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support
from server.ray_app.fsm import MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS  # Imports MAX_SYNC_LIMIT, MAX_SYNC_WAIT_SECONDS from server.ray_app.fsm for implementation support
from server.ray_app.raft_cluster import NoLeaderError, _run_calendar_query  # Imports NoLeaderError, _run_calendar_query from server.ray_app.raft_cluster for implementation support

from .auth import (  # Imports ENV_INTERNAL_TOKEN, INTERNAL_TOKEN_HEADER, normalize_internal_token from auth for implementation support
    ENV_INTERNAL_TOKEN,
    INTERNAL_TOKEN_HEADER,
    normalize_internal_token,
)
from .tls import create_client_ssl_context  # Imports create_client_ssl_context from tls for implementation support

DEFAULT_CLIENT_TIMEOUT = 3.0
ENV_CLIENT_TIMEOUT = "SDCAL_CLUSTER_CLIENT_TIMEOUT"


class PooledHttpClient:
    """Small synchronous HTTP client that keeps one connection per origin."""

    # 0. Define a supporting implementation
    def __init__(
        self, ssl_context: Optional[ssl.SSLContext] = None
    ) -> None:
        """Initialize an empty keep-alive connection pool."""
        # 0. Update or initialize typed state
        self._pool: Dict[Tuple[str, str, int], List[Any]] = {}
        # 1. Update or initialize state
        self._lock = threading.Lock()
        # 2. Update or initialize state
        self._closed = False
        # 3. Update or initialize state
        self.ssl_context = ssl_context

    # 1. Define a supporting implementation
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
        # 0. Update or initialize state
        parsed = urllib.parse.urlsplit(url)
        # 1. Apply conditional handling
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("raft: cluster request must target an http(s) URL")
        # 2. Update or initialize state
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        # 3. Update or initialize state
        target = urllib.parse.urlunsplit(
            ("", "", parsed.path or "/", parsed.query, "")
        )
        # 4. Update or initialize state
        key = (parsed.scheme, parsed.hostname, port)
        # 5. Update or initialize state
        request_headers = {
            "Accept": "application/json",
            "Connection": "keep-alive",
        }
        # 6. Execute the operation
        request_headers.update(dict(headers or {}))
        # 7. Update or initialize state
        encoded = None
        # 8. Apply conditional handling
        if body is not None:
            encoded = json.dumps(body, sort_keys=True).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        # 9. Iterate through the items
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
        # 10. Report the error condition
        raise AssertionError("unreachable")

    # 2. Define a supporting implementation
    def close(self) -> None:
        """Close every idle pooled connection."""
        # 0. Use resources within a scoped context
        with self._lock:
            self._closed = True
            connections = [
                connection
                for pool in self._pool.values()
                for connection in pool
            ]
            self._pool.clear()
        # 1. Iterate through the items
        for connection in connections:
            connection.close()

    # 3. Define a supporting implementation
    def _acquire(
        self, key: Tuple[str, str, int], timeout: float
    ) -> Tuple[Any, bool]:
        """Take an idle connection or create a new one for ``key``."""
        # 0. Use resources within a scoped context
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
        # 1. Update or initialize state
        scheme, host, port = key
        # 2. Apply conditional handling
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
        # 3. Return the prepared result
        return http.client.HTTPConnection(host, port, timeout=timeout), False

    # 4. Define a supporting implementation
    def _release(
        self, key: Tuple[str, str, int], connection: Any
    ) -> None:
        """Return a reusable connection to its origin pool."""
        # 0. Use resources within a scoped context
        with self._lock:
            if self._closed:
                connection.close()
                return
            self._pool.setdefault(key, []).append(connection)

    # 5. Define a supporting implementation
    def _discard(self, connection: Any) -> None:
        """Close a connection that cannot be reused."""
        # 0. Handle guarded operations and failures
        try:
            connection.close()
        except OSError:
            pass


class NativeRaftCluster:
    """Facade with the same operations as ``RaftCluster`` over HTTP replicas."""

    # 0. Define a supporting implementation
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
        # 0. Apply conditional handling
        if not isinstance(replicas, Mapping):
            raise ValueError("raft: native replicas must be a mapping")
        # 1. Update or initialize typed state
        self.urls: Dict[str, str] = {}
        # 2. Iterate through the items
        for node_id, address in replicas.items():
            key = str(node_id)
            self.urls[key] = _base_url(key, address)
        # 3. Update or initialize typed state
        self.node_ids: List[str] = list(self.urls)
        # 4. Update or initialize state
        self.timeout = _positive_float(timeout, "client timeout")
        # 5. Update or initialize state
        configured = client_timeout
        # 6. Apply conditional handling
        if configured is None:
            configured = os.environ.get(ENV_CLIENT_TIMEOUT, self.timeout)
        # 7. Update or initialize state
        self.client_timeout = _positive_float(configured, "client timeout")
        # 8. Update or initialize state
        token = internal_token
        # 9. Apply conditional handling
        if token is None:
            token = os.environ.get(ENV_INTERNAL_TOKEN)
        # 10. Update or initialize state
        self.internal_token = normalize_internal_token(token)
        # 11. Apply conditional handling
        if ssl_context is not None and any(
            value is not None for value in (ca_file, cert_file, key_file)
        ):
            raise ValueError(
                "raft: cluster TLS must use either ssl_context or cert paths"
            )
        # 12. Apply conditional handling
        if ca_file is not None and ssl_context is None:
            ssl_context = create_client_ssl_context(
                ca_file, cert_file, key_file
            )
        elif cert_file is not None or key_file is not None:
            raise ValueError(
                "raft: cluster TLS requires ca_file with optional client cert"
            )
        # 13. Update or initialize state
        self.ssl_context = ssl_context
        # 14. Update or initialize state
        self._client = (
            client
            if client is not None
            else PooledHttpClient(ssl_context=ssl_context)
        )
        # 15. Update or initialize state
        self._owns_client = client is None

    # 1. Define a supporting implementation
    def __enter__(self) -> "NativeRaftCluster":
        """Return the cluster handle as a context manager."""
        # 0. Return the prepared result
        return self

    # 2. Define a supporting implementation
    def __exit__(self, *exc_info) -> None:
        """Close the pooled HTTP client."""
        # 0. Execute the operation
        self.close()

    # 3. Define a supporting implementation
    def close(self) -> None:
        """Release the pooled HTTP connections."""
        # 0. Apply conditional handling
        if self._owns_client:
            self._client.close()

    # 4. Define a supporting implementation
    def statuses(self) -> Dict[str, Dict[str, Any]]:
        """Return the status of every reachable native replica."""
        # 0. Update or initialize typed state
        result: Dict[str, Dict[str, Any]] = {}
        # 1. Iterate through the items
        for node_id in self.node_ids:
            try:
                status, payload = self._request(node_id, "GET", "/status")
            except (TransportError, ValueError, OSError):
                continue
            if status == 200 and isinstance(payload, dict):
                result[node_id] = payload
        # 2. Return the prepared result
        return result

    # 5. Define a supporting implementation
    def leader(
        self, statuses: Optional[Dict[str, Dict[str, Any]]] = None
    ) -> Optional[str]:
        """Return the leader confirmed by two consecutive status sweeps."""
        # 0. Update or initialize state
        leader_id, _ = self._confirmed_leader_with_statuses(statuses)
        # 1. Return the prepared result
        return leader_id

    # 6. Define a supporting implementation
    def propose(self, command: Dict[str, Any], attempts: int = 3) -> Any:
        """Forward a command to the confirmed leader and retry on failure."""
        # 0. Update or initialize typed state
        last_error: Optional[BaseException] = None
        # 1. Iterate through the items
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
        # 2. Report the error condition
        raise NoLeaderError("raft: leader unavailable") from last_error

    # 7. Define a supporting implementation
    def status(self) -> Dict[str, Any]:
        """Aggregate native replica status and leader-confirmed quorum."""
        # 0. Update or initialize state
        leader_id, statuses = self._confirmed_leader_with_statuses()
        # 1. Update or initialize state
        quorum_size = len(self.node_ids) // 2 + 1
        # 2. Update or initialize state
        alive_replicas = len(statuses)
        # 3. Update or initialize state
        leader_status = statuses.get(leader_id, {}) if leader_id else {}
        # 4. Update or initialize state
        quorum_available = bool(
            leader_id
            and alive_replicas >= quorum_size
            and leader_status.get("quorum_confirmed") is True
        )
        # 5. Return the prepared result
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

    # 8. Define a supporting implementation
    def call_leader(
        self, method: str, *args: Any, attempts: int = 3
    ) -> Any:
        """Call one read-only endpoint on a quorum-confirmed leader."""
        # 0. Update or initialize typed state
        last_error: Optional[BaseException] = None
        # 1. Iterate through the items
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
        # 2. Apply conditional handling
        if isinstance(last_error, NoLeaderError):
            raise last_error
        # 3. Report the error condition
        raise NoLeaderError("raft: leader unavailable") from last_error

    # 9. Define a supporting implementation
    def snapshot(self, include_log: bool = False) -> Dict[str, Any]:
        """Return the calendar snapshot held by the leader."""
        # 0. Return the prepared result
        return self.call_leader("state_snapshot", include_log)

    # 10. Define a supporting implementation
    def accounts_snapshot(self) -> Dict[str, Dict[str, str]]:
        """Return the registered account credentials from the leader."""
        # 0. Return the prepared result
        return self.call_leader("accounts_snapshot")

    # 11. Define a supporting implementation
    def device_keys_snapshot(
        self, user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Return registered Ed25519 device public keys from the leader."""
        # 0. Return the prepared result
        return self.call_leader("device_keys_snapshot", user_id)

    # 12. Define a supporting implementation
    def availability(
        self,
        users: Optional[List[str]] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        viewer: Optional[str] = None,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute availability from one leader snapshot locally."""
        # 0. Update or initialize state
        snapshot = self.snapshot()
        # 1. Return the prepared result
        return _run_calendar_query(
            snapshot, "availability", (users, start, end, viewer, exclude_uid)
        )

    # 13. Define a supporting implementation
    def conflicts(
        self,
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute conflicts from one leader snapshot locally."""
        # 0. Update or initialize state
        snapshot = self.snapshot()
        # 1. Return the prepared result
        return _run_calendar_query(
            snapshot, "conflicts", (user, start, end, exclude_uid)
        )

    # 14. Define a supporting implementation
    def sync(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = 0,
    ) -> Dict[str, Any]:
        """Return synchronization data after the supplied cursor."""
        # 0. Apply conditional handling
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or limit <= 0
            or limit > MAX_SYNC_LIMIT
        ):
            raise ValueError("invalid_sync_limit")
        # 1. Apply conditional handling
        if not isinstance(since, int) or isinstance(since, bool) or since < 0:
            raise ValueError("invalid_sync_cursor")
        # 2. Apply conditional handling
        if (
            not isinstance(wait_timeout, (int, float))
            or isinstance(wait_timeout, bool)
            or wait_timeout < 0
            or wait_timeout > MAX_SYNC_WAIT_SECONDS
        ):
            raise ValueError("invalid_sync_wait")
        # Leave time for the response to travel before the internal HTTP
        # request timeout expires.
        # 3. Update or initialize state
        bounded_wait = min(wait_timeout, max(0.0, self.client_timeout - 0.25))
        # 4. Return the prepared result
        return self.call_leader(
            "sync", since, limit, user_id, include_snapshot, bounded_wait
        )

    # 15. Define a supporting implementation
    def sync_wait(
        self,
        since: int = 0,
        limit: int = 100,
        user_id: Optional[str] = None,
        include_snapshot: bool = True,
        wait_timeout: float = MAX_SYNC_WAIT_SECONDS,
    ) -> Dict[str, Any]:
        """Use long polling for an incremental sync request."""
        # 0. Return the prepared result
        return self.sync(since, limit, user_id, include_snapshot, wait_timeout)

    # 16. Define a supporting implementation
    def _confirmed_leader_with_statuses(
        self,
        statuses: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> Tuple[Optional[str], Dict[str, Dict[str, Any]]]:
        """Pick a leader, then require a second sweep to agree."""
        # 0. Update or initialize state
        first = self.statuses() if statuses is None else statuses
        # 1. Update or initialize state
        picked = self._pick_leader(first)
        # 2. Apply conditional handling
        if picked is None:
            return None, first
        # 3. Update or initialize state
        candidate, term = picked
        # 4. Apply conditional handling
        if any(
            int(status.get("term", 0)) > term
            for status in first.values()
        ):
            return None, first

        # 5. Update or initialize state
        second = self.statuses()
        # 6. Update or initialize state
        confirmed = self._pick_leader(second)
        # 7. Apply conditional handling
        if confirmed is None:
            return None, second
        # 8. Update or initialize state
        second_candidate, second_term = confirmed
        # 9. Apply conditional handling
        if second_candidate != candidate or second_term != term:
            return None, second
        # 10. Apply conditional handling
        if any(
            int(status.get("term", 0)) > term
            for status in second.values()
        ):
            return None, second
        # 11. Apply conditional handling
        if second[candidate].get("role") != "leader":
            return None, second
        # 12. Return the prepared result
        return candidate, second

    @staticmethod
    # 17. Define a supporting implementation
    def _pick_leader(
        statuses: Mapping[str, Dict[str, Any]]
    ) -> Optional[Tuple[str, int]]:
        """Return the highest-term leader from one status sweep."""
        # 0. Update or initialize state
        candidates = [
            (int(status.get("term", 0)), node_id)
            for node_id, status in statuses.items()
            if status.get("role") == "leader"
        ]
        # 1. Apply conditional handling
        if not candidates:
            return None
        # 2. Update or initialize state
        term, node_id = max(candidates)
        # 3. Return the prepared result
        return node_id, term

    # 18. Define a supporting implementation
    def _request(
        self,
        node_id: str,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
    ) -> Tuple[int, Any]:
        """Issue one request against a replica endpoint."""
        # 0. Update or initialize typed state
        headers: Dict[str, str] = {}
        # 1. Apply conditional handling
        if self.internal_token is not None:
            headers[INTERNAL_TOKEN_HEADER] = self.internal_token
        # 2. Return the prepared result
        return self._client.request_json(
            method,
            f"{self.urls[node_id]}{path}",
            body=body,
            headers=headers,
            timeout=self.client_timeout,
        )

    # 19. Define a supporting implementation
    def _leader_request(
        self, leader_id: str, method: str, args: Tuple[Any, ...]
    ) -> Tuple[int, Any]:
        """Translate a facade read call into its leader HTTP endpoint."""
        # 0. Apply conditional handling
        if method == "state_snapshot":
            include_log = bool(args[0]) if args else False
            return self._request(
                leader_id,
                "GET",
                "/state?" + urllib.parse.urlencode(
                    {"include_log": _bool(include_log)}
                ),
            )
        # 1. Apply conditional handling
        if method == "accounts_snapshot":
            return self._request(leader_id, "GET", "/accounts")
        # 2. Apply conditional handling
        if method == "device_keys_snapshot":
            user_id = args[0] if args else None
            path = "/keys"
            if user_id is not None:
                path += "?" + urllib.parse.urlencode({"user_id": str(user_id)})
            return self._request(leader_id, "GET", path)
        # 3. Apply conditional handling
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
        # 4. Report the error condition
        raise ValueError(f"raft: unsupported leader method {method!r}")


def _idle_connection_is_stale(connection: Any) -> bool:
    """Detect an idle keep-alive socket already closed by the server."""
    # 0. Update or initialize state
    sock = getattr(connection, "sock", None)
    # 1. Apply conditional handling
    if sock is None:
        return True
    # 2. Handle guarded operations and failures
    try:
        readable, _, _ = select.select([sock], [], [], 0)
    except (OSError, ValueError):
        return True
    # 3. Return the prepared result
    return bool(readable)


def _is_stale_connection_error(exc: BaseException) -> bool:
    """Identify errors caused by a keep-alive socket closed by the peer."""
    # 0. Return the prepared result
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
    # 0. Apply conditional handling
    if not isinstance(address, str) or not address.strip():
        raise ValueError(f"raft: replica {node_id} must have an address")
    # 1. Update or initialize state
    parsed = urllib.parse.urlsplit(address)
    # 2. Apply conditional handling
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"raft: replica {node_id} must be an http(s) URL")
    # 3. Apply conditional handling
    if parsed.query or parsed.fragment:
        raise ValueError(
            f"raft: replica {node_id} must not contain a query or fragment"
        )
    # 4. Return the prepared result
    return address.rstrip("/")


def _positive_float(value: Any, field: str) -> float:
    """Parse a finite positive floating-point setting."""
    # 0. Handle guarded operations and failures
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"raft: {field} must be a number") from exc
    # 1. Apply conditional handling
    if not number > 0 or number != number or number == float("inf"):
        raise ValueError(f"raft: {field} must be positive")
    # 2. Return the prepared result
    return number


def _bool(value: Any) -> str:
    """Encode a boolean as a lowercase query-string value."""
    # 0. Return the prepared result
    return "true" if value else "false"


def _detail_reason(payload: Any) -> Optional[str]:
    """Extract the API's nested ``detail.reason`` value."""
    # 0. Apply conditional handling
    if not isinstance(payload, dict):
        return None
    # 1. Update or initialize state
    detail = payload.get("detail")
    # 2. Apply conditional handling
    if isinstance(detail, dict):
        reason = detail.get("reason")
        return reason if isinstance(reason, str) else None
    # 3. Return the prepared result
    return None


def _request_error(status: int, payload: Any) -> BaseException:
    """Build a retryable error for a non-successful HTTP response."""
    # 0. Update or initialize state
    reason = _detail_reason(payload)
    # 1. Apply conditional handling
    if reason is None:
        reason = f"HTTP {status}"
    # 2. Return the prepared result
    return TransportError(f"raft: cluster request failed: {reason}")
