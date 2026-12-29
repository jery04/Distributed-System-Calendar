"""Defines authenticated calendar API routes and adapts requests to the local or Raft coordinator."""
import os  # Imports os for implementation support
from typing import Any, Dict, Optional, Set  # Imports Any, Dict, Optional, Set from typing for implementation support

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey  # Imports Ed25519PublicKey from cryptography.hazmat.primitives.asymmetric.ed25519 for implementation support

from pkg.protocol.envelope import Envelope  # Imports Envelope from pkg.protocol.envelope for implementation support

try:
    from fastapi import Depends, FastAPI, Header, HTTPException, Request  # Imports Depends, FastAPI, Header, HTTPException, Request from fastapi for implementation support
except ImportError:
    FastAPI = None

_QUERY_TIMEOUT_ERRORS = (TimeoutError,)

from .coordinator import Coordinator  # Imports Coordinator from coordinator for implementation support
from .fsm import (  # Imports MAX_SYNC_WAIT_SECONDS, event_calendar_shares, event_view_for_user, freebusy_event_view_for_user, masked_event_view_for_user, share_permission_for_user from fsm for implementation support
    MAX_SYNC_WAIT_SECONDS,
    event_calendar_shares,
    event_view_for_user,
    freebusy_event_view_for_user,
    masked_event_view_for_user,
    share_permission_for_user,
)
from .auth import (  # Imports AuthenticationNotConfigured, TokenRegistry, TokenSigner, hash_password, normalize_user_id, verify_password from auth for implementation support
    AuthenticationNotConfigured,
    TokenRegistry,
    TokenSigner,
    hash_password,
    normalize_user_id,
    verify_password,
)
from .http_security import (  # Imports SecurityMiddleware, max_request_bytes_from_environment from http_security for implementation support
    SecurityMiddleware,
    max_request_bytes_from_environment,
)
from .raft_cluster import NoLeaderError  # Imports NoLeaderError from raft_cluster for implementation support
from .ratelimit import limiter_from_environment  # Imports limiter_from_environment from ratelimit for implementation support


MAX_REQUEST_BYTES = max_request_bytes_from_environment()
ENV_REQUIRE_SIGNATURES = "SDCAL_REQUIRE_SIGNATURES"
local_coordinator = Coordinator()
raft_cluster: Optional[Any] = None
auth_limiter = limiter_from_environment()


def set_cluster(cluster: Optional[Any]) -> None:
    """Attach (or detach) the Raft cluster used by the API."""
    # 0. Process the next implementation step
    global raft_cluster
    # 1. Update or initialize state
    raft_cluster = cluster


def get_cluster() -> Optional[Any]:
    """Return the active Raft cluster, if one is configured."""
    # 0. Return the prepared result
    return raft_cluster


def get_coordinator():
    """Return the local coordinator."""
    # 0. Return the prepared result
    return local_coordinator


def call_coordinator(method: str, *args):
    """Call a method on the local coordinator."""
    # 0. Update or initialize state
    coordinator = get_coordinator()
    # 1. Return the prepared result
    return getattr(coordinator, method)(*args)


def resolve(result: Any) -> Any:
    """Return an already-resolved coordinator result."""
    # 0. Return the prepared result
    return result


def authenticated_user(authorization: Optional[str] = Header(default=None)) -> str:
    """Authenticate the bearer token from the request authorization header."""
    # 0. Apply conditional handling
    if not authorization:
        raise HTTPException(status_code=401, detail={"reason": "authentication_required"})
    # 1. Update or initialize state
    scheme, separator, token = authorization.partition(" ")
    # 2. Apply conditional handling
    if not separator or scheme.lower() != "bearer" or not token.strip():
        raise HTTPException(status_code=401, detail={"reason": "invalid_authorization"})
    # 3. Handle guarded operations and failures
    try:
        signer = TokenSigner.from_environment()
    except AuthenticationNotConfigured:
        signer = None
    except ValueError as exc:
        raise HTTPException(
            status_code=503,
            detail={"reason": "authentication_configuration_invalid"},
        ) from exc
    # 4. Apply conditional handling
    if signer is not None:
        try:
            user_id = signer.authenticate(token.strip())
        except ValueError:
            pass
        else:
            if user_id not in _account_snapshot():
                raise HTTPException(
                    status_code=401,
                    detail={"reason": "invalid_bearer_token"},
                )
            return user_id

    # 5. Handle guarded operations and failures
    try:
        registry = TokenRegistry.from_environment()
    except AuthenticationNotConfigured as exc:
        if signer is not None:
            # Authentication is configured, so the bearer token is simply
            # invalid. Reporting "not configured" would hide that from clients.
            raise HTTPException(
                status_code=401, detail={"reason": "invalid_bearer_token"}
            ) from exc
        raise HTTPException(
            status_code=503, detail={"reason": "authentication_not_configured"}
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=503,
            detail={"reason": "authentication_configuration_invalid"},
        ) from exc

    # 6. Handle guarded operations and failures
    try:
        return registry.authenticate(token.strip())
    except ValueError as exc:
        raise HTTPException(
            status_code=401, detail={"reason": "invalid_bearer_token"}
        ) from exc


def _can_view_event(
    event: Dict[str, Any], user_id: str, calendar_shares: Dict[str, Any]
) -> bool:
    """Check whether the user may view the event under its sharing rules."""
    # 0. Apply conditional handling
    if event.get("organizer") == user_id:
        return True
    # 1. Update or initialize state
    payload = event.get("payload")
    # 2. Update or initialize state
    visibility = event.get(
        "visibility",
        payload.get("visibility", "public") if isinstance(payload, dict) else "public",
    )
    # 3. Update or initialize state
    shares = event_calendar_shares(event, calendar_shares)
    # 4. Update or initialize state
    permissions = [
        share_permission_for_user(share, user_id)
        for share in shares
    ]
    # 5. Apply conditional handling
    if "freebusy" in permissions:
        return False
    # 6. Apply conditional handling
    if user_id in event.get("participants", []):
        return True
    # 7. Apply conditional handling
    if "details" in permissions or "edit" in permissions:
        return True
    # 8. Return the prepared result
    return False


def _visible_snapshot(snapshot: Dict[str, Any], user_id: str) -> Dict[str, Any]:
    """Filter and redact a calendar snapshot for the requesting user."""
    # 0. Update or initialize state
    calendar_shares = snapshot.get("calendar_shares", {})
    # 1. Update or initialize state
    events = {}
    # 2. Iterate through the items
    for uid, event in snapshot.get("events", {}).items():
        if _can_view_event(event, user_id, calendar_shares):
            events[uid] = event_view_for_user(event, user_id, calendar_shares)
            continue
        masked = masked_event_view_for_user(event, user_id, calendar_shares)
        if masked is not None:
            events[uid] = masked
            continue
        masked = freebusy_event_view_for_user(event, user_id, calendar_shares)
        if masked is not None:
            events[uid] = masked
    # 3. Return the prepared result
    return {
        "events": events,
        "applied_index": snapshot.get("applied_index", 0),
    }


def _query_timeout(exc: Exception) -> HTTPException:
    """Convert a query timeout into the API's service-unavailable response."""
    # 0. Return the prepared result
    return HTTPException(
        status_code=503, detail={"reason": "query_timeout"}
    )


def _unavailable(exc: Exception) -> HTTPException:
    """Map a missing leader or an unreachable replica to 503, not 500."""
    # 0. Return the prepared result
    return HTTPException(status_code=503, detail={"reason": str(exc)})


def _enforce_auth_rate_limit(request, route: str) -> None:
    """Reject authentication requests that exceed the client rate limit."""
    # 0. Update or initialize state
    host = request.client.host if request.client is not None else "unknown"
    # 1. Apply conditional handling
    if auth_limiter.allow(f"{route}:{host}"):
        return
    # 2. Report the error condition
    raise HTTPException(
        status_code=429,
        detail={"reason": "too_many_auth_attempts"},
        headers={"Retry-After": str(int(auth_limiter.window_seconds))},
    )


app = (
    FastAPI(
        title="SD Calendario",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    if FastAPI is not None
    else None
)
if app is not None:
    app.add_middleware(SecurityMiddleware, max_body_bytes=MAX_REQUEST_BYTES)


def _truthy_environment(name: str) -> bool:
    """Return whether a boolean environment flag is explicitly enabled."""
    # 0. Return the prepared result
    return str(os.environ.get(name, "")).strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


def _device_keys_for(user_id: str) -> Dict[str, str]:
    """Return the registered device public keys for one user."""
    # 0. Update or initialize state
    cluster = get_cluster()
    # 1. Handle guarded operations and failures
    try:
        if cluster is not None:
            method = getattr(cluster, "device_keys_snapshot", None)
            if not callable(method):
                return {}
            keys = method(user_id)
        else:
            keys = resolve(call_coordinator("device_keys_snapshot", user_id))
    except NoLeaderError as exc:
        raise _unavailable(exc) from exc
    except _QUERY_TIMEOUT_ERRORS as exc:
        raise _query_timeout(exc) from exc
    # 2. Apply conditional handling
    if not isinstance(keys, dict):
        return {}
    # 3. Return the prepared result
    return {
        key_id: public_key
        for key_id, public_key in keys.items()
        if isinstance(key_id, str) and isinstance(public_key, str)
    }


def _verify_command_signature(command: Dict[str, Any], user_id: str) -> None:
    """Enforce registered Ed25519 signatures once a key is registered."""
    # 0. Handle guarded operations and failures
    try:
        envelope = Envelope.from_dict(command)
    except (KeyError, TypeError, ValueError):
        # Malformed envelopes are rejected by the state machine as before.
        return
    # Fail closed when the registered-key snapshot cannot be read: allowing
    # the command through would let a client bypass signature enforcement
    # during leader changes or a transient snapshot timeout.
    # 1. Update or initialize state
    registered = _device_keys_for(user_id)
    # 2. Update or initialize state
    strict = _truthy_environment(ENV_REQUIRE_SIGNATURES)
    # 3. Apply conditional handling
    if not (
        registered
        or strict
        or envelope.signature is not None
        or envelope.key_id.startswith("did:")
    ):
        # Legacy token-authenticated command without a registered device key.
        return
    # 4. Apply conditional handling
    if not envelope.key_id:
        raise HTTPException(
            status_code=403, detail={"reason": "signature_required"}
        )
    # 5. Apply conditional handling
    if envelope.key_id not in registered:
        if envelope.signature is None:
            raise HTTPException(
                status_code=403, detail={"reason": "signature_required"}
            )
        raise HTTPException(
            status_code=403, detail={"reason": "key_not_registered"}
        )
    # 6. Apply conditional handling
    if envelope.signature is None:
        raise HTTPException(
            status_code=403, detail={"reason": "signature_required"}
        )
    # 7. Handle guarded operations and failures
    try:
        public_key = Ed25519PublicKey.from_public_bytes(
            bytes.fromhex(registered[envelope.key_id])
        )
    except (TypeError, ValueError) as exc:
        raise HTTPException(
            status_code=403, detail={"reason": "invalid_signature"}
        ) from exc
    # 8. Apply conditional handling
    if not envelope.verify(public_key):
        raise HTTPException(
            status_code=403, detail={"reason": "invalid_signature"}
        )


def _account_snapshot() -> Dict[str, Any]:
    """Return the current account records from the active coordinator."""
    # 0. Update or initialize state
    cluster = get_cluster()
    # 1. Handle guarded operations and failures
    try:
        if cluster is not None:
            return cluster.accounts_snapshot()
        return resolve(call_coordinator("accounts_snapshot"))
    except NoLeaderError as exc:
        raise HTTPException(
            status_code=503, detail={"reason": str(exc)}
        ) from exc
    except _QUERY_TIMEOUT_ERRORS as exc:
        raise _query_timeout(exc) from exc


def _registered_user_ids() -> Set[str]:
    """Collect user IDs registered in account state or token configuration."""
    # 0. Update or initialize state
    user_ids = set(_account_snapshot())
    # 1. Handle guarded operations and failures
    try:
        user_ids.update(TokenRegistry.from_environment().user_ids)
    except AuthenticationNotConfigured:
        pass
    except ValueError as exc:
        raise HTTPException(
            status_code=503,
            detail={"reason": "authentication_configuration_invalid"},
        ) from exc
    # 2. Return the prepared result
    return user_ids


if app is not None:
    @app.post("/v1/auth/register", status_code=201)
    def register_account(credentials: Dict[str, Any], request: Request):
        """Register account."""
        # 0. Execute the operation
        _enforce_auth_rate_limit(request, "register")
        # 1. Handle guarded operations and failures
        try:
            signer = TokenSigner.from_environment()
        except AuthenticationNotConfigured as exc:
            raise HTTPException(
                status_code=503, detail={"reason": "authentication_not_configured"}
            ) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=503,
                detail={"reason": "authentication_configuration_invalid"},
            ) from exc
        # 2. Handle guarded operations and failures
        try:
            user_id = normalize_user_id(credentials.get("user_id"))
            password = hash_password(credentials.get("password"))
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"reason": str(exc)}
            ) from exc

        # 3. Update or initialize state
        command = {
            "internal_type": "REGISTER_ACCOUNT",
            "user_id": user_id,
            **password,
        }
        # 4. Update or initialize state
        cluster = get_cluster()
        # 5. Apply conditional handling
        if cluster is not None:
            try:
                result = cluster.propose(command)
            except NoLeaderError as exc:
                raise HTTPException(
                    status_code=503, detail={"reason": str(exc)}
                ) from exc
            if result is None:
                raise HTTPException(
                    status_code=503,
                    detail={"reason": "raft: account not committed (no quorum)"},
                )
        else:
            result = resolve(call_coordinator("apply", command))

        # 6. Update or initialize state
        code = int(result["code"])
        # 7. Apply conditional handling
        if code != 200:
            raise HTTPException(status_code=code, detail=result["result"])
        # 8. Return the prepared result
        return {
            "access_token": signer.issue(user_id),
            "token_type": "bearer",
            "user_id": user_id,
        }

    @app.post("/v1/auth/login")
    def login(credentials: Dict[str, Any], request: Request):
        """Validate account credentials and issue an access token."""
        # 0. Execute the operation
        _enforce_auth_rate_limit(request, "login")
        # 1. Handle guarded operations and failures
        try:
            signer = TokenSigner.from_environment()
        except AuthenticationNotConfigured as exc:
            raise HTTPException(
                status_code=503, detail={"reason": "authentication_not_configured"}
            ) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=503,
                detail={"reason": "authentication_configuration_invalid"},
            ) from exc
        # 2. Handle guarded operations and failures
        try:
            user_id = normalize_user_id(credentials.get("user_id"))
        except ValueError:
            user_id = ""
        # 3. Update or initialize state
        account = _account_snapshot().get(user_id)
        # 4. Update or initialize state
        verified = verify_password(credentials.get("password"), account)
        # 5. Apply conditional handling
        if account is None or not verified:
            raise HTTPException(
                status_code=401, detail={"reason": "invalid_credentials"}
            )
        # 6. Return the prepared result
        return {
            "access_token": signer.issue(user_id),
            "token_type": "bearer",
            "user_id": user_id,
        }

    @app.get("/v1/auth/me")
    def current_account(user_id: str = Depends(authenticated_user)):
        """Return the identity of the authenticated account."""
        # 0. Return the prepared result
        return {"user_id": user_id}

    @app.post("/v1/users/validate")
    def validate_user(
        body: Dict[str, Any],
        user_id: str = Depends(authenticated_user),
    ):
        """Validate user."""
        # 0. Remove state that is no longer needed
        del user_id
        # 1. Handle guarded operations and failures
        try:
            candidate = normalize_user_id(body.get("user_id"))
        except ValueError:
            return {"exists": False}
        # 2. Return the prepared result
        return {"exists": candidate in _registered_user_ids()}

    @app.get("/v1/users/search")
    def search_users(
        q: str = "",
        user_id: str = Depends(authenticated_user),
    ):
        """Return registered user IDs that start with the search text."""
        # 0. Remove state that is no longer needed
        del user_id
        # 1. Update or initialize state
        query = q.strip().lower()
        # 2. Update or initialize state
        matches = (
            candidate
            for candidate in _registered_user_ids()
            if not query or candidate.startswith(query)
        )
        # 3. Return the prepared result
        return {"users": sorted(matches)[:20]}

    @app.post("/v1/keys")
    def register_device_key(
        body: Dict[str, Any],
        user_id: str = Depends(authenticated_user),
    ):
        """Register (or confirm) the authenticated user's Ed25519 device key."""
        # 0. Update or initialize state
        public_key = body.get("public_key")
        # 1. Apply conditional handling
        if isinstance(public_key, str):
            public_key = public_key.strip().lower()
        # 2. Update or initialize state
        command = {
            "internal_type": "REGISTER_DEVICE_KEY",
            "user_id": user_id,
            "key_id": body.get("key_id"),
            "public_key": public_key,
        }
        # 3. Update or initialize state
        cluster = get_cluster()
        # 4. Apply conditional handling
        if cluster is not None:
            try:
                result = cluster.propose(command)
            except NoLeaderError as exc:
                raise HTTPException(
                    status_code=503, detail={"reason": str(exc)}
                ) from exc
            if result is None:
                raise HTTPException(
                    status_code=503,
                    detail={"reason": "raft: device key not committed (no quorum)"},
                )
        else:
            result = resolve(call_coordinator("apply", command))
        # 5. Update or initialize state
        code = int(result["code"])
        # 6. Apply conditional handling
        if code != 200:
            raise HTTPException(status_code=code, detail=result["result"])
        # 7. Return the prepared result
        return result["result"]

    @app.post("/v1/commands")
    @app.post("/v1/command")
    def apply_command(
        command: Dict[str, Any],
        user_id: str = Depends(authenticated_user),
    ):
        """Apply command."""
        # 0. Apply conditional handling
        if "internal_type" in command or command.get("type") == "EVALUATE":
            raise HTTPException(
                status_code=422, detail={"reason": "unsupported_command"}
            )
        # 1. Apply conditional handling
        if command.get("sender_id") != user_id:
            raise HTTPException(
                status_code=403, detail={"reason": "sender_identity_mismatch"}
            )
        # 2. Execute the operation
        _verify_command_signature(command, user_id)
        # 3. Update or initialize state
        payload = command.get("payload")
        # 4. Update or initialize state
        kind = (
            payload.get("kind", "group" if payload.get("participants") else "personal")
            if isinstance(payload, dict)
            else "personal"
        )
        # 5. Apply conditional handling
        if command.get("type") == "REQUEST" and str(kind).lower() == "group":
            participants = payload.get("participants", [])
            if isinstance(participants, list):
                registered_users = _registered_user_ids()
                for participant in participants:
                    candidate = (
                        participant
                        if isinstance(participant, str)
                        else participant.get("user_id")
                        if isinstance(participant, dict)
                        else None
                    )
                    if not isinstance(candidate, str):
                        continue
                    try:
                        normalized_candidate = normalize_user_id(candidate)
                    except ValueError:
                        normalized_candidate = ""
                    if (
                        normalized_candidate != candidate
                        or normalized_candidate not in registered_users
                    ):
                        raise HTTPException(
                            status_code=422,
                            detail={
                                "reason": "participant_not_registered",
                                "user_id": candidate,
                            },
                        )
        # 6. Apply conditional handling
        if command.get("type") == "SHARE_CALENDAR" and isinstance(payload, dict):
            recipients = payload.get("users", [])
            if isinstance(recipients, list):
                registered_users = _registered_user_ids()
                for candidate in recipients:
                    if not isinstance(candidate, str):
                        continue
                    try:
                        normalized_candidate = normalize_user_id(candidate)
                    except ValueError:
                        normalized_candidate = ""
                    if (
                        normalized_candidate != candidate
                        or normalized_candidate not in registered_users
                    ):
                        raise HTTPException(
                            status_code=422,
                            detail={
                                "reason": "share_user_not_registered",
                                "user_id": candidate,
                            },
                        )
            permissions = payload.get("permissions")
            if permissions is not None:
                if not isinstance(permissions, dict):
                    raise HTTPException(
                        status_code=422,
                        detail={"reason": "invalid_share_permissions"},
                    )
                if set(permissions) != set(recipients if isinstance(recipients, list) else []):
                    raise HTTPException(
                        status_code=422,
                        detail={"reason": "invalid_share_permissions"},
                    )
                if any(
                    value not in ("freebusy", "details", "edit")
                    for value in permissions.values()
                ):
                    raise HTTPException(
                        status_code=422,
                        detail={"reason": "invalid_share_permissions"},
                    )
        # 7. Update or initialize state
        cluster = get_cluster()
        # 8. Apply conditional handling
        if cluster is not None:
            try:
                result = cluster.propose(command)
            except NoLeaderError as exc:
                raise HTTPException(
                    status_code=503, detail={"reason": str(exc)}
                ) from exc
            if result is None:
                raise HTTPException(
                    status_code=503,
                    detail={"reason": "raft: command not committed (no quorum)"},
                )
            code = int(result["code"])
            if code != 200:
                raise HTTPException(status_code=code, detail=result)
            return result

        # 9. Update or initialize state
        result = resolve(call_coordinator("apply", command))
        # 10. Update or initialize state
        code = int(result["code"])
        # 11. Apply conditional handling
        if code != 200:
            raise HTTPException(status_code=code, detail=result)
        # 12. Return the prepared result
        return result

    @app.get("/v1/status")
    def status(user_id: str = Depends(authenticated_user)):
        """Return the current service or replica status."""
        # 0. Remove state that is no longer needed
        del user_id
        # 1. Update or initialize state
        cluster = get_cluster()
        # 2. Apply conditional handling
        if cluster is not None:
            return cluster.status()
        # 3. Return the prepared result
        return resolve(call_coordinator("status"))

    @app.get("/ready")
    def ready():
        """Report readiness only when authentication and the configured cluster are healthy."""
        # 0. Handle guarded operations and failures
        try:
            TokenSigner.from_environment()
        except AuthenticationNotConfigured as exc:
            raise HTTPException(
                status_code=503,
                detail={"reason": "authentication_not_configured"},
            ) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=503,
                detail={"reason": "authentication_configuration_invalid"},
            ) from exc
        # 1. Update or initialize state
        cluster = get_cluster()
        # 2. Apply conditional handling
        if cluster is None:
            return {"status": "ready", "mode": "local"}
        # 3. Update or initialize state
        status = cluster.status()
        # 4. Apply conditional handling
        if not status.get("quorum_available") or not status.get("leader_id"):
            raise HTTPException(
                status_code=503,
                detail={
                    "reason": "cluster_not_ready",
                    "leader_id": status.get("leader_id"),
                    "alive_replicas": status.get("alive_replicas", 0),
                    "quorum_size": status.get("quorum_size"),
                },
            )
        # 5. Return the prepared result
        return {"status": "ready", **status}

    @app.get("/v1/kv/{key}")
    def kv(key: str, user_id: str = Depends(authenticated_user)):
        """Return the user's visible snapshot or the requested event."""
        # 0. Update or initialize state
        cluster = get_cluster()
        # 1. Handle guarded operations and failures
        try:
            snapshot = (
                cluster.snapshot()
                if cluster is not None
                else resolve(call_coordinator("snapshot"))
            )
        except NoLeaderError as exc:
            raise _unavailable(exc) from exc
        except _QUERY_TIMEOUT_ERRORS as exc:
            raise _query_timeout(exc) from exc
        # 2. Update or initialize state
        visible = _visible_snapshot(snapshot, user_id)
        # 3. Apply conditional handling
        if key == "*":
            return visible
        # 4. Update or initialize state
        event = visible["events"].get(key)
        # 5. Apply conditional handling
        if event is None:
            return {"key": key, "value": None, "found": False}
        # 6. Return the prepared result
        return {"key": key, "value": event, "found": True}

    @app.get("/v1/availability")
    def availability(
        users: Optional[str] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        exclude_uid: Optional[str] = None,
        user_id: str = Depends(authenticated_user),
    ):
        """Return the requested users' busy windows for the time range."""
        # 0. Update or initialize state
        selected = [user for user in users.split(",") if user] if users else [user_id]
        # 1. Update or initialize state
        cluster = get_cluster()
        # 2. Update or initialize state
        query_args = (selected, start, end, user_id)
        # 3. Apply conditional handling
        if exclude_uid is not None:
            query_args += (exclude_uid,)
        # 4. Handle guarded operations and failures
        try:
            if cluster is not None:
                return cluster.availability(*query_args)
            return resolve(
                call_coordinator("availability", *query_args)
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"reason": str(exc)}
            ) from exc
        except NoLeaderError as exc:
            raise _unavailable(exc) from exc
        except _QUERY_TIMEOUT_ERRORS as exc:
            raise _query_timeout(exc) from exc

    @app.get("/v1/conflicts")
    def conflicts(
        user: str,
        start: str,
        end: str,
        exclude_uid: Optional[str] = None,
        user_id: str = Depends(authenticated_user),
    ):
        """Return events that overlap the requested time range."""
        # 0. Apply conditional handling
        if user != user_id:
            raise HTTPException(
                status_code=403, detail={"reason": "conflicts_are_self_only"}
            )
        # 1. Update or initialize state
        cluster = get_cluster()
        # 2. Handle guarded operations and failures
        try:
            if cluster is not None:
                return cluster.conflicts(user, start, end, exclude_uid)
            return resolve(
                call_coordinator("conflicts", user, start, end, exclude_uid)
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"reason": str(exc)}
            ) from exc
        except NoLeaderError as exc:
            raise _unavailable(exc) from exc
        except _QUERY_TIMEOUT_ERRORS as exc:
            raise _query_timeout(exc) from exc

    @app.get("/v1/sync")
    def sync(
        since: int = 0,
        limit: int = 100,
        include_snapshot: bool = True,
        user_id: str = Depends(authenticated_user),
    ):
        """Return synchronization data after the supplied cursor."""
        # 0. Update or initialize state
        cluster = get_cluster()
        # 1. Handle guarded operations and failures
        try:
            if cluster is not None:
                wait_for_sync = getattr(cluster, "sync_wait", None)
                if not include_snapshot and callable(wait_for_sync):
                    return wait_for_sync(
                        since,
                        limit,
                        user_id,
                        include_snapshot,
                        MAX_SYNC_WAIT_SECONDS,
                    )
                return cluster.sync(since, limit, user_id, include_snapshot)
            coordinator = get_coordinator()
            wait_for_sync = getattr(coordinator, "sync_wait", None)
            if not include_snapshot and callable(wait_for_sync):
                return resolve(
                    wait_for_sync(
                        since,
                        limit,
                        user_id,
                        include_snapshot,
                        MAX_SYNC_WAIT_SECONDS,
                    )
                )
            return resolve(
                call_coordinator("sync", since, limit, user_id, include_snapshot)
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail={"reason": str(exc)}
            ) from exc
        except NoLeaderError as exc:
            raise _unavailable(exc) from exc
        except _QUERY_TIMEOUT_ERRORS as exc:
            raise _query_timeout(exc) from exc

    @app.get("/health")
    def health():
        """Return the API liveness response."""
        # 0. Return the prepared result
        return {"status": "ok"}
