"""Account credentials and bearer-token identity for calendar API requests."""

import base64  # Imports base64 for implementation support
import hashlib  # Imports hashlib for implementation support
import hmac  # Imports hmac for implementation support
import json  # Imports json for implementation support
import os  # Imports os for implementation support
import re  # Imports re for implementation support
import secrets  # Imports secrets for implementation support
import time  # Imports time for implementation support
from typing import Dict, Iterable, Mapping, Optional  # Imports Dict, Iterable, Mapping, Optional from typing for implementation support

from pkg.protocol.envelope import RESERVED_USER_IDS  # Imports RESERVED_USER_IDS from pkg.protocol.envelope for implementation support

USERNAME_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_.-]{2,31}$")
PASSWORD_ITERATIONS = 310_000
PASSWORD_KDF = "scrypt"
PASSWORD_SCRYPT_N = 2 ** 14
PASSWORD_SCRYPT_R = 8
PASSWORD_SCRYPT_P = 1
PASSWORD_SCRYPT_MAXMEM = 64 * 1024 * 1024
PASSWORD_HASH_BYTES = 32
TOKEN_LIFETIME_SECONDS = 30 * 24 * 60 * 60

# Secrets supplied by cluster.yaml live in memory rather than os.environ so
# they are not visible to child processes or /proc/<pid>/environ.
_runtime_secrets: Optional[Dict[str, str]] = None


def configure_runtime_secrets(
    *, auth_secret: Optional[str] = None, api_tokens: Optional[str] = None
) -> None:
    """Install runtime API secrets that take precedence over the environment."""
    # 0. Process the next implementation step
    global _runtime_secrets
    # 1. Update or initialize typed state
    values: Dict[str, str] = {}
    # 2. Apply conditional handling
    if auth_secret is not None:
        values["SDCAL_AUTH_SECRET"] = auth_secret
    # 3. Apply conditional handling
    if api_tokens is not None:
        values["SDCAL_API_TOKENS"] = api_tokens
    # 4. Update or initialize state
    _runtime_secrets = values


def clear_runtime_secrets() -> None:
    """Discard runtime API secrets and fall back to the environment."""
    # 0. Process the next implementation step
    global _runtime_secrets
    # 1. Update or initialize state
    _runtime_secrets = None


def runtime_secrets_configured() -> bool:
    """Report whether runtime API secrets are currently installed."""
    # 0. Return the prepared result
    return _runtime_secrets is not None


def _secret_setting(name: str) -> str:
    """Return a runtime secret when configured, otherwise the environment."""
    # 0. Apply conditional handling
    if _runtime_secrets is not None and name in _runtime_secrets:
        return _runtime_secrets[name]
    # 1. Return the prepared result
    return os.environ.get(name, "")


# Used to spend the same password-hashing work when the account does not
# exist, so login timing does not reveal which user IDs are registered.
_DUMMY_ACCOUNT = {
    "password_salt": "00" * 16,
    "password_hash": "00" * 32,
    "password_kdf": PASSWORD_KDF,
}


class AuthenticationNotConfigured(RuntimeError):
    """Raised when the API has no configured user tokens."""


class TokenSigner:
    """Issue and verify expiring bearer tokens using a shared server secret."""

    # 0. Define a supporting implementation
    def __init__(self, secret: str) -> None:
        """Initialize the instance and its required state."""
        # 0. Apply conditional handling
        if len(secret.encode("utf-8")) < 32:
            raise ValueError("auth: SDCAL_AUTH_SECRET must be at least 32 bytes")
        # 1. Update or initialize state
        self._secret = secret.encode("utf-8")

    @classmethod
    # 1. Define a supporting implementation
    def from_environment(cls) -> "TokenSigner":
        """Build the configured instance from runtime secrets or environment."""
        # 0. Update or initialize state
        secret = _secret_setting("SDCAL_AUTH_SECRET")
        # 1. Apply conditional handling
        if not secret:
            raise AuthenticationNotConfigured(
                "auth: configure SDCAL_AUTH_SECRET before serving calendar data"
            )
        # 2. Return the prepared result
        return cls(secret)

    # 2. Define a supporting implementation
    def issue(self, user_id: str) -> str:
        """Create a signed bearer token for the specified user."""
        # 0. Update or initialize state
        payload = json.dumps(
            {"sub": user_id, "exp": int(time.time()) + TOKEN_LIFETIME_SECONDS},
            separators=(",", ":"),
        ).encode("utf-8")
        # 1. Update or initialize state
        encoded = base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")
        # 2. Update or initialize state
        signature = hmac.new(
            self._secret, encoded.encode("ascii"), hashlib.sha256
        ).digest()
        # 3. Return the prepared result
        return f"{encoded}.{base64.urlsafe_b64encode(signature).rstrip(b'=').decode('ascii')}"

    # 3. Define a supporting implementation
    def authenticate(self, token: str) -> str:
        """Validate the bearer token and return its associated user ID."""
        # 0. Handle guarded operations and failures
        try:
            encoded, encoded_signature = token.split(".", 1)
            signature = _decode_base64(encoded_signature)
            payload = json.loads(_decode_base64(encoded))
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("auth: invalid bearer token") from exc

        # 1. Update or initialize state
        expected = hmac.new(
            self._secret, encoded.encode("ascii"), hashlib.sha256
        ).digest()
        # 2. Apply conditional handling
        if not hmac.compare_digest(signature, expected):
            raise ValueError("auth: invalid bearer token")
        # 3. Apply conditional handling
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("sub"), str)
            or not isinstance(payload.get("exp"), int)
            or payload["exp"] <= int(time.time())
        ):
            raise ValueError("auth: invalid bearer token")
        # 4. Return the prepared result
        return payload["sub"]


def _decode_base64(value: str) -> bytes:
    """Decode base64."""
    # 0. Return the prepared result
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def normalize_user_id(value: object) -> str:
    """Normalize user id."""
    # 0. Apply conditional handling
    if not isinstance(value, str):
        raise ValueError("invalid_user_id")
    # 1. Update or initialize state
    normalized = value.strip().lower()
    # 2. Apply conditional handling
    if normalized in RESERVED_USER_IDS:
        raise ValueError("invalid_user_id")
    # 3. Apply conditional handling
    if not USERNAME_PATTERN.fullmatch(normalized):
        raise ValueError("invalid_user_id")
    # 4. Return the prepared result
    return normalized


def _scrypt_digest(encoded_password: bytes, salt: bytes) -> bytes:
    """Derive a 32-byte scrypt digest for already-encoded password bytes."""
    # 0. Return the prepared result
    return hashlib.scrypt(
        encoded_password,
        salt=salt,
        n=PASSWORD_SCRYPT_N,
        r=PASSWORD_SCRYPT_R,
        p=PASSWORD_SCRYPT_P,
        maxmem=PASSWORD_SCRYPT_MAXMEM,
        dklen=PASSWORD_HASH_BYTES,
    )


def _hash_password_bytes(password: str, salt: bytes) -> bytes:
    """Derive a 32-byte scrypt digest for a new account password."""
    # 0. Return the prepared result
    return _scrypt_digest(password.encode("utf-8"), salt)


def hash_password(password: object) -> Dict[str, str]:
    """Hash a password with scrypt and per-account random salt."""
    # 0. Apply conditional handling
    if not isinstance(password, str) or not 8 <= len(password) <= 256:
        raise ValueError("weak_password")
    # 1. Update or initialize state
    salt = secrets.token_bytes(16)
    # 2. Update or initialize state
    digest = _hash_password_bytes(password, salt)
    # 3. Return the prepared result
    return {
        "password_salt": salt.hex(),
        "password_hash": digest.hex(),
        "password_kdf": PASSWORD_KDF,
    }


def verify_password(password: object, account: Dict[str, str]) -> bool:
    """Verify a password against a scrypt or legacy PBKDF2 account record."""
    # 0. Apply conditional handling
    if account is None:
        account = _DUMMY_ACCOUNT
    # 1. Apply conditional handling
    if not isinstance(password, str):
        return False
    # 2. Handle guarded operations and failures
    try:
        salt = bytes.fromhex(account["password_salt"])
        expected = bytes.fromhex(account["password_hash"])
    except (KeyError, TypeError, ValueError):
        return False
    # 3. Update or initialize state
    kdf = account.get("password_kdf", "pbkdf2-sha256")
    # 4. Update or initialize state
    encoded = password.encode("utf-8", "surrogatepass")
    # 5. Handle guarded operations and failures
    try:
        if kdf == PASSWORD_KDF:
            actual = _scrypt_digest(encoded, salt)
        elif kdf == "pbkdf2-sha256":
            actual = hashlib.pbkdf2_hmac(
                "sha256", encoded, salt, PASSWORD_ITERATIONS
            )
        else:
            return False
    except (ValueError, TypeError):
        return False
    # 6. Return the prepared result
    return hmac.compare_digest(actual, expected)


class TokenRegistry:
    """Resolve bearer tokens to calendar user IDs without retaining raw tokens."""

    # 0. Define a supporting implementation
    def __init__(self, users_to_tokens: Dict[str, Iterable[str]]) -> None:
        """Initialize the instance and its required state."""
        # 0. Update or initialize typed state
        self._tokens: Dict[str, str] = {}
        # 1. Update or initialize state
        self.user_ids = frozenset(users_to_tokens)
        # 2. Iterate through the items
        for user_id, tokens in users_to_tokens.items():
            if not isinstance(user_id, str) or not user_id.strip():
                raise ValueError("auth: user IDs must be non-empty strings")
            for token in tokens:
                if not isinstance(token, str) or len(token) < 32:
                    raise ValueError("auth: bearer tokens must be at least 32 characters")
                digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
                if digest in self._tokens and self._tokens[digest] != user_id:
                    raise ValueError("auth: a token cannot belong to multiple users")
                self._tokens[digest] = user_id

    @classmethod
    # 1. Define a supporting implementation
    def from_environment(cls) -> "TokenRegistry":
        """Build the configured instance from runtime secrets or environment."""
        # 0. Update or initialize state
        raw = _secret_setting("SDCAL_API_TOKENS")
        # 1. Apply conditional handling
        if not raw:
            raise AuthenticationNotConfigured(
                "auth: configure SDCAL_API_TOKENS before serving calendar data"
            )
        # 2. Handle guarded operations and failures
        try:
            configured = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("auth: SDCAL_API_TOKENS must be valid JSON") from exc
        # 3. Apply conditional handling
        if not isinstance(configured, dict) or not configured:
            raise ValueError("auth: SDCAL_API_TOKENS must map users to tokens")

        # 4. Update or initialize typed state
        users_to_tokens: Dict[str, Iterable[str]] = {}
        # 5. Iterate through the items
        for user_id, tokens in configured.items():
            if isinstance(tokens, str):
                users_to_tokens[user_id] = [tokens]
            elif isinstance(tokens, list):
                users_to_tokens[user_id] = tokens
            else:
                raise ValueError(
                    "auth: each user must map to a token or a list of tokens"
                )
        # 6. Return the prepared result
        return cls(users_to_tokens)

    # 2. Define a supporting implementation
    def authenticate(self, token: str) -> str:
        """Validate the bearer token and return its associated user ID."""
        # 0. Update or initialize state
        digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
        # 1. Iterate through the items
        for configured_digest, user_id in self._tokens.items():
            if secrets.compare_digest(digest, configured_digest):
                return user_id
        # 2. Report the error condition
        raise ValueError("auth: invalid bearer token")
