"""Account credentials and bearer-token identity for calendar API requests."""

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from typing import Dict, Iterable, Mapping, Optional

from pkg.protocol.envelope import RESERVED_USER_IDS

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
    global _runtime_secrets
    values: Dict[str, str] = {}
    if auth_secret is not None:
        values["SDCAL_AUTH_SECRET"] = auth_secret
    if api_tokens is not None:
        values["SDCAL_API_TOKENS"] = api_tokens
    _runtime_secrets = values


def clear_runtime_secrets() -> None:
    """Discard runtime API secrets and fall back to the environment."""
    global _runtime_secrets
    _runtime_secrets = None


def runtime_secrets_configured() -> bool:
    """Report whether runtime API secrets are currently installed."""
    return _runtime_secrets is not None


def _secret_setting(name: str) -> str:
    """Return a runtime secret when configured, otherwise the environment."""
    if _runtime_secrets is not None and name in _runtime_secrets:
        return _runtime_secrets[name]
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

    def __init__(self, secret: str) -> None:
        """Initialize the instance and its required state."""
        if len(secret.encode("utf-8")) < 32:
            raise ValueError("auth: SDCAL_AUTH_SECRET must be at least 32 bytes")
        self._secret = secret.encode("utf-8")

    @classmethod
    def from_environment(cls) -> "TokenSigner":
        """Build the configured instance from runtime secrets or environment."""
        secret = _secret_setting("SDCAL_AUTH_SECRET")
        if not secret:
            raise AuthenticationNotConfigured(
                "auth: configure SDCAL_AUTH_SECRET before serving calendar data"
            )
        return cls(secret)

    def issue(self, user_id: str) -> str:
        """Create a signed bearer token for the specified user."""
        payload = json.dumps(
            {"sub": user_id, "exp": int(time.time()) + TOKEN_LIFETIME_SECONDS},
            separators=(",", ":"),
        ).encode("utf-8")
        encoded = base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")
        signature = hmac.new(
            self._secret, encoded.encode("ascii"), hashlib.sha256
        ).digest()
        return f"{encoded}.{base64.urlsafe_b64encode(signature).rstrip(b'=').decode('ascii')}"

    def authenticate(self, token: str) -> str:
        """Validate the bearer token and return its associated user ID."""
        try:
            encoded, encoded_signature = token.split(".", 1)
            signature = _decode_base64(encoded_signature)
            payload = json.loads(_decode_base64(encoded))
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("auth: invalid bearer token") from exc

        expected = hmac.new(
            self._secret, encoded.encode("ascii"), hashlib.sha256
        ).digest()
        if not hmac.compare_digest(signature, expected):
            raise ValueError("auth: invalid bearer token")
        if (
            not isinstance(payload, dict)
            or not isinstance(payload.get("sub"), str)
            or not isinstance(payload.get("exp"), int)
            or payload["exp"] <= int(time.time())
        ):
            raise ValueError("auth: invalid bearer token")
        return payload["sub"]


def _decode_base64(value: str) -> bytes:
    """Decode base64."""
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def normalize_user_id(value: object) -> str:
    """Normalize user id."""
    if not isinstance(value, str):
        raise ValueError("invalid_user_id")
    normalized = value.strip().lower()
    if normalized in RESERVED_USER_IDS:
        raise ValueError("invalid_user_id")
    if not USERNAME_PATTERN.fullmatch(normalized):
        raise ValueError("invalid_user_id")
    return normalized


def _scrypt_digest(encoded_password: bytes, salt: bytes) -> bytes:
    """Derive a 32-byte scrypt digest for already-encoded password bytes."""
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
    return _scrypt_digest(password.encode("utf-8"), salt)


def hash_password(password: object) -> Dict[str, str]:
    """Hash a password with scrypt and per-account random salt."""
    if not isinstance(password, str) or not 8 <= len(password) <= 256:
        raise ValueError("weak_password")
    salt = secrets.token_bytes(16)
    digest = _hash_password_bytes(password, salt)
    return {
        "password_salt": salt.hex(),
        "password_hash": digest.hex(),
        "password_kdf": PASSWORD_KDF,
    }


def verify_password(password: object, account: Dict[str, str]) -> bool:
    """Verify a password against a scrypt or legacy PBKDF2 account record."""
    if account is None:
        account = _DUMMY_ACCOUNT
    if not isinstance(password, str):
        return False
    try:
        salt = bytes.fromhex(account["password_salt"])
        expected = bytes.fromhex(account["password_hash"])
    except (KeyError, TypeError, ValueError):
        return False
    kdf = account.get("password_kdf", "pbkdf2-sha256")
    encoded = password.encode("utf-8", "surrogatepass")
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
    return hmac.compare_digest(actual, expected)


class TokenRegistry:
    """Resolve bearer tokens to calendar user IDs without retaining raw tokens."""

    def __init__(self, users_to_tokens: Dict[str, Iterable[str]]) -> None:
        """Initialize the instance and its required state."""
        self._tokens: Dict[str, str] = {}
        self.user_ids = frozenset(users_to_tokens)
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
    def from_environment(cls) -> "TokenRegistry":
        """Build the configured instance from runtime secrets or environment."""
        raw = _secret_setting("SDCAL_API_TOKENS")
        if not raw:
            raise AuthenticationNotConfigured(
                "auth: configure SDCAL_API_TOKENS before serving calendar data"
            )
        try:
            configured = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("auth: SDCAL_API_TOKENS must be valid JSON") from exc
        if not isinstance(configured, dict) or not configured:
            raise ValueError("auth: SDCAL_API_TOKENS must map users to tokens")

        users_to_tokens: Dict[str, Iterable[str]] = {}
        for user_id, tokens in configured.items():
            if isinstance(tokens, str):
                users_to_tokens[user_id] = [tokens]
            elif isinstance(tokens, list):
                users_to_tokens[user_id] = tokens
            else:
                raise ValueError(
                    "auth: each user must map to a token or a list of tokens"
                )
        return cls(users_to_tokens)

    def authenticate(self, token: str) -> str:
        """Validate the bearer token and return its associated user ID."""
        digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
        for configured_digest, user_id in self._tokens.items():
            if secrets.compare_digest(digest, configured_digest):
                return user_id
        raise ValueError("auth: invalid bearer token")
