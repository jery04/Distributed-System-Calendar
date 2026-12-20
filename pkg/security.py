"""Authenticated encryption helpers for local data at rest.

The format is versioned and self-describing so readers can reject malformed
or tampered values. Keys are 32 random bytes, stored as base64url text in a
separate owner-only file or supplied through the environment.
"""

import base64
import binascii
import os
import secrets
from pathlib import Path
from typing import Mapping, Optional, Union

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

KEY_SIZE = 32
NONCE_SIZE = 12
BINARY_PREFIX = b"SDCE1"
TEXT_PREFIX = "enc:v1:"
ENV_DATA_KEY = "SDCAL_DATA_ENCRYPTION_KEY"
ENV_DATA_KEY_FILE = "SDCAL_DATA_ENCRYPTION_KEY_FILE"


def generate_key() -> bytes:
    """Return a fresh random 256-bit encryption key."""
    return secrets.token_bytes(KEY_SIZE)


def encode_key(key: bytes) -> str:
    """Encode raw key bytes as unpadded base64url text."""
    _validate_key(key)
    return base64.urlsafe_b64encode(key).rstrip(b"=").decode("ascii")


def decode_key(value: str) -> bytes:
    """Parse a base64url or hexadecimal 256-bit key and validate its size."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("encryption key must be non-empty text")
    text = value.strip()
    try:
        if len(text) == KEY_SIZE * 2:
            try:
                key = bytes.fromhex(text)
            except ValueError:
                key = _decode_base64(text)
        else:
            key = _decode_base64(text)
    except (ValueError, binascii.Error) as exc:
        raise ValueError("encryption key is not valid base64url or hex") from exc
    _validate_key(key)
    return key


def load_or_create_key_file(path: Union[str, os.PathLike]) -> bytes:
    """Read an existing key file or atomically create it with mode 0600."""
    key_path = Path(path)
    key_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        existing = key_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        key = generate_key()
        payload = (encode_key(key) + "\n").encode("ascii")
        try:
            descriptor = os.open(
                str(key_path),
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
        except FileExistsError:
            return load_or_create_key_file(key_path)
        try:
            fchmod = getattr(os, "fchmod", None)
            if fchmod is not None:
                fchmod(descriptor, 0o600)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(payload)
        except Exception:
            try:
                key_path.unlink()
            except OSError:
                pass
            raise
        return key
    except OSError as exc:
        raise ValueError(
            f"cannot read encryption key file {key_path}: {exc}"
        ) from exc
    key = decode_key(existing)
    _restrict_permissions(key_path, 0o600)
    return key


def _restrict_permissions(path: Path, mode: int) -> None:
    """Tighten permissions on an existing key file when possible."""
    try:
        current = path.stat().st_mode & 0o777
        if current & 0o077:
            path.chmod(mode)
    except OSError:
        pass


def key_from_environment(
    environ: Optional[Mapping[str, str]] = None,
) -> Optional[bytes]:
    """Resolve a data encryption key from the environment when configured."""
    env = os.environ if environ is None else environ
    raw = env.get(ENV_DATA_KEY)
    if raw is not None and raw.strip():
        return decode_key(raw)
    path = env.get(ENV_DATA_KEY_FILE)
    if path is not None and path.strip():
        return load_or_create_key_file(path.strip())
    return None


def encrypt_bytes(key: bytes, plaintext: bytes, aad: bytes = b"") -> bytes:
    """Encrypt bytes with AES-256-GCM, binding optional associated data."""
    _validate_key(key)
    if not isinstance(plaintext, bytes):
        raise TypeError("plaintext must be bytes")
    if not isinstance(aad, bytes):
        raise TypeError("associated data must be bytes")
    nonce = secrets.token_bytes(NONCE_SIZE)
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)
    return BINARY_PREFIX + nonce + ciphertext


def decrypt_bytes(key: bytes, payload: bytes, aad: bytes = b"") -> bytes:
    """Decrypt and authenticate a value produced by ``encrypt_bytes``."""
    _validate_key(key)
    if not isinstance(payload, bytes):
        raise TypeError("ciphertext must be bytes")
    if not payload.startswith(BINARY_PREFIX):
        raise ValueError("encrypted value has an unknown format")
    body = payload[len(BINARY_PREFIX):]
    if len(body) <= NONCE_SIZE:
        raise ValueError("encrypted value is truncated")
    nonce = body[:NONCE_SIZE]
    ciphertext = body[NONCE_SIZE:]
    try:
        return AESGCM(key).decrypt(nonce, ciphertext, aad)
    except InvalidTag as exc:
        raise ValueError("encrypted value failed authentication") from exc


def encrypt_text(key: bytes, plaintext: str, aad: bytes = b"") -> str:
    """Encrypt UTF-8 text into a prefixed ASCII value for TEXT columns."""
    if not isinstance(plaintext, str):
        raise TypeError("text plaintext must be str")
    token = encrypt_bytes(key, plaintext.encode("utf-8"), aad)
    return TEXT_PREFIX + base64.urlsafe_b64encode(token).rstrip(b"=").decode(
        "ascii"
    )


def decrypt_text(key: bytes, value: str, aad: bytes = b"") -> str:
    """Decrypt a prefixed value, passing legacy plaintext values through."""
    if not isinstance(value, str):
        raise ValueError("encrypted text value must be str")
    if not value.startswith(TEXT_PREFIX):
        return value
    encoded = value[len(TEXT_PREFIX):]
    try:
        token = _decode_base64(encoded)
        plaintext = decrypt_bytes(key, token, aad)
        return plaintext.decode("utf-8")
    except (ValueError, UnicodeDecodeError, binascii.Error) as exc:
        if isinstance(exc, ValueError) and "authentication" in str(exc):
            raise
        raise ValueError("encrypted text value is invalid") from exc


def _decode_base64(value: str) -> bytes:
    """Decode unpadded base64url text strictly."""
    try:
        return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except (ValueError, binascii.Error) as exc:
        raise ValueError("invalid base64url data") from exc


def _validate_key(key: bytes) -> None:
    """Reject keys that are not exactly 256 bits."""
    if not isinstance(key, (bytes, bytearray)) or len(key) != KEY_SIZE:
        raise ValueError("encryption key must be exactly 32 bytes")
