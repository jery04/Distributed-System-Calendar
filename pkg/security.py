"""Authenticated encryption helpers for local data at rest.

The format is versioned and self-describing so readers can reject malformed
or tampered values. Keys are 32 random bytes, stored as base64url text in a
separate owner-only file or supplied through the environment.
"""

import base64  # Imports base64 for implementation support
import binascii  # Imports binascii for implementation support
import os  # Imports os for implementation support
import secrets  # Imports secrets for implementation support
from pathlib import Path  # Imports Path from pathlib for implementation support
from typing import Mapping, Optional, Union  # Imports Mapping, Optional, Union from typing for implementation support

from cryptography.exceptions import InvalidTag  # Imports InvalidTag from cryptography.exceptions for implementation support
from cryptography.hazmat.primitives.ciphers.aead import AESGCM  # Imports AESGCM from cryptography.hazmat.primitives.ciphers.aead for implementation support

KEY_SIZE = 32
NONCE_SIZE = 12
BINARY_PREFIX = b"SDCE1"
TEXT_PREFIX = "enc:v1:"
ENV_DATA_KEY = "SDCAL_DATA_ENCRYPTION_KEY"
ENV_DATA_KEY_FILE = "SDCAL_DATA_ENCRYPTION_KEY_FILE"


def generate_key() -> bytes:
    """Return a fresh random 256-bit encryption key."""
    # 0. Return the prepared result
    return secrets.token_bytes(KEY_SIZE)


def encode_key(key: bytes) -> str:
    """Encode raw key bytes as unpadded base64url text."""
    # 0. Execute the operation
    _validate_key(key)
    # 1. Return the prepared result
    return base64.urlsafe_b64encode(key).rstrip(b"=").decode("ascii")


def decode_key(value: str) -> bytes:
    """Parse a base64url or hexadecimal 256-bit key and validate its size."""
    # 0. Apply conditional handling
    if not isinstance(value, str) or not value.strip():
        raise ValueError("encryption key must be non-empty text")
    # 1. Update or initialize state
    text = value.strip()
    # 2. Handle guarded operations and failures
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
    # 3. Execute the operation
    _validate_key(key)
    # 4. Return the prepared result
    return key


def load_or_create_key_file(path: Union[str, os.PathLike]) -> bytes:
    """Read an existing key file or atomically create it with mode 0600."""
    # 0. Update or initialize state
    key_path = Path(path)
    # 1. Execute the operation
    key_path.parent.mkdir(parents=True, exist_ok=True)
    # 2. Handle guarded operations and failures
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
    # 3. Update or initialize state
    key = decode_key(existing)
    # 4. Execute the operation
    _restrict_permissions(key_path, 0o600)
    # 5. Return the prepared result
    return key


def _restrict_permissions(path: Path, mode: int) -> None:
    """Tighten permissions on an existing key file when possible."""
    # 0. Handle guarded operations and failures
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
    # 0. Update or initialize state
    env = os.environ if environ is None else environ
    # 1. Update or initialize state
    raw = env.get(ENV_DATA_KEY)
    # 2. Apply conditional handling
    if raw is not None and raw.strip():
        return decode_key(raw)
    # 3. Update or initialize state
    path = env.get(ENV_DATA_KEY_FILE)
    # 4. Apply conditional handling
    if path is not None and path.strip():
        return load_or_create_key_file(path.strip())
    # 5. Return the prepared result
    return None


def encrypt_bytes(key: bytes, plaintext: bytes, aad: bytes = b"") -> bytes:
    """Encrypt bytes with AES-256-GCM, binding optional associated data."""
    # 0. Execute the operation
    _validate_key(key)
    # 1. Apply conditional handling
    if not isinstance(plaintext, bytes):
        raise TypeError("plaintext must be bytes")
    # 2. Apply conditional handling
    if not isinstance(aad, bytes):
        raise TypeError("associated data must be bytes")
    # 3. Update or initialize state
    nonce = secrets.token_bytes(NONCE_SIZE)
    # 4. Update or initialize state
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)
    # 5. Return the prepared result
    return BINARY_PREFIX + nonce + ciphertext


def decrypt_bytes(key: bytes, payload: bytes, aad: bytes = b"") -> bytes:
    """Decrypt and authenticate a value produced by ``encrypt_bytes``."""
    # 0. Execute the operation
    _validate_key(key)
    # 1. Apply conditional handling
    if not isinstance(payload, bytes):
        raise TypeError("ciphertext must be bytes")
    # 2. Apply conditional handling
    if not payload.startswith(BINARY_PREFIX):
        raise ValueError("encrypted value has an unknown format")
    # 3. Update or initialize state
    body = payload[len(BINARY_PREFIX):]
    # 4. Apply conditional handling
    if len(body) <= NONCE_SIZE:
        raise ValueError("encrypted value is truncated")
    # 5. Update or initialize state
    nonce = body[:NONCE_SIZE]
    # 6. Update or initialize state
    ciphertext = body[NONCE_SIZE:]
    # 7. Handle guarded operations and failures
    try:
        return AESGCM(key).decrypt(nonce, ciphertext, aad)
    except InvalidTag as exc:
        raise ValueError("encrypted value failed authentication") from exc


def encrypt_text(key: bytes, plaintext: str, aad: bytes = b"") -> str:
    """Encrypt UTF-8 text into a prefixed ASCII value for TEXT columns."""
    # 0. Apply conditional handling
    if not isinstance(plaintext, str):
        raise TypeError("text plaintext must be str")
    # 1. Update or initialize state
    token = encrypt_bytes(key, plaintext.encode("utf-8"), aad)
    # 2. Return the prepared result
    return TEXT_PREFIX + base64.urlsafe_b64encode(token).rstrip(b"=").decode(
        "ascii"
    )


def decrypt_text(key: bytes, value: str, aad: bytes = b"") -> str:
    """Decrypt a prefixed value, passing legacy plaintext values through."""
    # 0. Apply conditional handling
    if not isinstance(value, str):
        raise ValueError("encrypted text value must be str")
    # 1. Apply conditional handling
    if not value.startswith(TEXT_PREFIX):
        return value
    # 2. Update or initialize state
    encoded = value[len(TEXT_PREFIX):]
    # 3. Handle guarded operations and failures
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
    # 0. Handle guarded operations and failures
    try:
        return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except (ValueError, binascii.Error) as exc:
        raise ValueError("invalid base64url data") from exc


def _validate_key(key: bytes) -> None:
    """Reject keys that are not exactly 256 bits."""
    # 0. Apply conditional handling
    if not isinstance(key, (bytes, bytearray)) or len(key) != KEY_SIZE:
        raise ValueError("encryption key must be exactly 32 bytes")
