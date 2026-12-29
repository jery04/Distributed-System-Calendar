"""Provides canonical JSON serialization and ULID validation for the protocol."""
import json  # Imports json for implementation support
from typing import Any  # Imports Any from typing for implementation support

ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def canonicalize(value: Any) -> str:
    """Return a deterministic JSON representation."""
    # 0. Execute the operation
    canonical_bytes(value)
    # 1. Return the prepared result
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def canonical_bytes(value: Any) -> bytes:
    """Validate and serialize JSON as canonical bytes for signatures."""
    # 0. Execute the operation
    _reject_float(value)
    # 1. Apply conditional handling
    if isinstance(value, bytes):
        return bytes.fromhex(value.decode("ascii"))
    # 2. Return the prepared result
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")


def _reject_float(value: Any) -> None:
    """Reject float."""
    # 0. Apply conditional handling
    if isinstance(value, float):
        raise ValueError("protocol: floats are not allowed")
    # 1. Apply conditional handling
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("protocol: JSON object keys must be strings")
            _reject_float(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_float(item)


def is_ulid(value: str) -> bool:
    """Return whether ulid."""
    # 0. Apply conditional handling
    if not isinstance(value, str) or len(value) != 26:
        return False
    # 1. Apply conditional handling
    if value[0] > "7":
        return False
    # 2. Return the prepared result
    return all(char in ULID_ALPHABET for char in value)
