"""Defines signed and validated protocol messages exchanged by clients and the server."""
from dataclasses import dataclass, asdict  # Imports dataclass, asdict from dataclasses for implementation support
from hashlib import sha256  # Imports sha256 from hashlib for implementation support
from typing import Any, Dict, Mapping, Optional  # Imports Any, Dict, Mapping, Optional from typing for implementation support

from cryptography.exceptions import InvalidSignature  # Imports InvalidSignature from cryptography.exceptions for implementation support
from cryptography.hazmat.primitives import serialization  # Imports serialization from cryptography.hazmat.primitives for implementation support
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey  # Imports Ed25519PrivateKey, Ed25519PublicKey from cryptography.hazmat.primitives.asymmetric.ed25519 for implementation support

from .canonical import canonical_bytes  # Imports canonical_bytes from canonical for implementation support

VALID_TYPES = {
    "REQUEST", "REPLY", "COUNTER", "DECLINECOUNTER", "CANCEL",
    "CLOSE_POLL", "REOPEN", "REANCHOR", "BUSY_UPDATE", "SHARE_CALENDAR",
    "RESPOND_CALENDAR_SHARE", "EVALUATE",
}

# Identity used by the leader ticker for internal expiration commands. Clients
# must never be able to register it or submit EVALUATE commands: both are
# rejected by the API and the state machine.
SYSTEM_USER_ID = "system"
RESERVED_USER_IDS = frozenset({SYSTEM_USER_ID})

MAX_SEQUENCE = 2**63 - 1


def _sequence_value(data: Mapping[str, Any], name: str) -> int:
    """Return a strict non-negative integer for a sequence field."""
    # 0. Update or initialize state
    value = data[name]
    # 1. Apply conditional handling
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"protocol: {name} must be an integer")
    # 2. Apply conditional handling
    if value < 0 or value > MAX_SEQUENCE:
        raise ValueError(f"protocol: {name} is out of range")
    # 3. Return the prepared result
    return value


def _require_utf8(values: Dict[str, Any]) -> None:
    """Reject strings that cannot be encoded as UTF-8."""
    # 0. Iterate through the items
    for name, value in values.items():
        if not isinstance(value, str):
            continue
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(f"protocol: {name} must be valid UTF-8") from exc


@dataclass
class Envelope:
    """Represents a validated, signed message exchanged by clients and the server."""
    # 0. Update or initialize typed state
    deployment_id: str
    # 1. Update or initialize typed state
    group_id: str
    # 2. Update or initialize typed state
    msg_id: str
    # 3. Update or initialize typed state
    type: str
    # 4. Update or initialize typed state
    uid: str
    # 5. Update or initialize typed state
    sender_id: str
    # 6. Update or initialize typed state
    key_id: str
    # 7. Update or initialize typed state
    sequence: int
    # 8. Update or initialize typed state
    seen_sequence: int
    # 9. Update or initialize typed state
    client_sent_at: str
    # 10. Update or initialize typed state
    payload: Dict[str, Any]
    # 11. Update or initialize typed state
    signature: Optional[str] = None

    @classmethod
    # 12. Define a supporting implementation
    def from_dict(cls, data: Mapping[str, Any]) -> "Envelope":
        """Build an envelope from its serialized dictionary representation."""
        # 0. Return the prepared result
        return cls(
            deployment_id=data["deployment_id"],
            group_id=data["group_id"],
            msg_id=data["msg_id"],
            type=data["type"],
            uid=data["uid"],
            sender_id=data["sender_id"],
            key_id=data.get("key_id", ""),
            sequence=_sequence_value(data, "sequence"),
            seen_sequence=_sequence_value(data, "seen_sequence"),
            client_sent_at=data["client_sent_at"],
            payload=data["payload"],
            signature=data.get("signature"),
        )

    # 13. Define a supporting implementation
    def signing_input(self) -> bytes:
        """Serialize the message fields used as cryptographic signing input."""
        # 0. Update or initialize state
        fields = {
            "deployment_id": self.deployment_id,
            "group_id": self.group_id,
            "msg_id": self.msg_id,
            "type": self.type,
            "uid": self.uid,
            "sender_id": self.sender_id,
            "key_id": self.key_id,
            "sequence": self.sequence,
            "seen_sequence": self.seen_sequence,
            "client_sent_at": self.client_sent_at,
            "payload": self.payload,
        }
        # 1. Return the prepared result
        return canonical_bytes(fields)

    # 14. Define a supporting implementation
    def sign(self, private_key: Ed25519PrivateKey) -> None:
        """Sign the message using the supplied private key."""
        # 0. Apply conditional handling
        if self.type == "EVALUATE":
            raise ValueError("protocol: system commands are not signed by clients")
        # 1. Update or initialize state
        self.signature = private_key.sign(self.signing_input()).hex()

    # 15. Define a supporting implementation
    def verify(self, public_key: Ed25519PublicKey) -> bool:
        """Verify."""
        # 0. Apply conditional handling
        if not self.signature:
            return False
        # 1. Handle guarded operations and failures
        try:
            public_key.verify(bytes.fromhex(self.signature), self.signing_input())
            return True
        except (InvalidSignature, ValueError):
            return False

    # 16. Define a supporting implementation
    def validate(self) -> None:
        """Validate the value against the protocol requirements."""
        # 0. Iterate through the items
        for name in ("deployment_id", "group_id", "msg_id", "uid", "sender_id"):
            if not str(getattr(self, name)).strip():
                raise ValueError(f"protocol: empty {name}")
        # 1. Execute the operation
        _require_utf8(
            {
                "deployment_id": self.deployment_id,
                "group_id": self.group_id,
                "msg_id": self.msg_id,
                "uid": self.uid,
                "sender_id": self.sender_id,
                "key_id": self.key_id,
                "client_sent_at": self.client_sent_at,
                "signature": self.signature,
            }
        )
        # 2. Apply conditional handling
        if self.type not in VALID_TYPES:
            raise ValueError(f"protocol: unknown type {self.type!r}")
        # 3. Apply conditional handling
        if self.type != "EVALUATE" and not self.key_id.strip():
            raise ValueError("protocol: empty key_id")
        # 4. Apply conditional handling
        if not isinstance(self.payload, dict):
            raise ValueError("protocol: payload must be an object")
        # 5. Apply conditional handling
        if self.type == "REQUEST" and self.sequence == 1:
            if not self.uid.startswith(self.sender_id + ":"):
                raise ValueError("protocol: uid outside sender namespace")
        # 6. Handle guarded operations and failures
        try:
            canonical_bytes(self.payload)
        except UnicodeEncodeError as exc:
            raise ValueError("protocol: payload must be valid UTF-8") from exc

    # 17. Define a supporting implementation
    def message_hash(self) -> str:
        """Return a SHA-256 digest of the canonical signing input."""
        # 0. Return the prepared result
        return sha256(self.signing_input()).hexdigest()

    # 18. Define a supporting implementation
    def to_dict(self) -> Dict[str, Any]:
        """Serialize the envelope as a dictionary."""
        # 0. Return the prepared result
        return asdict(self)
