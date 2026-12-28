"""Defines signed and validated protocol messages exchanged by clients and the server."""
from dataclasses import dataclass, asdict
from hashlib import sha256
from typing import Any, Dict, Mapping, Optional

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from .canonical import canonical_bytes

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
    value = data[name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"protocol: {name} must be an integer")
    if value < 0 or value > MAX_SEQUENCE:
        raise ValueError(f"protocol: {name} is out of range")
    return value


def _require_utf8(values: Dict[str, Any]) -> None:
    """Reject strings that cannot be encoded as UTF-8."""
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
    deployment_id: str
    group_id: str
    msg_id: str
    type: str
    uid: str
    sender_id: str
    key_id: str
    sequence: int
    seen_sequence: int
    client_sent_at: str
    payload: Dict[str, Any]
    signature: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "Envelope":
        """Build an envelope from its serialized dictionary representation."""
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

    def signing_input(self) -> bytes:
        """Serialize the message fields used as cryptographic signing input."""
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
        return canonical_bytes(fields)

    def sign(self, private_key: Ed25519PrivateKey) -> None:
        """Sign the message using the supplied private key."""
        if self.type == "EVALUATE":
            raise ValueError("protocol: system commands are not signed by clients")
        self.signature = private_key.sign(self.signing_input()).hex()

    def verify(self, public_key: Ed25519PublicKey) -> bool:
        """Verify."""
        if not self.signature:
            return False
        try:
            public_key.verify(bytes.fromhex(self.signature), self.signing_input())
            return True
        except (InvalidSignature, ValueError):
            return False

    def validate(self) -> None:
        """Validate the value against the protocol requirements."""
        for name in ("deployment_id", "group_id", "msg_id", "uid", "sender_id"):
            if not str(getattr(self, name)).strip():
                raise ValueError(f"protocol: empty {name}")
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
        if self.type not in VALID_TYPES:
            raise ValueError(f"protocol: unknown type {self.type!r}")
        if self.type != "EVALUATE" and not self.key_id.strip():
            raise ValueError("protocol: empty key_id")
        if not isinstance(self.payload, dict):
            raise ValueError("protocol: payload must be an object")
        if self.type == "REQUEST" and self.sequence == 1:
            if not self.uid.startswith(self.sender_id + ":"):
                raise ValueError("protocol: uid outside sender namespace")
        try:
            canonical_bytes(self.payload)
        except UnicodeEncodeError as exc:
            raise ValueError("protocol: payload must be valid UTF-8") from exc

    def message_hash(self) -> str:
        """Return a SHA-256 digest of the canonical signing input."""
        return sha256(self.signing_input()).hexdigest()

    def to_dict(self) -> Dict[str, Any]:
        """Serialize the envelope as a dictionary."""
        return asdict(self)
