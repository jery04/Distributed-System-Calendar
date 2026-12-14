"""Versioned, non-pickle wire codec for Raft messages."""

import base64
import binascii
import json
from typing import Any, Callable, Dict

from .messages import (
    AppendEntries,
    AppendEntriesResponse,
    InstallSnapshot,
    InstallSnapshotResponse,
    LogEntry,
    PreVote,
    PreVoteResponse,
    RequestVote,
    RequestVoteResponse,
)

CODEC_VERSION = 1


class CodecError(ValueError):
    """Raised when a Raft message cannot be encoded or decoded."""


def _integer(value: Any, field: str) -> int:
    """Return a strict integer field, rejecting booleans."""
    if not isinstance(value, int) or isinstance(value, bool):
        raise CodecError(f"raft: {field} must be an integer")
    return value


def _boolean(value: Any, field: str) -> bool:
    """Return a strict boolean field."""
    if not isinstance(value, bool):
        raise CodecError(f"raft: {field} must be a boolean")
    return value


def _string(value: Any, field: str) -> str:
    """Return a strict string field."""
    if not isinstance(value, str):
        raise CodecError(f"raft: {field} must be a string")
    return value


def _mapping(value: Any, field: str) -> Dict[str, Any]:
    """Return a strict JSON object field."""
    if not isinstance(value, dict):
        raise CodecError(f"raft: {field} must be an object")
    return value


def _list(value: Any, field: str) -> list:
    """Return a strict JSON array field."""
    if not isinstance(value, list):
        raise CodecError(f"raft: {field} must be an array")
    return value


def _command(value: Any) -> Dict[str, Any]:
    """Validate that a log command is a JSON object."""
    command = _mapping(value, "log command")
    try:
        json.dumps(
            command,
            sort_keys=True,
            ensure_ascii=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise CodecError("raft: log command must be JSON serializable") from exc
    return command


def _encode_log_entry(entry: LogEntry) -> Dict[str, Any]:
    """Encode one log entry and its command."""
    return {
        "index": _integer(entry.index, "log entry index"),
        "term": _integer(entry.term, "log entry term"),
        "command": _command(entry.command),
    }


def _decode_log_entry(payload: Any) -> LogEntry:
    """Decode one log entry."""
    data = _mapping(payload, "log entry")
    return LogEntry(
        index=_integer(data.get("index"), "log entry index"),
        term=_integer(data.get("term"), "log entry term"),
        command=_command(data.get("command")),
    )


def _encode_pre_vote(message: PreVote) -> Dict[str, Any]:
    """Encode a pre-vote request."""
    return {
        "prospective_term": _integer(
            message.prospective_term, "pre-vote prospective term"
        ),
        "candidate_id": _string(message.candidate_id, "pre-vote candidate id"),
        "last_log_index": _integer(message.last_log_index, "pre-vote last log index"),
        "last_log_term": _integer(message.last_log_term, "pre-vote last log term"),
    }


def _decode_pre_vote(payload: Any) -> PreVote:
    """Decode a pre-vote request."""
    data = _mapping(payload, "pre-vote payload")
    return PreVote(
        prospective_term=_integer(
            data.get("prospective_term"), "pre-vote prospective term"
        ),
        candidate_id=_string(data.get("candidate_id"), "pre-vote candidate id"),
        last_log_index=_integer(
            data.get("last_log_index"), "pre-vote last log index"
        ),
        last_log_term=_integer(data.get("last_log_term"), "pre-vote last log term"),
    )


def _encode_pre_vote_response(message: PreVoteResponse) -> Dict[str, Any]:
    """Encode a pre-vote response."""
    return {
        "term": _integer(message.term, "pre-vote response term"),
        "vote_granted": _boolean(
            message.vote_granted, "pre-vote response vote granted"
        ),
    }


def _decode_pre_vote_response(payload: Any) -> PreVoteResponse:
    """Decode a pre-vote response."""
    data = _mapping(payload, "pre-vote response payload")
    return PreVoteResponse(
        term=_integer(data.get("term"), "pre-vote response term"),
        vote_granted=_boolean(
            data.get("vote_granted"), "pre-vote response vote granted"
        ),
    )


def _encode_request_vote(message: RequestVote) -> Dict[str, Any]:
    """Encode a vote request."""
    return {
        "term": _integer(message.term, "request-vote term"),
        "candidate_id": _string(message.candidate_id, "request-vote candidate id"),
        "last_log_index": _integer(
            message.last_log_index, "request-vote last log index"
        ),
        "last_log_term": _integer(message.last_log_term, "request-vote last log term"),
    }


def _decode_request_vote(payload: Any) -> RequestVote:
    """Decode a vote request."""
    data = _mapping(payload, "request-vote payload")
    return RequestVote(
        term=_integer(data.get("term"), "request-vote term"),
        candidate_id=_string(data.get("candidate_id"), "request-vote candidate id"),
        last_log_index=_integer(
            data.get("last_log_index"), "request-vote last log index"
        ),
        last_log_term=_integer(
            data.get("last_log_term"), "request-vote last log term"
        ),
    )


def _encode_request_vote_response(message: RequestVoteResponse) -> Dict[str, Any]:
    """Encode a vote response."""
    return {
        "term": _integer(message.term, "request-vote response term"),
        "vote_granted": _boolean(
            message.vote_granted, "request-vote response vote granted"
        ),
    }


def _decode_request_vote_response(payload: Any) -> RequestVoteResponse:
    """Decode a vote response."""
    data = _mapping(payload, "request-vote response payload")
    return RequestVoteResponse(
        term=_integer(data.get("term"), "request-vote response term"),
        vote_granted=_boolean(
            data.get("vote_granted"), "request-vote response vote granted"
        ),
    )


def _encode_append_entries(message: AppendEntries) -> Dict[str, Any]:
    """Encode an append-entries request."""
    entries = _list(message.entries, "append-entries entries")
    return {
        "term": _integer(message.term, "append-entries term"),
        "leader_id": _string(message.leader_id, "append-entries leader id"),
        "prev_log_index": _integer(
            message.prev_log_index, "append-entries previous log index"
        ),
        "prev_log_term": _integer(
            message.prev_log_term, "append-entries previous log term"
        ),
        "entries": [_encode_log_entry(entry) for entry in entries],
        "leader_commit": _integer(
            message.leader_commit, "append-entries leader commit"
        ),
    }


def _decode_append_entries(payload: Any) -> AppendEntries:
    """Decode an append-entries request."""
    data = _mapping(payload, "append-entries payload")
    entries = _list(data.get("entries"), "append-entries entries")
    return AppendEntries(
        term=_integer(data.get("term"), "append-entries term"),
        leader_id=_string(data.get("leader_id"), "append-entries leader id"),
        prev_log_index=_integer(
            data.get("prev_log_index"), "append-entries previous log index"
        ),
        prev_log_term=_integer(
            data.get("prev_log_term"), "append-entries previous log term"
        ),
        entries=[_decode_log_entry(entry) for entry in entries],
        leader_commit=_integer(
            data.get("leader_commit"), "append-entries leader commit"
        ),
    )


def _encode_append_entries_response(
    message: AppendEntriesResponse,
) -> Dict[str, Any]:
    """Encode an append-entries response."""
    return {
        "term": _integer(message.term, "append-entries response term"),
        "success": _boolean(message.success, "append-entries response success"),
        "match_index": _integer(
            message.match_index, "append-entries response match index"
        ),
        "conflict_index": _integer(
            message.conflict_index, "append-entries response conflict index"
        ),
    }


def _decode_append_entries_response(payload: Any) -> AppendEntriesResponse:
    """Decode an append-entries response."""
    data = _mapping(payload, "append-entries response payload")
    return AppendEntriesResponse(
        term=_integer(data.get("term"), "append-entries response term"),
        success=_boolean(data.get("success"), "append-entries response success"),
        match_index=_integer(
            data.get("match_index"), "append-entries response match index"
        ),
        conflict_index=_integer(
            data.get("conflict_index"), "append-entries response conflict index"
        ),
    )


def _encode_install_snapshot(message: InstallSnapshot) -> Dict[str, Any]:
    """Encode a snapshot installation request with base64 data."""
    if not isinstance(message.data, bytes):
        raise CodecError("raft: install-snapshot data must be bytes")
    return {
        "term": _integer(message.term, "install-snapshot term"),
        "leader_id": _string(message.leader_id, "install-snapshot leader id"),
        "last_included_index": _integer(
            message.last_included_index, "install-snapshot last included index"
        ),
        "last_included_term": _integer(
            message.last_included_term, "install-snapshot last included term"
        ),
        "data": base64.b64encode(message.data).decode("ascii"),
    }


def _decode_install_snapshot(payload: Any) -> InstallSnapshot:
    """Decode a snapshot installation request."""
    data = _mapping(payload, "install-snapshot payload")
    encoded = _string(data.get("data"), "install-snapshot base64 data")
    try:
        snapshot = base64.b64decode(encoded, validate=True)
    except (binascii.Error, TypeError, ValueError) as exc:
        raise CodecError("raft: install-snapshot data is not valid base64") from exc
    return InstallSnapshot(
        term=_integer(data.get("term"), "install-snapshot term"),
        leader_id=_string(data.get("leader_id"), "install-snapshot leader id"),
        last_included_index=_integer(
            data.get("last_included_index"), "install-snapshot last included index"
        ),
        last_included_term=_integer(
            data.get("last_included_term"), "install-snapshot last included term"
        ),
        data=snapshot,
    )


def _encode_install_snapshot_response(
    message: InstallSnapshotResponse,
) -> Dict[str, Any]:
    """Encode a snapshot installation response."""
    return {
        "term": _integer(message.term, "install-snapshot response term"),
        "success": _boolean(message.success, "install-snapshot response success"),
    }


def _decode_install_snapshot_response(payload: Any) -> InstallSnapshotResponse:
    """Decode a snapshot installation response."""
    data = _mapping(payload, "install-snapshot response payload")
    return InstallSnapshotResponse(
        term=_integer(data.get("term"), "install-snapshot response term"),
        success=_boolean(data.get("success"), "install-snapshot response success"),
    )


_ENCODERS: Dict[type, Callable[[Any], Dict[str, Any]]] = {
    LogEntry: _encode_log_entry,
    PreVote: _encode_pre_vote,
    PreVoteResponse: _encode_pre_vote_response,
    RequestVote: _encode_request_vote,
    RequestVoteResponse: _encode_request_vote_response,
    AppendEntries: _encode_append_entries,
    AppendEntriesResponse: _encode_append_entries_response,
    InstallSnapshot: _encode_install_snapshot,
    InstallSnapshotResponse: _encode_install_snapshot_response,
}

_DECODERS: Dict[str, Callable[[Any], Any]] = {
    "LogEntry": _decode_log_entry,
    "PreVote": _decode_pre_vote,
    "PreVoteResponse": _decode_pre_vote_response,
    "RequestVote": _decode_request_vote,
    "RequestVoteResponse": _decode_request_vote_response,
    "AppendEntries": _decode_append_entries,
    "AppendEntriesResponse": _decode_append_entries_response,
    "InstallSnapshot": _decode_install_snapshot,
    "InstallSnapshotResponse": _decode_install_snapshot_response,
}


def encode(message: Any) -> bytes:
    """Serialize one Raft message as a versioned JSON document."""
    encoder = _ENCODERS.get(type(message))
    if encoder is None:
        raise CodecError(
            f"raft: unsupported message type {type(message).__name__!r}"
        )
    document = {
        "version": CODEC_VERSION,
        "type": type(message).__name__,
        "payload": encoder(message),
    }
    try:
        return json.dumps(
            document,
            sort_keys=True,
            ensure_ascii=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise CodecError(
            f"raft: message {type(message).__name__} is not JSON serializable"
        ) from exc


def decode(data: Any) -> Any:
    """Deserialize one versioned JSON Raft message."""
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise CodecError("raft: encoded message must be bytes")
    try:
        document = json.loads(bytes(data).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CodecError("raft: encoded message is not valid JSON") from exc

    envelope = _mapping(document, "message envelope")
    version = envelope.get("version")
    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version != CODEC_VERSION
    ):
        raise CodecError(f"raft: unsupported wire codec version {version!r}")

    type_name = envelope.get("type")
    if not isinstance(type_name, str):
        raise CodecError("raft: message type must be a string")
    decoder = _DECODERS.get(type_name)
    if decoder is None:
        raise CodecError(f"raft: unsupported message type {type_name!r}")
    return decoder(envelope.get("payload"))
