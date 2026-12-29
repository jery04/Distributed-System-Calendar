"""Versioned, non-pickle wire codec for Raft messages."""

import base64  # Imports base64 for implementation support
import binascii  # Imports binascii for implementation support
import json  # Imports json for implementation support
from typing import Any, Callable, Dict  # Imports Any, Callable, Dict from typing for implementation support

from .messages import (  # Imports AppendEntries, AppendEntriesResponse, InstallSnapshot, InstallSnapshotResponse, LogEntry, PreVote, PreVoteResponse, RequestVote, RequestVoteResponse from messages for implementation support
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
    # 0. Apply conditional handling
    if not isinstance(value, int) or isinstance(value, bool):
        raise CodecError(f"raft: {field} must be an integer")
    # 1. Return the prepared result
    return value


def _boolean(value: Any, field: str) -> bool:
    """Return a strict boolean field."""
    # 0. Apply conditional handling
    if not isinstance(value, bool):
        raise CodecError(f"raft: {field} must be a boolean")
    # 1. Return the prepared result
    return value


def _string(value: Any, field: str) -> str:
    """Return a strict string field."""
    # 0. Apply conditional handling
    if not isinstance(value, str):
        raise CodecError(f"raft: {field} must be a string")
    # 1. Return the prepared result
    return value


def _mapping(value: Any, field: str) -> Dict[str, Any]:
    """Return a strict JSON object field."""
    # 0. Apply conditional handling
    if not isinstance(value, dict):
        raise CodecError(f"raft: {field} must be an object")
    # 1. Return the prepared result
    return value


def _list(value: Any, field: str) -> list:
    """Return a strict JSON array field."""
    # 0. Apply conditional handling
    if not isinstance(value, list):
        raise CodecError(f"raft: {field} must be an array")
    # 1. Return the prepared result
    return value


def _command(value: Any) -> Dict[str, Any]:
    """Validate that a log command is a JSON object."""
    # 0. Update or initialize state
    command = _mapping(value, "log command")
    # 1. Handle guarded operations and failures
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
    # 2. Return the prepared result
    return command


def _encode_log_entry(entry: LogEntry) -> Dict[str, Any]:
    """Encode one log entry and its command."""
    # 0. Return the prepared result
    return {
        "index": _integer(entry.index, "log entry index"),
        "term": _integer(entry.term, "log entry term"),
        "command": _command(entry.command),
    }


def _decode_log_entry(payload: Any) -> LogEntry:
    """Decode one log entry."""
    # 0. Update or initialize state
    data = _mapping(payload, "log entry")
    # 1. Return the prepared result
    return LogEntry(
        index=_integer(data.get("index"), "log entry index"),
        term=_integer(data.get("term"), "log entry term"),
        command=_command(data.get("command")),
    )


def _encode_pre_vote(message: PreVote) -> Dict[str, Any]:
    """Encode a pre-vote request."""
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    data = _mapping(payload, "pre-vote payload")
    # 1. Return the prepared result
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
    # 0. Return the prepared result
    return {
        "term": _integer(message.term, "pre-vote response term"),
        "vote_granted": _boolean(
            message.vote_granted, "pre-vote response vote granted"
        ),
    }


def _decode_pre_vote_response(payload: Any) -> PreVoteResponse:
    """Decode a pre-vote response."""
    # 0. Update or initialize state
    data = _mapping(payload, "pre-vote response payload")
    # 1. Return the prepared result
    return PreVoteResponse(
        term=_integer(data.get("term"), "pre-vote response term"),
        vote_granted=_boolean(
            data.get("vote_granted"), "pre-vote response vote granted"
        ),
    )


def _encode_request_vote(message: RequestVote) -> Dict[str, Any]:
    """Encode a vote request."""
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    data = _mapping(payload, "request-vote payload")
    # 1. Return the prepared result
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
    # 0. Return the prepared result
    return {
        "term": _integer(message.term, "request-vote response term"),
        "vote_granted": _boolean(
            message.vote_granted, "request-vote response vote granted"
        ),
    }


def _decode_request_vote_response(payload: Any) -> RequestVoteResponse:
    """Decode a vote response."""
    # 0. Update or initialize state
    data = _mapping(payload, "request-vote response payload")
    # 1. Return the prepared result
    return RequestVoteResponse(
        term=_integer(data.get("term"), "request-vote response term"),
        vote_granted=_boolean(
            data.get("vote_granted"), "request-vote response vote granted"
        ),
    )


def _encode_append_entries(message: AppendEntries) -> Dict[str, Any]:
    """Encode an append-entries request."""
    # 0. Update or initialize state
    entries = _list(message.entries, "append-entries entries")
    # 1. Return the prepared result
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
    # 0. Update or initialize state
    data = _mapping(payload, "append-entries payload")
    # 1. Update or initialize state
    entries = _list(data.get("entries"), "append-entries entries")
    # 2. Return the prepared result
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
    # 0. Return the prepared result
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
    # 0. Update or initialize state
    data = _mapping(payload, "append-entries response payload")
    # 1. Return the prepared result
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
    # 0. Apply conditional handling
    if not isinstance(message.data, bytes):
        raise CodecError("raft: install-snapshot data must be bytes")
    # 1. Return the prepared result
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
    # 0. Update or initialize state
    data = _mapping(payload, "install-snapshot payload")
    # 1. Update or initialize state
    encoded = _string(data.get("data"), "install-snapshot base64 data")
    # 2. Handle guarded operations and failures
    try:
        snapshot = base64.b64decode(encoded, validate=True)
    except (binascii.Error, TypeError, ValueError) as exc:
        raise CodecError("raft: install-snapshot data is not valid base64") from exc
    # 3. Return the prepared result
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
    # 0. Return the prepared result
    return {
        "term": _integer(message.term, "install-snapshot response term"),
        "success": _boolean(message.success, "install-snapshot response success"),
    }


def _decode_install_snapshot_response(payload: Any) -> InstallSnapshotResponse:
    """Decode a snapshot installation response."""
    # 0. Update or initialize state
    data = _mapping(payload, "install-snapshot response payload")
    # 1. Return the prepared result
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
    # 0. Update or initialize state
    encoder = _ENCODERS.get(type(message))
    # 1. Apply conditional handling
    if encoder is None:
        raise CodecError(
            f"raft: unsupported message type {type(message).__name__!r}"
        )
    # 2. Update or initialize state
    document = {
        "version": CODEC_VERSION,
        "type": type(message).__name__,
        "payload": encoder(message),
    }
    # 3. Handle guarded operations and failures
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
    # 0. Apply conditional handling
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise CodecError("raft: encoded message must be bytes")
    # 1. Handle guarded operations and failures
    try:
        document = json.loads(bytes(data).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CodecError("raft: encoded message is not valid JSON") from exc

    # 2. Update or initialize state
    envelope = _mapping(document, "message envelope")
    # 3. Update or initialize state
    version = envelope.get("version")
    # 4. Apply conditional handling
    if (
        not isinstance(version, int)
        or isinstance(version, bool)
        or version != CODEC_VERSION
    ):
        raise CodecError(f"raft: unsupported wire codec version {version!r}")

    # 5. Update or initialize state
    type_name = envelope.get("type")
    # 6. Apply conditional handling
    if not isinstance(type_name, str):
        raise CodecError("raft: message type must be a string")
    # 7. Update or initialize state
    decoder = _DECODERS.get(type_name)
    # 8. Apply conditional handling
    if decoder is None:
        raise CodecError(f"raft: unsupported message type {type_name!r}")
    # 9. Return the prepared result
    return decoder(envelope.get("payload"))
