"""Tests for the versioned Raft wire codec."""
import base64  # Imports base64 for implementation support
import json  # Imports json for implementation support

import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.codec import (  # Imports CODEC_VERSION, CodecError, decode, encode from server.ray_app.consensus.codec for implementation support
    CODEC_VERSION,
    CodecError,
    decode,
    encode,
)
from server.ray_app.consensus.messages import (  # Imports AppendEntries, AppendEntriesResponse, InstallSnapshot, InstallSnapshotResponse, LogEntry, PreVote, PreVoteResponse, RequestVote, RequestVoteResponse from server.ray_app.consensus.messages for implementation support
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


def sample_entries(count: int = 2):
    """Build a contiguous list of log entries for replication messages."""
    # 0. Return the prepared result
    return [
        LogEntry(
            index=index,
            term=(index + 1) // 2,
            command={"msg_id": f"m{index}", "sequence": index},
        )
        for index in range(1, count + 1)
    ]


ROUND_TRIP_MESSAGES = [
    pytest.param(
        LogEntry(
            index=7,
            term=3,
            command={"msg_id": "m7", "title": "Diseño", "nested": [1, True, None]},
        ),
        id="log-entry",
    ),
    pytest.param(
        PreVote(
            prospective_term=4,
            candidate_id="n2",
            last_log_index=7,
            last_log_term=3,
        ),
        id="pre-vote",
    ),
    pytest.param(PreVoteResponse(term=4, vote_granted=True), id="pre-vote-response"),
    pytest.param(
        RequestVote(
            term=5,
            candidate_id="n3",
            last_log_index=9,
            last_log_term=4,
        ),
        id="request-vote",
    ),
    pytest.param(
        RequestVoteResponse(term=5, vote_granted=False),
        id="request-vote-response",
    ),
    pytest.param(
        AppendEntries(
            term=5,
            leader_id="n3",
            prev_log_index=2,
            prev_log_term=2,
            entries=sample_entries(),
            leader_commit=4,
        ),
        id="append-entries",
    ),
    pytest.param(
        AppendEntriesResponse(
            term=5,
            success=False,
            match_index=2,
            conflict_index=3,
        ),
        id="append-entries-response",
    ),
    pytest.param(
        InstallSnapshot(
            term=5,
            leader_id="n3",
            last_included_index=12,
            last_included_term=4,
            data=b"\x00snapshot\xff",
        ),
        id="install-snapshot",
    ),
    pytest.param(
        InstallSnapshotResponse(term=5, success=True),
        id="install-snapshot-response",
    ),
]


@pytest.mark.parametrize("message", ROUND_TRIP_MESSAGES)
def test_round_trips_every_message_type(message):
    """Verify that every Raft message type survives an encode/decode cycle."""
    # 0. Update or initialize state
    encoded = encode(message)

    # 1. Update or initialize state
    document = json.loads(encoded)
    # 2. Validate the expected condition
    assert document["version"] == CODEC_VERSION
    # 3. Validate the expected condition
    assert document["type"] == type(message).__name__
    # 4. Validate the expected condition
    assert decode(encoded) == message


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"", id="empty"),
        pytest.param(b"\x00\x01\xfe\xff", id="binary"),
        pytest.param(bytes(range(256)) * 4096, id="large-1mib"),
    ],
)
def test_install_snapshot_round_trips_bytes(data):
    """Verify that snapshot bytes, including empty and large values, survive."""
    # 0. Update or initialize state
    message = InstallSnapshot(
        term=9,
        leader_id="n4",
        last_included_index=100,
        last_included_term=8,
        data=data,
    )
    # 1. Update or initialize state
    encoded = encode(message)

    # 2. Update or initialize state
    document = json.loads(encoded)
    # 3. Validate the expected condition
    assert document["payload"]["data"] == base64.b64encode(data).decode("ascii")
    # 4. Update or initialize state
    restored = decode(encoded)
    # 5. Validate the expected condition
    assert restored == message
    # 6. Validate the expected condition
    assert restored.data == data


@pytest.mark.parametrize(
    "command",
    [
        pytest.param({}, id="empty-command"),
        pytest.param(
            {
                "msg_id": "large",
                "payload": {
                    "description": "x" * 500_000,
                    "values": list(range(2_000)),
                },
            },
            id="large-command",
        ),
    ],
)
def test_log_entry_round_trips_empty_and_large_commands(command):
    """Verify that empty and large JSON commands survive unchanged."""
    # 0. Update or initialize state
    entry = LogEntry(index=3, term=2, command=command)

    # 1. Validate the expected condition
    assert decode(encode(entry)) == entry


@pytest.mark.parametrize("entry_count", [0, 512])
def test_append_entries_round_trips_empty_and_large_logs(entry_count):
    """Verify that empty and large replicated entry lists survive unchanged."""
    # 0. Update or initialize state
    message = AppendEntries(
        term=6,
        leader_id="n1",
        prev_log_index=1,
        prev_log_term=1,
        entries=sample_entries(entry_count),
        leader_commit=entry_count,
    )

    # 1. Validate the expected condition
    assert decode(encode(message)) == message


@pytest.mark.parametrize("version", [CODEC_VERSION + 1, None, "1", True])
def test_unknown_version_is_rejected(version):
    """Verify that unsupported or malformed codec versions are rejected."""
    # 0. Update or initialize state
    document = json.loads(
        encode(PreVote(1, "n0", 0, 0))
    )
    # 1. Update or initialize state
    document["version"] = version

    # 2. Use resources within a scoped context
    with pytest.raises(CodecError, match="version"):
        decode(json.dumps(document).encode("utf-8"))


def test_unknown_message_type_is_rejected():
    """Verify that an unrecognized message type is rejected."""
    # 0. Update or initialize state
    document = json.loads(encode(PreVote(1, "n0", 0, 0)))
    # 1. Update or initialize state
    document["type"] = "UnknownMessage"

    # 2. Use resources within a scoped context
    with pytest.raises(CodecError, match="type"):
        decode(json.dumps(document).encode("utf-8"))


def test_invalid_snapshot_base64_is_rejected():
    """Verify that invalid base64 snapshot data is rejected."""
    # 0. Update or initialize state
    document = json.loads(
        encode(
            InstallSnapshot(
                term=1,
                leader_id="n0",
                last_included_index=1,
                last_included_term=1,
                data=b"snapshot",
            )
        )
    )
    # 1. Update or initialize state
    document["payload"]["data"] = "not valid base64!"

    # 2. Use resources within a scoped context
    with pytest.raises(CodecError, match="base64"):
        decode(json.dumps(document).encode("utf-8"))


def test_non_json_command_is_rejected():
    """Verify that the codec never falls back to pickling arbitrary objects."""
    # 0. Update or initialize state
    entry = LogEntry(index=1, term=1, command={"unsupported": object()})

    # 1. Use resources within a scoped context
    with pytest.raises(CodecError, match="command"):
        encode(entry)
