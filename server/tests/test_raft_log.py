"""Tests raft log behavior and its edge cases."""
import pytest  # Imports pytest for implementation support

from server.ray_app.consensus.log import RaftLog  # Imports RaftLog from server.ray_app.consensus.log for implementation support
from server.ray_app.consensus.messages import LogEntry  # Imports LogEntry from server.ray_app.consensus.messages for implementation support


def make_entry(index: int, term: int = 1, command=None) -> LogEntry:
    """Create entry."""
    # 0. Return the prepared result
    return LogEntry(index=index, term=term, command=command or {"msg_id": f"m{index}"})


def test_empty_log_starts_at_snapshot():
    """Verify that empty log starts at snapshot."""
    # 0. Update or initialize state
    log = RaftLog(snapshot_index=4, snapshot_term=2)
    # 1. Validate the expected condition
    assert log.last_index == 4
    # 2. Validate the expected condition
    assert log.last_term == 2
    # 3. Validate the expected condition
    assert log.term_at(4) == 2
    # 4. Validate the expected condition
    assert log.entry(4) is None
    # 5. Use resources within a scoped context
    with pytest.raises(IndexError):
        log.term_at(5)


def test_append_requires_consecutive_indexes():
    """Verify that append requires consecutive indexes."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1))
    # 2. Execute the operation
    log.append(make_entry(2))
    # 3. Validate the expected condition
    assert [entry.index for entry in log.entries] == [1, 2]
    # 4. Use resources within a scoped context
    with pytest.raises(ValueError):
        log.append(make_entry(4))


def test_term_at_returns_entry_term():
    """Verify that term at returns entry term."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1, term=1))
    # 2. Execute the operation
    log.append(make_entry(2, term=3))
    # 3. Validate the expected condition
    assert log.term_at(1) == 1
    # 4. Validate the expected condition
    assert log.term_at(2) == 3


def test_append_entries_appends_after_matching_previous():
    """Verify that append entries appends after matching previous."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1, term=1))
    # 2. Validate the expected condition
    assert log.append_entries(1, 1, [make_entry(2, term=2), make_entry(3, term=2)])
    # 3. Validate the expected condition
    assert log.last_index == 3
    # 4. Validate the expected condition
    assert log.last_term == 2


def test_append_entries_rejects_unknown_previous_index():
    """Verify that append entries rejects unknown previous index."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Validate the expected condition
    assert not log.append_entries(3, 1, [make_entry(4)])
    # 2. Validate the expected condition
    assert log.last_index == 0


def test_append_entries_rejects_term_mismatch():
    """Verify that append entries rejects term mismatch."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1, term=1))
    # 2. Validate the expected condition
    assert not log.append_entries(1, 2, [make_entry(2)])
    # 3. Validate the expected condition
    assert log.last_index == 1


def test_append_entries_truncates_conflicting_suffix():
    """Verify that append entries truncates conflicting suffix."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1, term=1))
    # 2. Execute the operation
    log.append(make_entry(2, term=2))
    # 3. Execute the operation
    log.append(make_entry(3, term=2))
    # 4. Validate the expected condition
    assert log.append_entries(1, 1, [make_entry(2, term=3), make_entry(3, term=3)])
    # 5. Validate the expected condition
    assert [entry.term for entry in log.entries] == [1, 3, 3]
    # 6. Validate the expected condition
    assert log.last_index == 3


def test_append_entries_is_idempotent_for_same_term():
    """Verify that append entries is idempotent for same term."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1, term=1))
    # 2. Execute the operation
    log.append(make_entry(2, term=2))
    # 3. Validate the expected condition
    assert log.append_entries(1, 1, [make_entry(2, term=2)])
    # 4. Validate the expected condition
    assert log.last_index == 2
    # 5. Validate the expected condition
    assert [entry.index for entry in log.entries] == [1, 2]


def test_append_entries_rejects_same_term_with_a_different_command():
    """Verify a conflicting same-term entry is never silently accepted."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1, term=1, command={"msg_id": "m1", "v": "A"}))

    # 2. Update or initialize state
    accepted = log.append_entries(
        0,
        0,
        [make_entry(1, term=1, command={"msg_id": "m1", "v": "B"})],
    )

    # 3. Validate the expected condition
    assert accepted is False
    # 4. Validate the expected condition
    assert log.entry(1).command == {"msg_id": "m1", "v": "A"}


def test_append_entries_rejects_compacted_previous_index():
    """Verify that append entries rejects compacted previous index."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1))
    # 2. Execute the operation
    log.append(make_entry(2))
    # 3. Execute the operation
    log.compact(2)
    # 4. Validate the expected condition
    assert not log.append_entries(1, 1, [make_entry(3)])
    # 5. Validate the expected condition
    assert log.last_index == 2


def test_slice_returns_requested_range():
    """Verify that slice returns requested range."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Iterate through the items
    for index in range(1, 5):
        log.append(make_entry(index))
    # 2. Validate the expected condition
    assert [entry.index for entry in log.slice(2, 4)] == [2, 3]
    # 3. Validate the expected condition
    assert [entry.index for entry in log.slice(3)] == [3, 4]


def test_truncate_cannot_remove_compacted_entries():
    """Verify that truncate cannot remove compacted entries."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Execute the operation
    log.append(make_entry(1))
    # 2. Execute the operation
    log.append(make_entry(2))
    # 3. Execute the operation
    log.compact(1)
    # 4. Use resources within a scoped context
    with pytest.raises(ValueError):
        log.truncate_from(1)
    # 5. Execute the operation
    log.truncate_from(2)
    # 6. Validate the expected condition
    assert log.last_index == 1


def test_compact_moves_snapshot_base():
    """Verify that compact moves snapshot base."""
    # 0. Update or initialize state
    log = RaftLog()
    # 1. Iterate through the items
    for index in range(1, 4):
        log.append(make_entry(index, term=index))
    # 2. Execute the operation
    log.compact(2)
    # 3. Validate the expected condition
    assert log.snapshot_index == 2
    # 4. Validate the expected condition
    assert log.snapshot_term == 2
    # 5. Validate the expected condition
    assert log.last_index == 3
    # 6. Validate the expected condition
    assert log.last_term == 3
    # 7. Validate the expected condition
    assert log.entry(2) is None
    # 8. Validate the expected condition
    assert log.term_at(2) == 2
