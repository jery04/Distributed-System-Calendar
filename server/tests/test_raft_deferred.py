"""Tests for deferred Raft sends and stale-response revalidation."""

import random  # Imports random for implementation support

from server.ray_app.consensus.clock import FakeClock  # Imports FakeClock from server.ray_app.consensus.clock for implementation support
from server.ray_app.consensus.messages import (  # Imports AppendEntries, AppendEntriesResponse, PreVoteResponse, RequestVoteResponse from server.ray_app.consensus.messages for implementation support
    AppendEntries,
    AppendEntriesResponse,
    PreVoteResponse,
    RequestVoteResponse,
)
from server.ray_app.consensus.node import Outbound, RaftNode, Role  # Imports Outbound, RaftNode, Role from server.ray_app.consensus.node for implementation support
from server.ray_app.consensus.transport import TransportError  # Imports TransportError from server.ray_app.consensus.transport for implementation support


class RecordingTransport:
    """Transport that records sends and replays one canned reply."""

    # 0. Define a supporting implementation
    def __init__(self) -> None:
        """Initialize an empty inbox and no default reply."""
        # 0. Update or initialize state
        self.sent = []
        # 1. Update or initialize state
        self.reply = None
        # 2. Update or initialize state
        self.fail = False

    # 1. Define a supporting implementation
    def send(self, source, target, message):
        """Record the message and return the canned reply."""
        # 0. Execute the operation
        self.sent.append((source, target, message))
        # 1. Apply conditional handling
        if self.fail:
            raise TransportError(f"raft: {target} unavailable")
        # 2. Apply conditional handling
        if self.reply is None:
            raise TransportError("raft: no reply configured")
        # 3. Return the prepared result
        return self.reply


def make_node(size: int = 5, defer: bool = True):
    """Build a standalone node with a recording transport."""
    # 0. Update or initialize state
    transport = RecordingTransport()
    # 1. Update or initialize state
    node = RaftNode(
        "n0",
        [f"n{index}" for index in range(1, size)],
        transport,
        clock=FakeClock(),
        election_timeout=(0.2, 0.2),
        heartbeat_interval=0.05,
        random_source=random.Random(0),
    )
    # 2. Apply conditional handling
    if defer:
        node.enable_deferred_sends()
    # 3. Return the prepared result
    return node, transport


def elect(node: RaftNode) -> RaftNode:
    """Drive a deferred node through pre-vote and vote to leadership."""
    # 0. Execute the operation
    node.clock.advance(0.3)
    # 1. Execute the operation
    node.tick()
    # 2. Validate the expected condition
    assert node.role is Role.PRE_CANDIDATE
    # 3. Update or initialize state
    pre_votes = node.take_outbound()
    # 4. Validate the expected condition
    assert pre_votes and {item.kind for item in pre_votes} == {"pre_vote"}
    # 5. Iterate through the items
    for item in pre_votes[:2]:
        node.deliver(
            item.peer, "pre_vote", PreVoteResponse(node.current_term, True)
        )
    # 6. Validate the expected condition
    assert node.role is Role.CANDIDATE
    # 7. Update or initialize state
    votes = node.take_outbound()
    # 8. Validate the expected condition
    assert votes and {item.kind for item in votes} == {"request_vote"}
    # 9. Iterate through the items
    for item in votes[:2]:
        node.deliver(
            item.peer, "request_vote", RequestVoteResponse(node.current_term, True)
        )
    # 10. Validate the expected condition
    assert node.role is Role.LEADER
    # 11. Execute the operation
    node.take_outbound()
    # 12. Return the prepared result
    return node


def test_tick_queues_messages_instead_of_calling_the_transport():
    """Verify a deferred tick produces outbound messages and no RPCs."""
    # 0. Update or initialize state
    node, transport = make_node()

    # 1. Execute the operation
    node.clock.advance(0.3)
    # 2. Execute the operation
    node.tick()

    # 3. Update or initialize state
    outbound = node.take_outbound()
    # 4. Validate the expected condition
    assert transport.sent == []
    # 5. Validate the expected condition
    assert [item.peer for item in outbound] == ["n1", "n2", "n3", "n4"]
    # 6. Validate the expected condition
    assert all(isinstance(item, Outbound) for item in outbound)
    # 7. Validate the expected condition
    assert {item.kind for item in outbound} == {"pre_vote"}
    # 8. Validate the expected condition
    assert node.take_outbound() == []


def test_deferred_leader_sends_heartbeats_to_every_peer():
    """Verify a deferred leader queues one heartbeat per peer per interval."""
    # 0. Update or initialize state
    node = elect(node=make_node()[0])
    # 1. Update or initialize state
    transport = node.transport

    # 2. Execute the operation
    node.clock.advance(0.06)
    # 3. Execute the operation
    node.tick()

    # 4. Update or initialize state
    outbound = node.take_outbound()
    # 5. Validate the expected condition
    assert transport.sent == []
    # 6. Validate the expected condition
    assert {item.kind for item in outbound} == {"append_entries"}
    # 7. Validate the expected condition
    assert len(outbound) == 4


def test_late_append_entries_response_with_old_term_is_discarded():
    """Verify a response from a previous term cannot advance the commit."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Update or initialize state
    term = node.current_term
    # 2. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 3. Execute the operation
    node.take_outbound()

    # 4. Update or initialize state
    outcome = node.deliver(
        "n1",
        "append_entries",
        AppendEntriesResponse(term - 1, True, match_index=1),
    )

    # 5. Validate the expected condition
    assert outcome == "stop"
    # 6. Validate the expected condition
    assert node.current_term == term
    # 7. Validate the expected condition
    assert node.commit_index == 0
    # 8. Validate the expected condition
    assert node._match_index["n1"] == 0
    # 9. Validate the expected condition
    assert node.result_at(1, term) is None


def test_late_append_entries_response_with_newer_term_steps_down():
    """Verify a newer term in a stale reply forces the leader to follow."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Update or initialize state
    term = node.current_term
    # 2. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 3. Execute the operation
    node.take_outbound()

    # 4. Update or initialize state
    outcome = node.deliver(
        "n1",
        "append_entries",
        AppendEntriesResponse(term + 5, True, match_index=1),
    )

    # 5. Validate the expected condition
    assert outcome == "stop"
    # 6. Validate the expected condition
    assert node.role is Role.FOLLOWER
    # 7. Validate the expected condition
    assert node.current_term == term + 5
    # 8. Validate the expected condition
    assert node.commit_index == 0


def test_late_pre_vote_response_after_step_down_is_ignored():
    """Verify a pre-vote reply cannot revive an abandoned candidacy."""
    # 0. Update or initialize state
    node, _ = make_node()
    # 1. Execute the operation
    node.clock.advance(0.3)
    # 2. Execute the operation
    node.tick()
    # 3. Validate the expected condition
    assert node.role is Role.PRE_CANDIDATE
    # 4. Update or initialize state
    stale_term = node.current_term
    # 5. Execute the operation
    node.take_outbound()

    # 6. Execute the operation
    node.handle_append_entries(
        AppendEntries(
            term=stale_term + 1,
            leader_id="n2",
            prev_log_index=0,
            prev_log_term=0,
            entries=[],
            leader_commit=0,
        )
    )
    # 7. Validate the expected condition
    assert node.role is Role.FOLLOWER

    # 8. Update or initialize state
    outcome = node.deliver(
        "n1", "pre_vote", PreVoteResponse(stale_term, True)
    )

    # 9. Validate the expected condition
    assert outcome == "ok"
    # 10. Validate the expected condition
    assert node.role is Role.FOLLOWER
    # 11. Validate the expected condition
    assert node.current_term == stale_term + 1
    # 12. Validate the expected condition
    assert node.take_outbound() == []


def test_stale_vote_response_does_not_elect_a_candidate():
    """Verify a vote reply from an older term cannot grant leadership."""
    # 0. Update or initialize state
    node, _ = make_node()
    # 1. Execute the operation
    node.clock.advance(0.3)
    # 2. Execute the operation
    node.tick()
    # 3. Iterate through the items
    for item in node.take_outbound()[:2]:
        node.deliver(
            item.peer, "pre_vote", PreVoteResponse(node.current_term, True)
        )
    # 4. Validate the expected condition
    assert node.role is Role.CANDIDATE
    # 5. Update or initialize state
    term = node.current_term
    # 6. Execute the operation
    node.take_outbound()

    # 7. Update or initialize state
    outcome = node.deliver(
        "n1", "request_vote", RequestVoteResponse(term - 1, True)
    )

    # 8. Validate the expected condition
    assert outcome == "ok"
    # 9. Validate the expected condition
    assert node.role is Role.CANDIDATE
    # 10. Validate the expected condition
    assert node.current_term == term


def test_stale_replication_reply_does_not_commit_a_replaced_entry():
    """Verify a reply for an overwritten entry cannot commit it."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Update or initialize state
    term = node.current_term
    # 2. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 3. Execute the operation
    node.take_outbound()

    # A single success is not a quorum, so nothing commits yet.
    # 4. Validate the expected condition
    assert node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=1)
    ) == "ok"
    # 5. Validate the expected condition
    assert node.commit_index == 0

    # A late reply from the previous term must not complete the quorum.
    # 6. Validate the expected condition
    assert node.deliver(
        "n2",
        "append_entries",
        AppendEntriesResponse(term - 1, True, match_index=1),
    ) == "stop"
    # 7. Validate the expected condition
    assert node.commit_index == 0
    # 8. Validate the expected condition
    assert node.result_at(1, term) is None


def test_mismatched_reply_queues_exactly_one_retry():
    """Verify a conflict reply produces one follow-up replication attempt."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 2. Execute the operation
    node.take_outbound()

    # 3. Execute the operation
    node.deliver(
        "n1",
        "append_entries",
        AppendEntriesResponse(node.current_term, False, conflict_index=0),
    )

    # 4. Update or initialize state
    retries = node.take_outbound()
    # 5. Validate the expected condition
    assert len(retries) == 1
    # 6. Validate the expected condition
    assert retries[0].peer == "n1"
    # 7. Validate the expected condition
    assert retries[0].kind == "append_entries"
    # 8. Validate the expected condition
    assert node._next_index["n1"] == 1


def test_late_reply_after_a_leadership_cycle_cannot_commit_an_old_term_entry():
    """Verify a current-term reply cannot commit an entry from an older term."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Update or initialize state
    first_term = node.current_term
    # 2. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 3. Execute the operation
    node.take_outbound()

    # Lose the leadership and win it back: the new term adds an internal no-op.
    # 4. Execute the operation
    node._become_follower(first_term + 1)
    # 5. Execute the operation
    elect(node)
    # 6. Validate the expected condition
    assert node.current_term == first_term + 2
    # 7. Validate the expected condition
    assert node.log.last_index == 2
    # 8. Execute the operation
    node.take_outbound()

    # 9. Iterate through the items
    for peer in ("n1", "n2"):
        outcome = node.deliver(
            peer,
            "append_entries",
            AppendEntriesResponse(node.current_term, True, match_index=1),
        )
        assert outcome == "ok"

    # Index 1 belongs to the previous term, so matching it is not enough.
    # 10. Validate the expected condition
    assert node.commit_index == 0
    # 11. Validate the expected condition
    assert node.last_applied == 0

    # 12. Iterate through the items
    for peer in ("n1", "n2"):
        node.deliver(
            peer,
            "append_entries",
            AppendEntriesResponse(node.current_term, True, match_index=2),
        )
    # 13. Validate the expected condition
    assert node.commit_index == 2


def test_late_success_does_not_rewind_match_or_next_index():
    """Verify a duplicate old success cannot undo replication progress."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Update or initialize state
    term = node.current_term
    # 2. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 3. Execute the operation
    node.take_outbound()

    # 4. Execute the operation
    node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=1)
    )
    # 5. Validate the expected condition
    assert node._match_index["n1"] == 1
    # 6. Validate the expected condition
    assert node._next_index["n1"] == 2

    # The peer reported a conflict and the leader lowered next_index, then a
    # duplicate of the first success arrives with an older match_index.
    # 7. Update or initialize state
    node._next_index["n1"] = 1
    # 8. Update or initialize state
    outcome = node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=0)
    )

    # 9. Validate the expected condition
    assert outcome == "ok"
    # 10. Validate the expected condition
    assert node._match_index["n1"] == 1
    # 11. Validate the expected condition
    assert node._next_index["n1"] == 1

    # A fresh success restores the normal progress pair.
    # 12. Execute the operation
    node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=1)
    )
    # 13. Validate the expected condition
    assert node._match_index["n1"] == 1
    # 14. Validate the expected condition
    assert node._next_index["n1"] == 2


def test_late_install_snapshot_reply_is_discarded_after_step_down():
    """Verify a snapshot reply from a previous term cannot move progress."""
    # 0. Load required implementation dependencies
    from server.ray_app.consensus.log import RaftLog  # Imports RaftLog from server.ray_app.consensus.log for implementation support
    # 1. Load required implementation dependencies
    from server.ray_app.consensus.messages import InstallSnapshotResponse  # Imports InstallSnapshotResponse from server.ray_app.consensus.messages for implementation support

    # 2. Update or initialize state
    node = elect(make_node()[0])
    # 3. Update or initialize state
    term = node.current_term
    # 4. Update or initialize state
    node.log = RaftLog(snapshot_index=3, snapshot_term=1)
    # 5. Update or initialize state
    node.commit_index = 3
    # 6. Update or initialize state
    node.last_applied = 3
    # 7. Update or initialize state
    node._snapshot_data = b"snapshot"
    # 8. Update or initialize state
    node._next_index["n1"] = 1
    # 9. Update or initialize state
    node._match_index["n1"] = 0

    # 10. Execute the operation
    node._replicate("n1")
    # 11. Update or initialize state
    outbound = node.take_outbound()
    # 12. Validate the expected condition
    assert len(outbound) == 1
    # 13. Validate the expected condition
    assert outbound[0].kind == "install_snapshot"

    # 14. Execute the operation
    node._become_follower(term + 1)
    # 15. Update or initialize state
    outcome = node.deliver(
        "n1", "install_snapshot", InstallSnapshotResponse(term, True)
    )

    # 16. Validate the expected condition
    assert outcome == "stop"
    # 17. Validate the expected condition
    assert node._match_index["n1"] == 0
    # 18. Validate the expected condition
    assert node._next_index["n1"] == 1
    # 19. Validate the expected condition
    assert node.commit_index == 3


def test_install_snapshot_reply_advances_and_queues_the_append():
    """Verify a successful snapshot reply moves progress to the next index."""
    # 0. Load required implementation dependencies
    from server.ray_app.consensus.log import RaftLog  # Imports RaftLog from server.ray_app.consensus.log for implementation support
    # 1. Load required implementation dependencies
    from server.ray_app.consensus.messages import InstallSnapshotResponse  # Imports InstallSnapshotResponse from server.ray_app.consensus.messages for implementation support

    # 2. Update or initialize state
    node = elect(make_node()[0])
    # 3. Update or initialize state
    term = node.current_term
    # 4. Update or initialize state
    node.log = RaftLog(snapshot_index=3, snapshot_term=1)
    # 5. Update or initialize state
    node.commit_index = 3
    # 6. Update or initialize state
    node.last_applied = 3
    # 7. Update or initialize state
    node._snapshot_data = b"snapshot"
    # 8. Update or initialize state
    node._next_index["n1"] = 1
    # 9. Update or initialize state
    node._match_index["n1"] = 0
    # 10. Execute the operation
    node._replicate("n1")
    # 11. Execute the operation
    node.take_outbound()

    # 12. Update or initialize state
    outcome = node.deliver(
        "n1", "install_snapshot", InstallSnapshotResponse(term, True)
    )

    # 13. Validate the expected condition
    assert outcome == "ok"
    # 14. Validate the expected condition
    assert node._next_index["n1"] == 4
    # 15. Validate the expected condition
    assert node._match_index["n1"] == 3
    # 16. Update or initialize state
    followup = node.take_outbound()
    # 17. Validate the expected condition
    assert len(followup) == 1
    # 18. Validate the expected condition
    assert followup[0].kind == "append_entries"
    # 19. Validate the expected condition
    assert followup[0].message.prev_log_index == 3


def test_incoming_message_during_a_send_discards_the_stale_reply():
    """Verify a new leader that appears mid-send invalidates the in-flight reply."""
    # 0. Update or initialize state
    node = elect(make_node()[0])
    # 1. Update or initialize state
    term = node.current_term
    # 2. Execute the operation
    node._append_entry({"msg_id": "m1"})
    # 3. Update or initialize state
    outbound = node.take_outbound()
    # 4. Validate the expected condition
    assert outbound

    # While the messages are in flight, a higher-term leader wins the election.
    # 5. Execute the operation
    node.handle_append_entries(
        AppendEntries(
            term=term + 1,
            leader_id="n2",
            prev_log_index=0,
            prev_log_term=0,
            entries=[],
            leader_commit=0,
        )
    )
    # 6. Validate the expected condition
    assert node.role is Role.FOLLOWER
    # 7. Validate the expected condition
    assert node.current_term == term + 1

    # 8. Iterate through the items
    for item in outbound:
        outcome = node.deliver(
            item.peer,
            item.kind,
            AppendEntriesResponse(term, True, match_index=1),
        )
        assert outcome == "stop"

    # 9. Validate the expected condition
    assert node.commit_index == 0
    # 10. Validate the expected condition
    assert node._match_index["n1"] == 0
    # 11. Validate the expected condition
    assert node.take_outbound() == []
