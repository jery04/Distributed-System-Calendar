"""Tests for deferred Raft sends and stale-response revalidation."""

import random

from server.ray_app.consensus.clock import FakeClock
from server.ray_app.consensus.messages import (
    AppendEntries,
    AppendEntriesResponse,
    PreVoteResponse,
    RequestVoteResponse,
)
from server.ray_app.consensus.node import Outbound, RaftNode, Role
from server.ray_app.consensus.transport import TransportError


class RecordingTransport:
    """Transport that records sends and replays one canned reply."""

    def __init__(self) -> None:
        """Initialize an empty inbox and no default reply."""
        self.sent = []
        self.reply = None
        self.fail = False

    def send(self, source, target, message):
        """Record the message and return the canned reply."""
        self.sent.append((source, target, message))
        if self.fail:
            raise TransportError(f"raft: {target} unavailable")
        if self.reply is None:
            raise TransportError("raft: no reply configured")
        return self.reply


def make_node(size: int = 5, defer: bool = True):
    """Build a standalone node with a recording transport."""
    transport = RecordingTransport()
    node = RaftNode(
        "n0",
        [f"n{index}" for index in range(1, size)],
        transport,
        clock=FakeClock(),
        election_timeout=(0.2, 0.2),
        heartbeat_interval=0.05,
        random_source=random.Random(0),
    )
    if defer:
        node.enable_deferred_sends()
    return node, transport


def elect(node: RaftNode) -> RaftNode:
    """Drive a deferred node through pre-vote and vote to leadership."""
    node.clock.advance(0.3)
    node.tick()
    assert node.role is Role.PRE_CANDIDATE
    pre_votes = node.take_outbound()
    assert pre_votes and {item.kind for item in pre_votes} == {"pre_vote"}
    for item in pre_votes[:2]:
        node.deliver(
            item.peer, "pre_vote", PreVoteResponse(node.current_term, True)
        )
    assert node.role is Role.CANDIDATE
    votes = node.take_outbound()
    assert votes and {item.kind for item in votes} == {"request_vote"}
    for item in votes[:2]:
        node.deliver(
            item.peer, "request_vote", RequestVoteResponse(node.current_term, True)
        )
    assert node.role is Role.LEADER
    node.take_outbound()
    return node


def test_tick_queues_messages_instead_of_calling_the_transport():
    """Verify a deferred tick produces outbound messages and no RPCs."""
    node, transport = make_node()

    node.clock.advance(0.3)
    node.tick()

    outbound = node.take_outbound()
    assert transport.sent == []
    assert [item.peer for item in outbound] == ["n1", "n2", "n3", "n4"]
    assert all(isinstance(item, Outbound) for item in outbound)
    assert {item.kind for item in outbound} == {"pre_vote"}
    assert node.take_outbound() == []


def test_deferred_leader_sends_heartbeats_to_every_peer():
    """Verify a deferred leader queues one heartbeat per peer per interval."""
    node = elect(node=make_node()[0])
    transport = node.transport

    node.clock.advance(0.06)
    node.tick()

    outbound = node.take_outbound()
    assert transport.sent == []
    assert {item.kind for item in outbound} == {"append_entries"}
    assert len(outbound) == 4


def test_late_append_entries_response_with_old_term_is_discarded():
    """Verify a response from a previous term cannot advance the commit."""
    node = elect(make_node()[0])
    term = node.current_term
    node._append_entry({"msg_id": "m1"})
    node.take_outbound()

    outcome = node.deliver(
        "n1",
        "append_entries",
        AppendEntriesResponse(term - 1, True, match_index=1),
    )

    assert outcome == "stop"
    assert node.current_term == term
    assert node.commit_index == 0
    assert node._match_index["n1"] == 0
    assert node.result_at(1, term) is None


def test_late_append_entries_response_with_newer_term_steps_down():
    """Verify a newer term in a stale reply forces the leader to follow."""
    node = elect(make_node()[0])
    term = node.current_term
    node._append_entry({"msg_id": "m1"})
    node.take_outbound()

    outcome = node.deliver(
        "n1",
        "append_entries",
        AppendEntriesResponse(term + 5, True, match_index=1),
    )

    assert outcome == "stop"
    assert node.role is Role.FOLLOWER
    assert node.current_term == term + 5
    assert node.commit_index == 0


def test_late_pre_vote_response_after_step_down_is_ignored():
    """Verify a pre-vote reply cannot revive an abandoned candidacy."""
    node, _ = make_node()
    node.clock.advance(0.3)
    node.tick()
    assert node.role is Role.PRE_CANDIDATE
    stale_term = node.current_term
    node.take_outbound()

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
    assert node.role is Role.FOLLOWER

    outcome = node.deliver(
        "n1", "pre_vote", PreVoteResponse(stale_term, True)
    )

    assert outcome == "ok"
    assert node.role is Role.FOLLOWER
    assert node.current_term == stale_term + 1
    assert node.take_outbound() == []


def test_stale_vote_response_does_not_elect_a_candidate():
    """Verify a vote reply from an older term cannot grant leadership."""
    node, _ = make_node()
    node.clock.advance(0.3)
    node.tick()
    for item in node.take_outbound()[:2]:
        node.deliver(
            item.peer, "pre_vote", PreVoteResponse(node.current_term, True)
        )
    assert node.role is Role.CANDIDATE
    term = node.current_term
    node.take_outbound()

    outcome = node.deliver(
        "n1", "request_vote", RequestVoteResponse(term - 1, True)
    )

    assert outcome == "ok"
    assert node.role is Role.CANDIDATE
    assert node.current_term == term


def test_stale_replication_reply_does_not_commit_a_replaced_entry():
    """Verify a reply for an overwritten entry cannot commit it."""
    node = elect(make_node()[0])
    term = node.current_term
    node._append_entry({"msg_id": "m1"})
    node.take_outbound()

    # A single success is not a quorum, so nothing commits yet.
    assert node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=1)
    ) == "ok"
    assert node.commit_index == 0

    # A late reply from the previous term must not complete the quorum.
    assert node.deliver(
        "n2",
        "append_entries",
        AppendEntriesResponse(term - 1, True, match_index=1),
    ) == "stop"
    assert node.commit_index == 0
    assert node.result_at(1, term) is None


def test_mismatched_reply_queues_exactly_one_retry():
    """Verify a conflict reply produces one follow-up replication attempt."""
    node = elect(make_node()[0])
    node._append_entry({"msg_id": "m1"})
    node.take_outbound()

    node.deliver(
        "n1",
        "append_entries",
        AppendEntriesResponse(node.current_term, False, conflict_index=0),
    )

    retries = node.take_outbound()
    assert len(retries) == 1
    assert retries[0].peer == "n1"
    assert retries[0].kind == "append_entries"
    assert node._next_index["n1"] == 1


def test_late_reply_after_a_leadership_cycle_cannot_commit_an_old_term_entry():
    """Verify a current-term reply cannot commit an entry from an older term."""
    node = elect(make_node()[0])
    first_term = node.current_term
    node._append_entry({"msg_id": "m1"})
    node.take_outbound()

    # Lose the leadership and win it back: the new term adds an internal no-op.
    node._become_follower(first_term + 1)
    elect(node)
    assert node.current_term == first_term + 2
    assert node.log.last_index == 2
    node.take_outbound()

    for peer in ("n1", "n2"):
        outcome = node.deliver(
            peer,
            "append_entries",
            AppendEntriesResponse(node.current_term, True, match_index=1),
        )
        assert outcome == "ok"

    # Index 1 belongs to the previous term, so matching it is not enough.
    assert node.commit_index == 0
    assert node.last_applied == 0

    for peer in ("n1", "n2"):
        node.deliver(
            peer,
            "append_entries",
            AppendEntriesResponse(node.current_term, True, match_index=2),
        )
    assert node.commit_index == 2


def test_late_success_does_not_rewind_match_or_next_index():
    """Verify a duplicate old success cannot undo replication progress."""
    node = elect(make_node()[0])
    term = node.current_term
    node._append_entry({"msg_id": "m1"})
    node.take_outbound()

    node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=1)
    )
    assert node._match_index["n1"] == 1
    assert node._next_index["n1"] == 2

    # The peer reported a conflict and the leader lowered next_index, then a
    # duplicate of the first success arrives with an older match_index.
    node._next_index["n1"] = 1
    outcome = node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=0)
    )

    assert outcome == "ok"
    assert node._match_index["n1"] == 1
    assert node._next_index["n1"] == 1

    # A fresh success restores the normal progress pair.
    node.deliver(
        "n1", "append_entries", AppendEntriesResponse(term, True, match_index=1)
    )
    assert node._match_index["n1"] == 1
    assert node._next_index["n1"] == 2


def test_late_install_snapshot_reply_is_discarded_after_step_down():
    """Verify a snapshot reply from a previous term cannot move progress."""
    from server.ray_app.consensus.log import RaftLog
    from server.ray_app.consensus.messages import InstallSnapshotResponse

    node = elect(make_node()[0])
    term = node.current_term
    node.log = RaftLog(snapshot_index=3, snapshot_term=1)
    node.commit_index = 3
    node.last_applied = 3
    node._snapshot_data = b"snapshot"
    node._next_index["n1"] = 1
    node._match_index["n1"] = 0

    node._replicate("n1")
    outbound = node.take_outbound()
    assert len(outbound) == 1
    assert outbound[0].kind == "install_snapshot"

    node._become_follower(term + 1)
    outcome = node.deliver(
        "n1", "install_snapshot", InstallSnapshotResponse(term, True)
    )

    assert outcome == "stop"
    assert node._match_index["n1"] == 0
    assert node._next_index["n1"] == 1
    assert node.commit_index == 3


def test_install_snapshot_reply_advances_and_queues_the_append():
    """Verify a successful snapshot reply moves progress to the next index."""
    from server.ray_app.consensus.log import RaftLog
    from server.ray_app.consensus.messages import InstallSnapshotResponse

    node = elect(make_node()[0])
    term = node.current_term
    node.log = RaftLog(snapshot_index=3, snapshot_term=1)
    node.commit_index = 3
    node.last_applied = 3
    node._snapshot_data = b"snapshot"
    node._next_index["n1"] = 1
    node._match_index["n1"] = 0
    node._replicate("n1")
    node.take_outbound()

    outcome = node.deliver(
        "n1", "install_snapshot", InstallSnapshotResponse(term, True)
    )

    assert outcome == "ok"
    assert node._next_index["n1"] == 4
    assert node._match_index["n1"] == 3
    followup = node.take_outbound()
    assert len(followup) == 1
    assert followup[0].kind == "append_entries"
    assert followup[0].message.prev_log_index == 3


def test_incoming_message_during_a_send_discards_the_stale_reply():
    """Verify a new leader that appears mid-send invalidates the in-flight reply."""
    node = elect(make_node()[0])
    term = node.current_term
    node._append_entry({"msg_id": "m1"})
    outbound = node.take_outbound()
    assert outbound

    # While the messages are in flight, a higher-term leader wins the election.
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
    assert node.role is Role.FOLLOWER
    assert node.current_term == term + 1

    for item in outbound:
        outcome = node.deliver(
            item.peer,
            item.kind,
            AppendEntriesResponse(term, True, match_index=1),
        )
        assert outcome == "stop"

    assert node.commit_index == 0
    assert node._match_index["n1"] == 0
    assert node.take_outbound() == []
