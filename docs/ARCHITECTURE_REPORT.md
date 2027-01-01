# 📘 SD Calendar Distributed-System Architecture

## 📘 1. Scope and service

SD Calendar is a shared calendar application with user accounts, personal
events, group meetings, invitations, attendance decisions, availability
checks, conflict detection, per-user calendar sharing, and incremental
synchronization. Browser and Python clients submit commands through an HTTP
API. Five Raft replicas maintain the authoritative state; three stateless API
processes provide interchangeable entry points.

This report documents the implemented native runtime. The `server/core/`
package holds the runtime-independent calendar API, state machine, and Raft
consensus library; the current runtime does not depend on Ray or an external
coordinator.

The following guarantees are deliberately distinguished:

- **Durable, ordered command application:** a command is acknowledged as
  committed only after the leader has replicated it to a majority and applied
  it through the deterministic state machine.
- **Quorum-confirmed reads:** the cluster facade checks for a stable leader
  and recent quorum confirmation before reading the leader's applied state.
  This is not a Raft `ReadIndex` barrier and this project does not claim a
  stronger formal linearizability guarantee.
- **Fault tolerance:** a five-replica cluster can continue with three
  reachable replicas. It does not provide availability without quorum.
- **Evidence limits:** the recorded two-host-loss runs use isolated logical
  nodes and simulated network profiles on a single Linux host. They do not
  demonstrate survival of that physical host's loss or behavior on a physical
  LAN/WAN.

## 🧩 2. System topology

```text
 Browser application                           Python offline client
 React + Vite                                   local SQLite outbox
       |                                             |
       | /api/1, /api/2, /api/3                      | HTTPS/HTTP
       +-------------------------+-------------------+
                                 v
                +----------------+----------------+
                | Stateless FastAPI service tier  |
                | api-1       api-2       api-3   |
                +---+-----------+-----------+-----+
                    |           |           |
                    +-----------+-----------+
                                | HTTPS/mTLS in configured deployment
                                | internal token + JSON HTTP contracts
                                v
      +----------+----------+----------+----------+----------+
      | n0       | n1       | n2       | n3       | n4       |
      | Raft     | Raft     | Raft     | Raft     | Raft     |
      | replica  | replica  | replica  | replica  | replica  |
      | FSM      | FSM      | FSM      | FSM      | FSM      |
      | SQLite   | SQLite   | SQLite   | SQLite   | SQLite   |
      +----------+----------+----------+----------+----------+
              One independent log and state copy per replica
```

Each API can contact the configured replicas directly. It discovers the
current leader rather than depending on a fixed coordinator. A replica is an
ordinary process and may become leader; leadership is replaceable through a
new Raft election.

For the strict `lan` and `wan` configuration profiles, validation requires
five stable replica IDs (`n0`–`n4`) on five distinct logical hosts and three
API processes on three distinct logical hosts. The `local` profile permits
co-location for development. The Docker reference deployment is single-host:
its containers isolate process and data lifecycles, not physical host failure.

### 📂 2.1 Process and module boundaries

| Component | Implementation | Responsibility |
| --- | --- | --- |
| Public API | `server/core/api.py`, `server/cmd/sdcald.py` | Authentication, request validation, business-query routes, readiness, and HTTP error mapping. |
| Request security | `server/core/auth.py`, `server/core/http_security.py`, `server/core/ratelimit.py` | Password/token primitives, request-size limits, security headers, and authentication rate limiting. |
| API cluster facade | `server/native/cluster.py`, `server/core/raft_cluster.py` | Leader discovery, proposal forwarding, quorum checks, replicated-state reads, and shared snapshot query helpers. |
| Internal transport and auth | `server/native/transport.py`, `server/native/auth.py` | Authenticated Raft RPC delivery, client TLS, per-peer failure cooldown, and the internal shared-secret policy. |
| Replica runtime | `server/native/replica.py`, `server/cmd/sdcal_replica.py`, `server/native/lock.py` | One process per replica; serializes consensus work, runs ticks, dispatches RPCs, exposes authenticated internal endpoints, and holds the database writer lock. |
| Raft implementation | `server/core/consensus/`, `server/core/raft_actor.py` | Election, replication, commit, snapshots, recovery, and application callbacks. |
| Calendar state machine | `server/core/fsm.py`, `server/core/state.py` | Deterministic account, event, attendance, sharing, availability, and sync behavior. |
| Durable storage | `server/core/consensus/storage.py`, `pkg/security.py` | SQLite metadata, encrypted log entries, snapshots, and recovery. |
| Server protocol | `pkg/protocol/` | Server-side envelope validation, command codes, canonical serialization, and signature input. |
| Observability | `server/native/metrics.py`, `server/core/logging_config.py` | In-memory replica metrics and the UTC logging formatter. |
| Python client | `client/outbox.py` | Encrypted local queue, retries, conflict handling, and cursor-based reconciliation. |
| Web client | `ui/src/` | Calendar interface, browser-local projection and queue, command signing, API failover, and sync. |
| Cluster operations | `server/native/config.py`, `server/native/profiles.py`, `server/native/ctl.py`, `server/native/tls.py`, `server/cmd/sdcalctl.py` | Configuration checks, timeout profiles, strict placement, certificate generation, process lifecycle, and status. |
| Development coordinator | `server/core/coordinator.py` | In-process command application and queries without Raft or durable state. |

`server/core/coordinator.py` provides an in-process development mode. It
applies the same calendar state machine without a replicated cluster; its
memory state is lost when that process exits. It is not the production
consensus path.

## 🧩 3. Consensus and replication

### 🧩 3.1 Raft membership and terms

The cluster has five fixed members. Its quorum is
`floor(5 / 2) + 1 = 3`. The implementation persists each replica's current
term and vote, uses pre-vote before starting a disruptive election, and
grants at most one vote per term subject to the candidate log being at least
as up to date as the voter's log. Election deadlines are randomized within a
validated profile range. Leaders send periodic heartbeats and step down after
learning of a higher term.

`RaftNode` has four roles: follower, pre-candidate, candidate, and leader. A
node starts pre-vote without changing its term; only after a majority of
pre-votes does it increment its term, campaign for itself, and persist the new
term and vote. Pre-vote responses and vote responses from a higher term force
the receiver back to follower. A node with recent leader contact—within the
minimum election timeout—does not start an election or grant a pre-vote,
which keeps a partitioned member from disrupting a healthy leader. Log
freshness compares last log term first and last log index second. The leader
appends one internal no-op entry when it has uncommitted entries from an
earlier term, so those entries can satisfy the current-term commit rule.

The named timeout profiles keep tick, heartbeat, transport, election, and
peer-cooldown timings consistent:

| Profile | Heartbeat | Transport timeout | Election range | Failed-peer cooldown |
| --- | ---: | ---: | ---: | ---: |
| `local` | 0.05 s | 0.1 s | 0.5–1.5 s | 0.5 s |
| `lan` | 0.10 s | 0.3 s | 1.5–3.0 s | 1.0 s |
| `wan` | 0.25 s | 1.0 s | 3.0–6.0 s | 2.0 s |

Profile validation rejects invalid timing relationships. The low election
timeout must be greater than three heartbeat intervals and greater than the
transport timeout; the high timeout must be greater than the low timeout.
These are configured timing values, not performance guarantees for arbitrary
networks. The standalone replica CLI defaults to the `local` timing values
unless a cluster configuration supplies a profile.

### 🧩 3.2 Log replication and commit

1. The API authenticates a request, validates its command envelope and
   referenced users, and asks `NativeRaftCluster` to propose it.
2. The facade reads replica status in two consecutive sweeps. It accepts a
   leader only when the observations agree on leader and term and no peer
   reports a higher term.
3. The leader appends and persists the new entry before attempting
   replication. Replication uses `AppendEntries`, including previous
   index/term checks, to reconcile follower logs.
4. The leader advances the commit index only for entries from its current
   term that are replicated on a majority. Followers learn the commit index
   from subsequent replication messages.
5. Each replica applies committed entries in index order. The API returns the
   command result after the leader applies it; if the request cannot commit,
   the service reports an unavailable result rather than treating it as
   committed.

Consensus messages use the project's versioned JSON codec over native
HTTP(S), not Python pickle or an actor framework. The runtime moves network
sends outside the consensus lock and orders sends to favor healthy peers.
Transport failures are surfaced and peers can enter a bounded cooldown to
avoid repeated slow requests.

The leader tracks `next_index` and `match_index` per peer. `AppendEntries`
carries the previous log index and term; a follower that misses an entry
returns a conflict hint, allowing the leader to move `next_index` back to the
first conflicting index instead of probing one entry at a time. A follower
truncates only a conflicting suffix and rejects gaps, duplicate entries with
different payloads at the same index and term, and entries behind its
snapshot. The leader persists an entry before updating its in-memory log.
Only entries from the leader's current term count toward the commit scan;
once the majority position advances, the leader applies the entire contiguous
committed prefix in order.

`RaftNode.propose` requires leadership. It returns a result only if the new
entry has committed by the time the call finishes; an uncommitted proposal
returns no result, and the replica HTTP layer maps that to `503`. Proposal
does not block waiting for a later commit. Results are cached in memory by log
index and term until snapshot compaction removes them. A new leader does not
inherit the previous leader's result cache, so a retry of an already-applied
command is reconciled through the state machine's deduplication record after
the entry is present in the replicated log.

### 💾 3.3 Snapshots, restart, and lagging replicas

Each replica persists the log and compacted snapshot locally. When the applied
log passes its snapshot threshold, the replica serializes its state, persists
the snapshot and its included index/term, then removes the covered log prefix.
On restart it restores the snapshot and replays the remaining log before
participating normally.

A lagging follower receives missing log entries where available. If its
required prefix has already been compacted, the leader sends
`InstallSnapshot`; the follower restores that state and resumes log
replication. A replica with an empty data directory must retain its stable
replica ID and catch up from the cluster. A database is single-writer: a
sidecar lock prevents a second process from opening the same replica data as
an active writer.

Snapshot compaction happens when `last_applied - snapshot_index` is strictly
greater than the configured threshold. The node asks the application state
for a snapshot, persists that snapshot through storage before deleting the
covered log rows, and retains only cached command results at or after the
snapshot index. `InstallSnapshot` is a no-op when its snapshot index is not
ahead of the follower's existing snapshot or commit index; otherwise the
follower persists the snapshot, clears its log, restores the application
state, and sets both commit and applied indexes to the snapshot index.

The stored snapshot row and the snapshot metadata must agree on included
index and term, and restoring a snapshot requires a configured restorer. A
snapshot receipt or startup cannot silently proceed with an empty state when
that agreement or restorer is missing. The current term and vote, snapshot
index and term, and log are stored in SQLite; `commit_index` is rebuilt from
the snapshot index and subsequent commits after restart. Log entries beyond
the snapshot remain on disk so the node can catch up, but they are applied
again only as commit advances. The snapshot body contains the full FSM state
described in section 4; the synchronization log itself is not included in an
ordinary state snapshot.

### 📌 3.4 Read path and availability

The facade requires a leader confirmed by two status sweeps, a majority of
reachable replicas, and a recent quorum confirmation reported by the leader
before calling leader-backed read endpoints. This prevents a partitioned,
isolated leader from presenting its local state as a healthy cluster read.
The confirmation is bounded by the election-timeout window; it is not an
explicit log read barrier. `GET /v1/status` is an aggregate diagnostic and
does not itself require quorum; readiness and user-facing state reads have
their own checks.

With three replicas unavailable, no quorum exists. The service fails closed:
it does not acknowledge new writes or serve these leader reads as valid, and
readiness reports unavailable. Committed data remains on the surviving disks
and service can resume after a majority returns.

`RaftNode.status()` reports `quorum_confirmed` only for a leader that counts
itself plus peers returning a successful `AppendEntries` or
`InstallSnapshot` response for the current term within one minimum election
timeout. Success sets or refreshes a peer's acknowledgement timestamp;
becoming follower or leader clears the acknowledgement set. The facade's
two-sweep leader check also rejects a candidate if any replica reports a
higher term, then repeats the sweep and requires the same leader ID and term
in both observations. `GET /ready` fails with `503` when authentication
configuration is invalid or, in cluster mode, when there is no leader or no
quorum. `GET /health` is only a liveness probe; it does not check storage,
quorum, or the state machine.

### 🧩 3.5 Replica runtime and message delivery

A replica process wraps `RaftNode` in `ReplicaRuntime`. The runtime owns a
reentrant lock, a condition variable for applied-index waiters, a daemon tick
thread, and a lazily started `ThreadPoolExecutor` with eight workers. The
runtime and its storage are single-process objects; the sidecar database lock
is acquired before the runtime is constructed and released during shutdown.

The tick thread runs the node tick at the configured tick interval. Outbound
messages are queued by the node while the consensus lock is held; the runtime
drains them, releases the lock, and delivers them in parallel. Sends are
grouped into at most eight delivery rounds. Within a round, blocked peers are
skipped, degraded peers are sorted after healthy peers, and responses are
collected in the original send order so applying them stays deterministic.
Transport errors are collected rather than raised out of the tick loop.
Messages produced after the eighth round are not sent by that delivery pass:
they have already been removed from the node's outbound queue, so later ticks
or requests must generate new outbound traffic.

Incoming Raft messages and proposals also take the consensus lock. An incoming
message is handled and its response plus any outbound messages are drained
under the lock; network delivery then happens outside it. A proposal is
appended under the lock when the node is the leader, outbound messages are
delivered outside the lock, and the runtime checks once whether a result was
produced. The HTTP handler does not wait for a later commit.

The replica `sync` endpoint exposes a bounded long-poll. Besides validating
`since`, `limit`, and `wait_timeout`, the runtime waits on the condition only
when `include_snapshot` is false, the applied index has not moved beyond
`since`, and the timeout is nonzero. Waiters are notified when the applied
index increases. Limits are 1,000 entries, two seconds of wait time, and a
non-negative cursor.

`RaftReplica` layers periodic application work on the node. On a leader tick,
at most once per second, it checks whether the state machine has expired
events, requires current `quorum_confirmed`, and refuses to queue more than
one pending internal `EVALUATE` command. It proposes that command with the
reserved `system` identity. Other runtime methods expose state snapshots,
account and device-key snapshots, availability and conflict queries, sync,
status, and metrics, each taking the runtime lock as appropriate.

### 🧩 3.6 Consensus wire protocol

Consensus messages use codec version 1: a JSON object with `version`, `type`,
and `payload`, encoded as compact, sorted-key UTF-8 JSON with ASCII escaping
and `allow_nan` disabled. Supported message types are `LogEntry`, `PreVote`,
`PreVoteResponse`, `RequestVote`, `RequestVoteResponse`, `AppendEntries`,
`AppendEntriesResponse`, `InstallSnapshot`, and
`InstallSnapshotResponse`. Decoding rejects non-bytes input, invalid UTF-8 or
JSON, booleans used as integers, an unknown version or message type, missing
fields, wrong field types, non-JSON-serializable commands, and invalid
base64 snapshot data. Unknown extra fields are ignored, and decoding does not
require the input bytes to be canonically encoded. Snapshot bytes travel
base64-encoded inside the JSON document, so a snapshot must fit within the
replica HTTP request limit of 8 MiB by default.

Message dataclasses are frozen. `InMemoryNetwork` provides a synchronous test
network with bidirectional partition cuts and raises `TransportError` for
blocked or unknown peers. Clocks expose a monotonic `now()`; `RealClock` uses
`time.monotonic()`, while `FakeClock` advances only by non-negative amounts
for deterministic tests. The codec itself imposes no size or rate limit;
limits come from the replica HTTP body cap and configured timeouts.

## 📌 4. Calendar state machine and business behavior

### 📌 4.1 Deterministic application and state layout

`CalendarFSM` is applied in the same committed log order on each replica.
Applying an entry does not depend on an unrecorded local clock or randomness;
time-sensitive evaluation receives its timestamp as command data. Invalid
commands produce deterministic rejections rather than partial state changes.
Snapshots contain the state needed to resume the same future behavior.

The FSM owns accounts and device keys, events, attendance, alternate-time
proposals, calendar shares and invitations, availability updates, deduplication
records, and the bounded synchronization history. Its query projections
enforce visibility and sharing rules before exposing events.

The in-memory state has these maps:

| Field | Contents |
| --- | --- |
| `accounts` | User ID to password salt/hash and KDF label. |
| `device_keys` | User ID to key ID to Ed25519 public key hex. |
| `events` | Event UID to metadata, sequence, state, organizer, participants, visibility, and payload. |
| `attendance` | Event UID to user ID to response string. |
| `counters` | Event UID to user ID to the full counter-proposal payload. |
| `calendar_shares` | Owner to calendar to accepted users, pending users, default permission, and per-user permission map. |
| `busy` | User ID to publication sequence and validated busy windows. |
| `seen` | Sender ID to message ID to applied index and result for deduplication. |
| `log` | Bounded synchronization history entries with index, message ID, command, and result. |

`applied_index` advances whenever a newly applied FSM result has code 200,
including no-op results such as a stale `BUSY_UPDATE`; it is reported in
results, sync pages, and snapshots. Rejected commands and deduplicated retries
do not advance it. History is capped at 10,000 entries and
each sender's deduplication table at 1,000 entries; trimming removes the
oldest entries. Applying an entry first routes internal `REGISTER_ACCOUNT`
and `REGISTER_DEVICE_KEY` commands directly to their handlers. All other
entries are parsed through `Envelope.from_dict`, deduplicated by
`(sender_id, msg_id)` with a legacy fallback under the wildcard sender, then
dispatched by command type. A newly applied code-200 command advances
`applied_index`, records its result in `seen`, and appends one history entry. A rejected
command returns its status code and reason without changing state, the
applied index, history, or deduplication records. Unknown command types are
rejected with 422 `unsupported_command`.

`CalendarState.apply` wraps the FSM so the replicated log never raises into
the Raft loop: `KeyError`, `TypeError`, and `ValueError` become 422 results
with the exception text as the reason, while unexpected exceptions expose
only the exception class name. This wrapping is deterministic across
replicas; replicas must run the same code and receive the same command data.

Snapshots deep-copy all FSM maps and the applied index. Internal snapshots can
optionally include the history log for testing, but the storage snapshot used
by Raft excludes the log. Restore accepts missing fields with empty defaults,
coerces the applied index to an integer, and migrates an older seen-record
layout into the wildcard sender bucket when every entry matches the
legacy shape.

### 🔌 4.2 Accounts, device keys, and command validation

Internal account registration validates the user ID against
`^[a-z0-9][a-z0-9_.-]{2,31}$`, rejects the reserved `system` ID, requires a
32-hex-character salt, a 64-hex-character password hash, and an allowed KDF
label (`scrypt` or the legacy `pbkdf2-sha256`). A duplicate user returns 409
`user_id_taken`. Internal device-key registration validates the user and a
key ID of the form `did:<user>:<12hex>`, where the 12-hex suffix must match
the supplied 64-hex Ed25519 public key; a key ID already bound to another
user is rejected, an identical repeat is reported as deduplicated, and a
different key under the same key ID returns 409 `key_id_taken`.

Commands are envelopes containing deployment and group IDs, `msg_id`, command
type, event UID, sequence, sender ID, device key ID, client timestamp,
payload, and signature. The command set includes:

| Command | State-machine effect |
| --- | --- |
| `REGISTER_ACCOUNT`, `REGISTER_DEVICE_KEY` | Create an account and register its public signing key. |
| `REQUEST` | Create or update a personal event or propose/update a group meeting. |
| `REPLY` | Record `ACCEPTED`, `DECLINED`, or `TENTATIVE` attendance. |
| `COUNTER` | Submit an alternate interval for a proposed group meeting. |
| `REANCHOR`, `DECLINECOUNTER` | Accept an organizer-authorized counter-proposal or reject it. |
| `CLOSE_POLL`, `REOPEN` | Evaluate a group meeting or reopen its decision process where allowed. |
| `CANCEL`, `EVALUATE` | Cancel an event or deterministically expire/evaluate due events. |
| `BUSY_UPDATE` | Update a user's availability signal. |
| `SHARE_CALENDAR`, `RESPOND_CALENDAR_SHARE` | Invite a user to a calendar with a permission, then accept or decline that invitation. |

Event payload parsing accepts an optional description string and optional
visibility of `public` or `private`. Kind is `personal` or `group`, defaulting
to `group` when participants are present and `personal` otherwise.
Participants may be strings or objects with a `user_id`, are deduplicated in
order, and require a non-empty list for group events. When `start` or `end` is
present, both must be UTC-aware strings with `start < end`; group creation
defaults `deadline_utc` to the start time. Confirmation rules are `ALL`,
`MAJORITY`, `QUORUM`, or `ORGANIZER`, defaulting to `ALL`. A `QUORUM` rule
requires a non-boolean integer between 1 and the participant count.

On `REQUEST`, a new event requires `sequence == 1`, checks the organizer's
schedule for conflicts, and starts as `CONFIRMED` for a personal event or
`PROPOSED` for a group meeting. Updating requires edit permission: the
organizer or a share with `edit`. Non-organizer editors cannot change
owner-only fields (`visibility`, `availability`, `privacy`,
`hide_from_freebusy`); the existing values are copied back into the payload
before validation continues. Updates require exactly the next sequence and
reject stale, gap, terminal, or kind-changing requests. A group update clears
counter-proposals and resets attendance to `PROPOSED` when the time window
changes or a participant is added; otherwise attendance is filtered to the
remaining participants. A personal update clears counters and returns the
event to `CONFIRMED`. The update conflict check uses the authenticated editor
(`envelope.sender_id`), so a non-organizer with edit permission is checked
against that editor's calendar rather than the organizer's.

### 🔌 4.3 Event lifecycle, polls, and counter-proposals

Group meetings move through `PROPOSED`, `CONFIRMED`, `NOT_CONFIRMED`,
`EXPIRED`, and `CANCELLED`. The confirmation policy is selected when a meeting
is created (all, majority, quorum, or organizer); the state machine evaluates
the policy against recorded participant responses. A change to the meeting's
time or participant set can invalidate prior responses and require a new
decision round. Personal events are represented in the same replicated state
and use owner-editable visibility and availability fields.

`REPLY` requires the sender to be a participant, the response to be
`ACCEPTED`, `DECLINED`, or `TENTATIVE`, and the envelope sequence to equal the
event's current sequence; replies do not advance the event sequence. Terminal
`EXPIRED` and `CANCELLED` events return 410 `terminal_event`. For a
non-terminal, non-`PROPOSED` event, the response is recorded as a late
response such as `LATE_ACCEPTED` without changing event state. On a
`PROPOSED` event, an `ACCEPTED` response from a participant with a schedule
conflict is rejected.
Otherwise the response is state and the poll is re-evaluated: reaching the
required count moves the meeting to `CONFIRMED`; if remaining unanswered
participants can no longer satisfy the rule, it moves to `NOT_CONFIRMED`.

`COUNTER` requires a participant and the next sequence, rejects terminal and
non-`PROPOSED` events, validates the alternate interval, and rejects a
conflict for the sender. It stores the full payload per user, advances the
event sequence, and clears all attendance so the round can be decided again.
`DECLINECOUNTER` is organizer-only, removes a named counter-proposal, and
advances the sequence. `REANCHOR` is organizer-only, requires the named
counter-proposal to exist, validates its interval and the organizer's
calendar, applies the new start/end, sets the deadline to the new start,
returns the event to `PROPOSED`, clears attendance, and removes all counters.

`CLOSE_POLL` is organizer-only and requires a `PROPOSED` event. It confirms
the meeting under `ORGANIZER` or when the policy threshold is already reached;
otherwise it marks the meeting `NOT_CONFIRMED`. `REOPEN` is organizer-only,
rejects personal events, terminal events, and already-open polls, returns the
event to `PROPOSED`, and clears attendance unless `reask` is explicitly false.
`EVALUATE` is accepted only from the reserved `system` sender, validates its
`now` timestamp, and moves every `PROPOSED` event whose deadline is at or
before that time to `EXPIRED`, advancing each affected event's sequence and
removing its counters.

`CANCEL` requires edit permission, advances the sequence, and marks the event
`CANCELLED`; repeating cancellation on an already-cancelled event returns an
idempotent result after the sequence check. Confirmation counts only current
participants. `ORGANIZER` always permits manual close; `MAJORITY` requires
`floor(participant_count / 2) + 1`; `QUORUM` uses its configured integer;
`ALL` requires every participant. The "possible" check counts accepted plus
unanswered participants, so a declined response can make a meeting
impossible before its deadline. Terminal events reject updates and most
mutations with 409 or 410 responses.

### 🗓️ 4.4 Availability, busy updates, and conflicts

`BUSY_UPDATE` carries a publication sequence `pub_seq` of at least 1 and a
list of windows. Each window must contain only `start`, `end`, and
`availability`, with strings for the interval and availability of `available`
or `busy`. Windows must be ordered and valid. A newer publication sequence
replaces the user's prior windows; an older or equal sequence returns
`stale: true` without replacing them. The command still passes through the
normal applied-index and history path, but `BUSY_UPDATE` entries are omitted
from returned synchronization entries. The list length and individual window
duration are not capped by the state machine.

Availability queries accept an optional user list and optional start/end
pair. When the user list is omitted, the state uses the union of users with
busy publications and event organizers or participants. When a viewer is
present, the result is limited to users whose free/busy information the
viewer may see. The query returns a per-user `busy` or `available` value and
the applied index used for the answer. Event-derived busy time excludes
cancelled, expired, and not-confirmed events. A personal event makes only its
organizer busy and can hide its availability; a group event makes its
organizer busy and makes participants busy once confirmed, or when they have
responded `ACCEPTED` or `TENTATIVE` before confirmation. An external viewer is
allowed through `_can_view_freebusy` when the owner has shared any calendar
with that viewer at `freebusy` or higher; the organizer busy branch
additionally checks for a share on the event's own calendar. Once a group
meeting is `CONFIRMED`, every participant counts as busy, including a
participant whose recorded response is `DECLINED`; the organizer is busy for a
group event that is not `CANCELLED`, `EXPIRED`, or `NOT_CONFIRMED` regardless
of attendance.

Conflict queries validate the interval and return overlapping event entries
and busy-window entries for one user, together with the applied index.
`exclude_uid` removes one matching event from consideration. The conflict
query has no viewer parameter and does not check edit permission; on an
availability query, supplying `exclude_uid` requires the event to exist and,
when a viewer is present, requires edit permission for it. The public
API restricts the conflict route to the authenticated user's own calendar;
availability queries may name other users if the visibility rules permit.
Calendar shares use the permission hierarchy `freebusy` < `details` < `edit`.
The effective permission is the least-privileged matching share unless the
recipient has an explicit per-recipient assignment on the organizer's share;
group events in `PROPOSED` or `NOT_CONFIRMED` do not expose details through
share-derived permissions. Revoked or filtered events disappear from the next
synchronized projection.

### 🔌 4.5 Calendar sharing, visibility, and projections

`SHARE_CALENDAR` addresses a named calendar and a list of recipients. Empty
recipients delete the owner's share. Each permission is normalized from
`freebusy`/`free_busy`, `details`/`view_details`, or `edit`. The command can
supply one default permission or a per-recipient permission map whose keys
exactly match the recipients; self-sharing is rejected. Previously accepted
recipients remain accepted when still listed, new recipients enter
`pending_users`, and accepted invitations add the user to `users`. Declining
removes the pending invitation and its per-user permission; an empty share
with no accepted or pending users is deleted. Recipients see invitations in
the synchronization projection until they answer explicitly.

Event visibility is decided by role and share. The organizer and participants
see the event. A recipient with only `freebusy` never receives details; a
recipient with `details` or `edit` may receive details unless the event is
private. A private event shown to a non-organizer is masked: it carries the
interval and availability metadata but not description or other details.
Masked views carry `masked: true` and the applicable permission; private masked
views mark `is_private`. `freebusy` projections contain the UID, start, end,
owner, kind, calendar ID, availability, and masking flags. Owner-only fields
are stripped from commands and non-organizer event views. A private event's
commands shown to another user have their payload reduced to start and end.

The FSM exposes query methods that apply these projections before returning
data. `event_view_for_user` returns either the full event, a masked event, or
no event; `freebusy_event_view_for_user` handles narrow availability shares.
`command_view_for_user` strips owner-only fields from command payloads.
Sharing updates and invitations are filtered per user in snapshots and sync
pages. The state machine also enforces that event sharing is scoped by the
event's calendar; a group's default calendar and any explicit `calendar_id`
participate in permission lookup.

Two projection gaps remain in the current synchronizer. For every entry and
snapshot event it returns, it copies the full `attendance` and `counters` maps
for the visible UID even when the event itself is masked; a recipient who sees
a masked private event, or a participant on a private event, can receive those
maps. In addition, `_shares_for` narrows the `users` list for an accepted
recipient to that recipient but copies the owner's full per-user
`permissions` mapping when present, exposing other recipients' permission
assignments on the same calendar.

### 🔌 4.6 Idempotency, sequencing, and synchronization

The state machine deduplicates commands by authenticated `(sender_id, msg_id)`.
A retry of the same command returns its recorded result rather than applying a
second mutation. A message ID must never be reused with different content.
Event sequences prevent an old offline edit from replacing newer event
state; stale-sequence conflicts require the client to refresh and issue a new
command with the correct sequence.

The synchronization endpoint scans the retained history after a cursor. For a
raw sync page, it returns up to `limit` entries newer than `since`; the next
cursor is the last scanned index, so omitted `BUSY_UPDATE` entries still
advance it. For a user projection, entries are filtered by whether the user
may view the command, owner-only fields are redacted, and each entry carries
the visible or masked event plus the event's attendance and counter maps for
that stage. A page forces a snapshot when the requested cursor precedes the
retained history window, or when an `EVALUATE` entry expired an event visible
to the user (the expiry has no event command of its own). A user snapshot
contains visible and masked events, attendance and counters for visible event
UIDs, calendar shares and invitations for the caller, and the applied index.
It does not expose other users' busy maps, accounts, device keys, seen records,
or the raw log.

The sync API returns authorized command history after a cursor and can include
a snapshot of the caller's current projection. Private events and shared
calendar views are filtered or masked for each user. Paginated synchronization
advances the cursor only as entries are reconciled; the Python client stores
the entries and cursor in one SQLite transaction. The browser keeps its own
local projection and command queue, retries transient failures, and stops
later commands for an event when an earlier command is waiting, preserving
per-event sequence order.

## 🔌 5. Client and API communication

### 🔌 5.1 Public HTTP API

The FastAPI service exposes account registration and login, Bearer validation,
command submission, state and synchronization reads, availability and
conflict queries, and user lookup/validation. Public requests use JSON and
Bearer authentication for calendar operations. Identity in a command must
match the authenticated principal; the API does not trust a client-supplied
sender ID.

The API application disables the generated `/docs`, `/redoc`, and
`/openapi.json` routes. Except for registration, login, health, and readiness,
every route resolves the caller through the Bearer header. The route surface
is:

| Route | Authentication | Behavior |
| --- | --- | --- |
| `POST /v1/auth/register` | Public | Creates an account through the internal `REGISTER_ACCOUNT` command and returns `201` with a bearer token. Invalid credentials or user IDs map to 422, duplicate IDs to 409, and rate limits to 429. |
| `POST /v1/auth/login` | Public | Verifies the stored password against the account snapshot, uses a dummy hash check when the account is absent, and returns `200` with a token. Bad credentials return 401 `invalid_credentials`. |
| `GET /v1/auth/me` | Bearer | Returns the authenticated `user_id`. |
| `POST /v1/users/validate` | Bearer | Returns `{exists: bool}`; malformed IDs are reported as not existing. |
| `GET /v1/users/search` | Bearer | Returns up to 20 sorted registered user IDs whose prefix matches `q`; an empty query returns the first 20 registered IDs. |
| `POST /v1/keys` | Bearer | Submits `REGISTER_DEVICE_KEY` for the authenticated user and returns the state-machine result; key-shape validation is delegated to the FSM. |
| `POST /v1/commands` and `/v1/command` | Bearer | Performs partial prechecks (internal type, `EVALUATE`, sender identity, signature, and parseable participant/share fields), then proposes the command. Returns the full command result on success; state-machine failures become HTTP errors whose `detail` is the full result envelope. Internal types and `EVALUATE` are rejected with 422. |
| `GET /v1/status` | Bearer | Returns the aggregate cluster or local coordinator status. This diagnostic does not itself require quorum. |
| `GET /ready` | Public | Checks that authentication is configured; in cluster mode it requires a leader and quorum and otherwise returns 503 `cluster_not_ready`. |
| `GET /health` | Public | Process liveness only: `{status: "ok"}`. |
| `GET /v1/kv/{key}` | Bearer | Returns a visible, redacted event by UID, or the visible event map plus `applied_index` when the path key is `*`; a missing event returns `found: false`. Unavailable leader or timeout returns 503, including `query_timeout` on read timeout. |
| `GET /v1/availability` | Bearer | Queries availability for a comma-separated user list (defaulting to self), required start/end, and optional `exclude_uid`. Interval or user errors return 422; unavailability returns 503. |
| `GET /v1/conflicts` | Bearer | Returns conflicts for the authenticated user only; a different `user` parameter is 403 `conflicts_are_self_only`. |
| `GET /v1/sync` | Bearer | Reads entries after `since` with a default limit of 100 and optional snapshot (default true). When snapshot is false, it performs a long-poll with a fixed internal two-second wait. |

Registration and device-key registration use internal commands rather than
ordinary client envelopes. Registration reuses the primitive account fields
(salt, hash, KDF) and returns a token only after the command result is
successful; any non-200 state-machine result is mapped to the corresponding
HTTP status. Device-key registration does not perform Ed25519 key validation
in the API layer; malformed keys are rejected by the state machine. Command
submission returns the entire command result, including applied index and
deduplication state, on success.

Before proposing a client command, the API rejects `internal_type` and
`type == "EVALUATE"`, requires `sender_id` to match the authenticated account,
and attempts an `Envelope.from_dict` parse to drive signature verification. A
malformed envelope is not rejected in this precheck; it is passed through to
the state machine, which calls `Envelope.validate()` and returns a
deterministic 422 result. For a group `REQUEST`, the API verifies well-formed
string or object participant entries against registered users and leaves
malformed entries to state-machine validation. For `SHARE_CALENDAR`, it
verifies well-formed string recipients and requires a supplied permission map
to have exactly the recipient keys with values among the canonical names
`freebusy`, `details`, and `edit`; the state machine later normalizes alias
spellings such as `free_busy` and `view_details`. A failed state-machine
result from `POST /v1/commands` returns the result's status code with the
entire result envelope as `detail` (`code`, `deduplicated`, `applied_index`,
and `result`). The registration and device-key endpoints map a failure to its
code with the inner `result` object as `detail`. A command that cannot reach
or confirm a leader returns 503; a successful command returns its result
payload.

The state queries use the same projection rules as the state machine. The
API's key route checks event visibility for the authenticated caller and
applies masked or freebusy fallbacks; availability and conflict queries fetch
a leader-confirmed snapshot and evaluate the query in the API process. A
snapshot or query timeout maps to 503 rather than returning partial data.
Readiness and liveness follow the checks in section 3.4.

The three API processes hold no durable calendar state. A browser can move to
another API after a connection failure or server-side error without changing
the authority for its data. A local development API mode may instead use the
in-process coordinator described in section 5.5; that mode does not offer Raft
replication.

`sdcald` starts the API process. Its flags select native runtime mode, an
optional cluster YAML configuration, API ID, listen host and port, legacy
`--no-ray`/`--embedded` aliases, replica count, and a JSON peer map; the peer
map can also come from `SDCAL_RAFT_PEERS`. A cluster configuration takes
precedence over the peer map. With a configuration file, the process reads the
auth secret file, internal token file, API tokens JSON, and API TLS material.
Without a configuration file, the process requires authentication secrets and
a peer map for cluster mode, or runs in local coordinator mode when the
cluster is disabled. Non-loopback publication without TLS is refused unless
`SDCAL_ALLOW_INSECURE_HTTP` explicitly permits it. API TLS accepts a server
certificate and key, with an optional CA; the listener sets
`ssl_cert_reqs=CERT_NONE`, so public clients are not required to present
client certificates. Uvicorn runs with a five-second graceful shutdown
timeout, and runtime secrets are cleared when the process exits.

### 🔌 5.2 Request authentication and HTTP hardening

Bearer tokens are checked first as signed tokens and then as configured API
tokens. A missing `Authorization` header returns 401 `authentication_required`;
a malformed or blank header returns 401 `invalid_authorization`. A valid
signed token must resolve to a user present in the current account snapshot,
otherwise it is rejected. Invalid signed tokens fall through to the configured
token registry; if the token signer is configured but no registry exists, the
failure is 401; if neither mechanism is configured, the failure is 503
`authentication_not_configured`; malformed secret or token configuration
produces 503 `authentication_configuration_invalid`. The API does not accept
cookies or query-string credentials.

Signature enforcement activates when the user has at least one registered
device key, when `SDCAL_REQUIRE_SIGNATURES` is truthy, when a signature is
present, or when the envelope's `key_id` starts with `did:`. The signer looks
up device keys for the authenticated user through the active cluster or
coordinator; lookup failure fails closed as 503. A missing key ID or missing signature
returns 403 `signature_required`; an unregistered key with a signature returns
403 `key_not_registered` (without a signature it returns `signature_required`);
and an invalid Ed25519 signature returns 403 `invalid_signature`. The
signature covers the canonical envelope fields
described in section 5.8. A malformed envelope that cannot be parsed is
passed to the state machine for its normal validation rejection rather than
bypassing the endpoint.

The HTTP security middleware is a pure ASGI layer. It reads
`SDCAL_MAX_REQUEST_BYTES` (64 KiB by default), rejects a declared
`Content-Length` above the cap before reaching the route, and otherwise
streams the request body while buffering it, returning 413
`{"detail":{"reason":"request_too_large"}}` as soon as the cap is exceeded.
The buffered body is replayed once to the application. On responses it adds
`X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`,
`Referrer-Policy: no-referrer`, `Cache-Control: no-store`, and a
permissions policy disallowing geolocation, microphone, and camera. HTTPS
responses also receive `Strict-Transport-Security: max-age=31536000;
includeSubDomains` when the header is absent. Middleware-generated error
responses receive the same basic security headers but not HSTS. There is no
CORS middleware, content-security policy, or request-ID layer.

Registration and login are protected by a fixed-window limiter keyed by
`route:client_host`. Defaults are 30 requests per 60 seconds, overridden by
`SDCAL_AUTH_RATE_LIMIT` and `SDCAL_AUTH_RATE_WINDOW_S`; rejected requests
still count toward the window and return 429
`too_many_auth_attempts` with `Retry-After`. The limiter keeps at most 10,000
keys, pruning expired keys and then the oldest start times. It is per-process
and in-memory, so each API replica tracks its own counters and a proxy that
collapses client addresses shares one bucket. Other routes are not rate
limited by this component.

### 🔌 5.3 API cluster facade

`NativeRaftCluster` is the API-side client for the replica tier. It validates
that every replica has an HTTP or HTTPS URL without query or fragment
components, validates positive finite client timeouts and TLS settings, and
accepts an internal token from its constructor or `SDCAL_INTERNAL_TOKEN`
(trimmed; blank values are treated as unset). `SDCAL_CLUSTER_CLIENT_TIMEOUT`
overrides the default 3.0-second client timeout. TLS configuration can be a
prebuilt SSL context or CA/certificate/key paths; certificate and key must be
supplied together, and conflicting TLS forms are rejected.

HTTP connections go through `PooledHttpClient`, which keeps per-origin
keep-alive connections, validates URLs, serializes JSON with sorted keys, and
adds the internal token only when configured. It buffers and decodes the full
JSON response, treats non-JSON as a transport error, and retries one failed
reused connection only for idempotent methods (`GET`, `HEAD`, `OPTIONS`) when
the socket appears stale. It has no response-size cap, no max idle connection
count, and no backoff or jitter. A failed proposal or read retry happens
immediately.

Leader discovery is deliberately uncached and conservative. `statuses()`
performs a sequential `GET /status` against every configured replica, skipping
transport errors, non-200 responses, and non-object payloads. `_pick_leader`
selects the highest `(term, node_id)` among statuses that claim the leader
role. `_confirmed_leader_with_statuses` takes a first sweep, rejects the
choice if any observed status reports a higher term, takes a fresh second
sweep, and requires the same leader ID and term in both sweeps with no higher
term observed. A leader read or proposal that needs a leader therefore costs
two status sweeps across the replica set per attempt. A cached leader is not
used.

`status()` reports expected and alive replica counts, quorum size
`len(node_ids) // 2 + 1`, the selected leader, and `quorum_available`. Quorum
is considered available only when a leader exists, at least a majority of
replicas returned successful status payloads, and the leader's own status
reports `quorum_confirmed` true. The facade trusts that leader-reported flag.
The aggregate also reports each replica's status and the leader's applied
index (or the maximum observed index when there is no leader).

A proposal uses up to three attempts. Each attempt confirms a leader and
then posts the command to the leader's `/propose` endpoint. A 200 object is
returned as the result. A 503 whose detail reason is
`raft: command not committed` returns no result immediately, which the API
turns into a 503 without retrying; transport and other failures consume
another attempt immediately. If no leader can be confirmed, `NoLeaderError`
is raised; exhausting attempts also raises `NoLeaderError("raft: leader
unavailable")`. There is no client-side quorum precheck and no extra
idempotency key beyond the command's own `msg_id`.

Leader read calls use up to three attempts as well, checking `status()` and
requiring both a leader and quorum before each call. They map facade methods
to `/state` with `include_log`, `/accounts`, `/keys` with optional
`user_id`, and `/sync` with cursor, limit, snapshot flag, wait timeout, and
user ID. Availability and conflict queries fetch a snapshot through the
leader and run the FSM query methods in the API process. Facade sync
validates a non-negative cursor and a limit of 1–1,000. The facade sync method
and the internal replica sync route accept an explicit wait timeout between 0
and 2.0 seconds; the facade caps the requested value at
`min(wait_timeout, max(0, client_timeout - 0.25))` before the leader call. The
replica applies the wait only when `include_snapshot` is false, so snapshot
reads return immediately. The public `/v1/sync` route has no caller-supplied
wait timeout: when `include_snapshot=false` it always requests the fixed
two-second wait. Non-200 leader reads eventually become a 503; transport
errors are retried without delay.

### 🔌 5.4 Internal replica API

Each replica exposes a FastAPI application whose lifespan starts and stops
the `ReplicaRuntime`. Only `GET /health` is unauthenticated; it returns
`{status: "ok", replica_id: ...}`. Every other route requires
`X-SDCAL-Internal-Token`. Missing or blank credentials return 401; a wrong or
unconfigured token returns 403, with constant-time comparison on UTF-8 bytes.
The token comes from `SDCAL_INTERNAL_TOKEN`, or from the cluster
configuration's token file when the process uses a configuration file.
Without a token, replica startup fails unless `SDCAL_INTERNAL_DEV_MODE` is
explicitly enabled; an explicitly supplied token takes precedence over the
development flag.

The internal routes are:

- `GET /status`, `GET /metrics`, and `POST /metrics/reset` for diagnostics.
- `POST /message` for Raft RPCs. It accepts an octet-stream body decoded by the
  consensus codec; codec errors return 400 and encoding errors return 500.
- `POST /propose` for a command dictionary. A non-leader returns 409 with the
  known leader ID; an uncommitted proposal returns 503.
- `POST /snapshot`, `GET /state` with optional `include_log`, `GET /accounts`,
  `GET /keys` with optional `user_id`, and `GET /sync` with `since`, `limit`,
  `user_id`, `include_snapshot`, and `wait_timeout`.

The replica HTTP body limit defaults to 8 MiB and is overridden by
`SDCAL_REPLICA_MAX_REQUEST_BYTES`; it uses the same streaming middleware as the
public API. This limit also bounds snapshot installation requests because
snapshot bytes are embedded in JSON. API-to-replica and replica-to-replica
TLS is supplied by the process when configured: the server TLS context
requires a client certificate (`CERT_REQUIRED`) and the client context
verifies the peer CA and hostname. With configuration files, replica
certificate and key paths are required. The replica CLI accepts the same
configuration, identity, peer, data-directory, bind, timing, and snapshot
flags as the configuration model; without a configuration file it reads the
corresponding `SDCAL_REPLICA_*` environment variables. It acquires the sidecar
database lock before constructing the replica, exits with status 2 on
configuration or lock errors, runs uvicorn with a five-second graceful
shutdown window, and releases the lock after closing the runtime.

### 🔌 5.5 In-process development coordinator

`Coordinator` (the public name for `CoordinatorState`) owns one
`CalendarFSM` and a `threading.Condition`. `apply` serializes calls under the
condition, invokes the FSM, converts `KeyError`, `TypeError`, and `ValueError`
to a 422 result with the exception text, and converts any other exception to
a 422 result naming only the exception class. It never raises from `apply`,
notifies waiters when the applied index advances, and leaves rejected
commands out of the mutation path in the same way as the FSM wrapper.
Snapshots, key queries, accounts, device keys, availability, conflicts, and
sync delegate to the FSM. `sync_wait` enforces a timeout up to two seconds, a
limit of 1–1,000, and a non-negative cursor, waiting only while no snapshot
is requested and the applied index has not advanced past the cursor.

Local status identifies the service as `sd-calendario`, the middleware as
`local`, and reports coordinator liveness, applied index, and event count.
The coordinator has no persistence, replication, network protocol, or
cross-process locking. Its state starts empty and disappears when the process
exits.

### 🔌 5.6 Browser application

The web client is a single-page React and Vite application. `App` switches
between the authentication screen and the calendar application keyed by user
and has no client-side router. The calendar application holds the session,
view and selected date, events, shares, invitations, custom calendars, the
outbox, sync cursor and history, attendance and counters, availability, theme,
and API status. The deployment and group identifiers used by the UI are
currently hardcoded to `local` and `grupo-core`.

API requests use a build-time base list from `VITE_API_BASES` or the default
`/api/1`, `/api/2`, `/api/3`. Each request has an eight-second timeout. On a
network exception or an HTTP status of 500 or above, the helper tries the next
base and, after a success, remembers that base as the active one. If every
base answers with a server error, the last response is returned so the caller
can surface its detail; if every base fails at the transport level, the
helper throws. Client errors below 500 do not fail over. The Vite development
and preview servers proxy `/api/1`–`/api/3` to ports 8081–8083 and `/v1` and
`/health` to port 8081.

Session state lives in `localStorage`. On startup the app validates the token
and clears user-local data and the session on 401/403 or user mismatch, while
retaining the local projection on transient failures. Calendar data, UI
preferences, sync cursor, outbox, and custom calendar definitions are stored
under user-scoped or fixed local-storage keys. Custom calendars are local
metadata with their own visibility and optional sharing; deleting a custom
calendar that was previously shared sends an empty share command to revoke
it.

Device keys are lazily generated per user with `@noble/ed25519`, stored in a
local-storage map, and identified as `did:<user>:<first 12 hex of the public
key>`. The private key is stored as hex in local storage without application
encryption. Before the first command for a token and key ID is sent, the
client registers the public key through `POST /v1/keys`; a repeated sync
retries registration when needed. Commands are signed over canonical JSON of
all envelope fields except `signature`, producing a hex signature. The
canonical helper recursively sorts object keys and rejects non-finite
numbers. ULID-like message IDs combine a timestamp prefix with random data.

The browser outbox is stored in `localStorage`. Each item contains the
envelope, state, attempt count, error, and update time. States are `PENDING`,
`SENT`, `STALE`, `409 Conflict`, `503 Retry`, and `Rejected`. Enqueueing
deduplicates by `msg_id`; completed `SENT` entries are trimmed to the newest
200, while unresolved items are not capped and retries have no backoff or
attempt limit. The sync cursor is stored under a key containing the deployment
and user IDs and advances monotonically.

Synchronization runs at startup and every three seconds; the browser's
`online` event only triggers the status refresh. A guard prevents overlapping
sync runs. It first drains items for the current user whose state is `PENDING`
or `503 Retry`, in insertion order. A response with code 200 marks the item
`SENT`; a 409 with a stale-sequence reason marks it `STALE` and other 409
responses become `409 Conflict`; a 5xx or transport failure marks it `503
Retry`, increments attempts, and blocks later items for the same event UID
while allowing other events to proceed; other errors become `Rejected`. The
client then pages `/v1/sync` with snapshots disabled in pages of 100 for
up to 100 pages, checking that the cursor never regresses, and finally reads
one page with a snapshot at the resulting cursor. It replaces the local
event, attendance, counter, share, and invitation projection from the
snapshot, then reapplies unresolved local `REQUEST` and `CANCEL` operations,
`REPLY` attendance values, and pending `SHARE_CALENDAR` share changes.
`calendar_invitations` comes directly from the snapshot; pending
`RESPOND_CALENDAR_SHARE` decisions are not overlaid. A stale item produces an
error message asking the user to refresh and reapply the edit.

A separate five-second timer polls both `GET /v1/status` and `GET /health`;
both must succeed to record API availability for the status indicator.
Availability for selected visible friends and the current date is fetched
after changes to the selected friends, token, date, user, or status index.
The projection layer filters events by personal/group/custom-calendar
visibility, applies invited-but-not-yet-accepted rules, converts declined
shared group events into masked freebusy blocks, and merges calendar share
permissions using the permission hierarchy. The `localConflict` helper
compares overlapping event intervals against every passed personal event
without excluding the same UID; the calendar grid applies it to every
non-masked event, so a personal event present in the same list can trigger a
self-conflict highlight.

The main interface components are:

- `AuthScreen`: registration and login, field validation, and registration
  clearing of local data.
- `TopBar`: date navigation, view switching, search, online status, theme
  toggle, and logout.
- `Sidebar`: event creation, mini calendar, layer toggles, custom calendar
  management, friend availability selection, invitations, and the share,
  create, and delete dialogs.
- `CalendarGrid`: day, week, month, year, and agenda views with 15-minute
  positioning, click-to-create, drag-to-select with a small movement
  threshold, conflict highlighting, and masked availability rendering.
- `EventModal`: personal and group event forms, participant search and
  validation, confirmation rules, quorum input, visibility/availability
  controls, and submit handling.
- `EventDetailModal`: attendance actions, counter-proposals, reanchor and
  decline-counter actions, close/reopen poll, edit, and cancel actions.
- `DistributedInspector`: outbox states, recent sync history, and signing key
  identifiers.

The organizer-facing flows enqueue signed commands and update the local
projection optimistically. Personal events are `CONFIRMED` immediately; group
updates that change time or participants reopen a poll. Event edits advance
the event sequence, replies reuse the current sequence, and share commands
use sequence 1. The sync loop reconciles the optimistic state with the next
server snapshot.

### 🔌 5.7 Python offline client

`client/outbox.py` provides an offline-first command queue and synchronization
inbox in SQLite. Its `Outbox` constructor takes a database path, an optional
32-byte encryption key, and an optional key file. Without an explicit key it
uses the key from the environment, generates a temporary key for an in-memory
database, or loads/creates `outbox.db.key` beside the database. The key must
be exactly 32 bytes. The database has three tables:

- `outbox(msg_id, uid, sequence, payload, state, attempts, last_error)`, where
  payload and error are encrypted text and `last_error` is added by a
  migration when absent.
- `sync_state(key, value)` for the calendar cursor and snapshot applied index.
- `remote_events(uid, event, attendance)`, with event and attendance JSON
  encrypted as text.

The encryption helper uses purpose-specific associated data labels
(`outbox-payload`, `outbox-error`, `outbox-event`, `outbox-attendance`) and
accepts legacy plaintext rows when reading. Payloads and error details are
encoded as compact sorted JSON. The caller supplies the transport and Bearer
token; credentials are not stored in the database.

`enqueue` requires the command keys used by the protocol (`deployment_id`,
`group_id`, `msg_id`, `type`, `uid`, `sender_id`, `key_id`, `sequence`,
`seen_sequence`, `client_sent_at`, and `payload`), a non-empty `msg_id` and
`uid`, and a non-boolean `sequence >= 1`. Re-enqueueing the same `msg_id` with
the same payload is a no-op; reusing it with a different payload raises
`ValueError`. `pending` returns stored commands in insertion order.

`send_pending(callback)` invokes a callback that accepts a command dictionary
and returns a response dictionary. Before each call it increments the
attempt count and commits. A response code of 200 marks the row `SENT`; 409
parks it as `CONFLICT` with the response stored as encrypted error detail
(including stale-sequence responses); 400, 403, 404, 410, and 422 park it as
`REJECTED`; other codes and callback exceptions propagate after the attempt
increment while leaving the row `PENDING`. A non-200 code also raises
`OutboxDeliveryError` carrying the `msg_id` and response, which stops the
current delivery pass. There is no retry limit, backoff, or automatic
resolution method for parked rows. `conflicts()` and `rejected()` return the
parked rows and decrypt their error details.

`reconcile(entries, next_cursor=None, snapshot=None)` writes one sync page in
a single transaction. It reads the current cursor, validates entry indexes as
positive non-boolean integers in increasing order, and computes a target
cursor from the entries or an explicit value. When no explicit cursor is
given and entries exist, indexes after the current cursor must be contiguous;
entries at or before the cursor are skipped for that check. If a snapshot is
supplied, it must be an object with a dictionary of events and a non-boolean
applied index at least as high as the target; that top-level shape and index
are validated before the transaction. The transaction upserts encrypted remote
events, replaces all remote events when a snapshot is present, validates
snapshot attendance and events inside the transaction (rolling back on
failure), and updates the calendar cursor and applied index together. The
`synced_snapshot()` reader returns decrypted events, attendance, and applied
index; server share and invitation metadata are not persisted in this SQLite
store. Each method commits independently, the connection does not enable WAL
or an explicit concurrency guard, and sent, rejected, and conflict rows are
retained.

### 🔌 5.8 Protocol envelope and canonical encoding

`pkg/protocol` defines the command envelope, canonical serialization, and
response codes used by the server API and FSM. The Python outbox and browser
client carry independent envelope definitions and canonicalization/signing
helpers rather than importing this package. An envelope has fields
`deployment_id`, `group_id`, `msg_id`, `type`, `uid`, `sender_id`, `key_id`,
`sequence`, `seen_sequence`, `client_sent_at`, `payload`, and optional
`signature`. `Envelope.from_dict` requires every field except `key_id`
(default empty) and `signature`, and requires `sequence` and `seen_sequence`
to be non-boolean integers between 0 and `2**63 - 1`; it performs no
validation of `type`. `Envelope.validate()` enforces the command type list in
section 4.2.

`Envelope.validate` checks non-empty trimmed identifiers for deployment,
group, message, event, and sender; validates the command type; requires a
non-empty key ID for commands other than `EVALUATE`; and requires a
canonicalizable payload object. For a `REQUEST` with sequence 1, it requires
the event UID to start with `sender_id + ":"`. The envelope module also
defines the reserved `system` identity. It does not itself require a
signature or forbid `EVALUATE`; the API and state machine enforce those
policy checks. Signing input is the canonical encoding of all fields except
`signature`; Ed25519 signatures are hex-encoded. `sign` refuses `EVALUATE`,
and `verify` returns false for missing or malformed signatures.
`message_hash` is the SHA-256 hex digest of the signing input.

Canonical serialization rejects floats and non-string object keys, recursively
sorts object keys, uses compact UTF-8 JSON with `ensure_ascii=False`, and
special-cases `bytes` values for the request path. ULID validation requires
26 characters, a first character no greater than `7`, and the Crockford
alphabet. Response codes are `200 OK`, `401 UNAUTHORIZED`, `403 FORBIDDEN`,
`409 CONFLICT`, `410 GONE`, `422 UNPROCESSABLE`, `429 TOO_MANY_REQUESTS`, and
`503 UNAVAILABLE`; only 200 is success, 503 and 429 are retryable, 410 is
discard, and 409 requires refresh.

## 🔐 6. Persistence, security, and identity

### 💾 6.1 Per-replica durable storage

Each replica owns a separate SQLite database containing persistent Raft
metadata, its log, and its latest snapshot. The connection enables WAL
journaling, `synchronous=FULL`, and `secure_delete=ON`, uses a row factory and
a reentrant lock for access, and creates its parent directory when needed.
Writes are transactionally persisted, and log commands and snapshots are
encrypted using AES-256-GCM with context-bound additional authenticated data.
The 32-byte encryption key is loaded from configured key material or a
replica-specific key file alongside the database; backups must preserve the
matching key because loss or corruption of that key makes encrypted records
unreadable. The schema has three tables:

- `meta(key, value)` holds compact sorted JSON metadata values, including
  current term, vote, snapshot index, and snapshot term.
- `log(idx, term, command)` stores the log position and term in plaintext and
  the encrypted command payload.
- `snapshot(id CHECK(id=1), last_included_index, last_included_term, data)`
  stores one snapshot row with encrypted bytes and its position metadata.

The encryption key is resolved from an explicit constructor argument, then
the environment (`SDCAL_DATA_ENCRYPTION_KEY` or
`SDCAL_DATA_ENCRYPTION_KEY_FILE`), then a key file defaulting to
`<database>.key`. Key files are created with mode 0600 and loaded as 32-byte
keys; 64-hex and base64url forms are accepted. A log command is stored as
encrypted text under the associated-data label `raft-log-command`, and a
snapshot blob is encrypted under `raft-snapshot`. The binary format is
`SDCE1` followed by a 12-byte random nonce and AES-256-GCM ciphertext with
authentication tag; text columns use an `enc:v1:` prefix over unpadded
base64url binary data. Legacy unprefixed text and legacy unencrypted snapshot
blobs are accepted on read. Metadata fields, log indexes, and log terms remain
plaintext, and the associated-data labels are per category rather than per
row or index.

`save_meta` writes metadata fields atomically in one transaction. `save_log`
accepts either a replacement or a suffix truncation, not both: it deletes the
requested prefix/suffix and upserts the provided entries in one transaction,
encrypting all commands before the transaction starts. `save_snapshot` upserts
the singleton snapshot, updates snapshot metadata, and deletes log rows at or
below the snapshot index in one transaction. Loading decrypts commands and
snapshot data and rejects unauthenticated or malformed encrypted values.
There is no key rotation command or automatic re-encryption.

A sidecar lock file at `<data-dir>/<id>.db.lock` prevents two writers from
opening the same replica data. The lock uses a non-blocking exclusive file
lock on POSIX or a one-byte lock on Windows, requires mode 0600, and raises a
database-lock error if it cannot be acquired or the platform is unsupported.
The replica CLI acquires it before building the runtime and holds it for the
process lifetime. Losing the lock or bypassing it risks two processes
diverging the same log and snapshot tables.

API containers do not hold calendar state. Replica-local diagnostic metrics
are in memory and disappear at process restart; they are not a durable,
centralized monitoring system.

### 🔐 6.2 Credentials and service authentication

The token signer uses a secret of at least 32 UTF-8 bytes and issues a token
formed from base64url-encoded JSON claims (`sub`, `exp`) followed by a
base64url HMAC-SHA256 signature, separated by a dot. Tokens expire after 30
days by default; verification checks the HMAC in constant time and rejects
missing claims or expired tokens. This is a compact custom token format, not
a standard JWT: there is no issuer, audience, key ID, revocation list, or
clock-skew allowance, and rotating the secret invalidates all existing signed
tokens. The configured API-token registry is a fallback mechanism that maps
user IDs to one or more static token strings of at least 32 characters,
stores only SHA-256 digests, rejects the same token mapped to different
users, and compares all digests with constant-time comparison.

Password records use a 16-byte random salt and a 32-byte derived key. The
primary KDF is scrypt with `N=16384`, `r=8`, `p=1`, a 64 MiB memory limit, and
32-byte output. Verification also accepts legacy PBKDF2-SHA256 records with
310,000 iterations. Passwords must be 8–256 characters. Malformed records fail
verification rather than raising, and a dummy scrypt verification runs for
unknown accounts to reduce the timing difference on login. User IDs are
normalized by stripping and lowercasing and must match the account regex used
by the state machine; `system` is reserved.

Device public keys are replicated through the state machine, not kept in the
API process. A key ID is bound to a user by its `did:<user>:<12hex>` format
and checked against the public key suffix on registration; signature
verification and enforcement are described in section 5.2.

Configured deployments use mutual TLS between APIs and replicas and between
replicas, in addition to the internal shared token described in section 5.4.
Certificate generation
creates an ECDSA P-256 project CA with a 3,650-day lifetime and leaf
certificates valid for 365 days, marked for both server and client
authentication, with SAN entries derived from each advertised hostname or IP.
CA and leaf keys are written with mode 0600 and certificates with mode 0644;
`gen-certs --force` replaces existing outputs. Server TLS contexts require
TLS 1.2 or later and a client certificate, while client contexts verify the
peer CA and hostname and optionally present a client certificate.

Command signing authenticates command integrity; it is not end-to-end
encryption. Event content is readable by the server so that it can apply
authorization, availability, and conflict rules.

### 🔐 6.3 Data protection boundaries

Encrypted storage protects log commands and snapshots at rest, but the
database still exposes metadata, log positions, and terms in plaintext to a
reader with database access. Compromise of the 32-byte data key exposes all
encrypted commands and snapshots for that replica; backups must copy the key
with the database, and a restored database without its key cannot be
recovered. Because the associated-data labels are fixed categories rather
than row-specific, ciphertext integrity is tied to the category and key, not
to the log index or term columns. Database connections and the sidecar lock
provide single-writer protection within the deployment model; file-system
permissions and host access control remain the operator's responsibility.

The browser stores session tokens, device private keys, calendar data, and
outbox contents in local storage without application-level encryption. The
Python outbox encrypts its queued commands and remote event cache with its own
key file, which must be protected alongside the database; it deliberately
does not persist the caller's Bearer token. The API's request bodies are
bounded (64 KiB by default), the replica's internal bodies are bounded (8 MiB
by default), and non-loopback plain HTTP listeners are refused unless the
deployment explicitly opts in. The reference Docker deployment opts in for
its published API ports and does not terminate TLS in the images themselves,
so transport security for that topology depends on the surrounding network or
a TLS-terminating proxy.

## 🛠️ 7. Configuration, certificates, and operations

### 🛠️ 7.1 Cluster configuration and placement

The configuration model defines replica settings (identity, peer URLs, data
directory, bind host/port, timing values, profile, secret paths, and TLS
paths), API specifications (identity, bind, advertise URL, optional TLS
paths), and the cluster wrapper. Defaults when a field is omitted are data
directory `data/raft`, bind `127.0.0.1`, replica port `8090`, tick `0.05`,
election timeout `0.5`–`1.5`, heartbeat `0.05`, and snapshot threshold
`1000`. A replica's database path is `<data-dir>/<id>.db` and its lock path is
`<data-dir>/<id>.db.lock`. Profiles `local`, `lan`, and `wan` supply the
timing sets in section 3.1 and validate the relationships described there.

A cluster YAML file must be a mapping with known top-level and entry fields.
It must name a profile, define exactly five replicas with IDs `n0` through
`n4`, and define exactly three APIs. Replica IDs and API IDs must be unique,
advertise URLs must be unique across both tiers, logical hosts must be
non-empty without whitespace, and bind values must be valid `host:port`
addresses including bracketed IPv6. Advertise URLs must be HTTP or HTTPS URLs
with a hostname and no credentials, path, query, or fragment; trailing slashes
are stripped. Relative paths are resolved relative to the directory
containing the YAML file and stored as absolute paths. Replicas require TLS
certificate and key paths; API TLS paths are optional but must be supplied as
a pair. The cluster requires paths for the CA material, internal token file,
auth secret file, and API tokens file.

Placement validation is profile-dependent. Any non-`local` profile requires
one replica per distinct logical host and the three APIs on three distinct
hosts; the `local` profile allows co-location. A host holding more than two
replicas triggers a warning because losing that host can lose quorum.
`sdcalctl validate` extends structural validation with file checks: the CA
certificate, internal token and auth secret files of at least 32 characters
each, API-token JSON mapping user IDs to non-empty token strings of at least
32 characters, replica certificate and key files, certificate validity
windows, and certificate SANs matching each advertised host. API certificate
and key files are validated when configured. It does not verify that a private
key matches its certificate or that a leaf chains to the configured CA.

Standalone replica startup accepts `--replica-id`/`--id`, `--peers`,
`--data-dir`, `--host`, `--port`, `--tick-interval`,
`--election-timeout-low`, `--election-timeout-high`, `--heartbeat-interval`,
`--snapshot-threshold`, and the corresponding `SDCAL_REPLICA_*` environment
variables. A standalone replica uses the `local` profile defaults because
the profile field is carried by the cluster configuration. With `--config`,
the replica ID is required and all identity, peer, timing, secret, and TLS
settings come from the YAML file.

### 🛠️ 7.2 Certificates and TLS contexts

`server/native/tls.py` generates the project CA and leaf certificates using
ECDSA P-256 and SHA-256. The CA has a path length constraint of zero and
key-cert-sign plus CRL-sign usage; leaves carry server and client
authentication usages. Leaf subjects use `CN=sdcal-<node_id>` and an
organization value; SANs are parsed from each advertised URL hostname,
including IP addresses. The CA key is written beside the CA certificate with
a `.key` suffix (for example `ca.crt` to `ca.key`). New key material is
written as PKCS#8 with mode 0600, certificates as mode 0644, and missing
parent directories are created. Generation refuses to overwrite existing
outputs unless forced. A helper can reissue one replica leaf under an
existing CA, while the CLI's `gen-certs` regenerates the CA and all leaves when
forced.

Server contexts enforce TLS 1.2 or later, require a client certificate and a
CA, and disable hostname checking on the server side because the certificate
SAN check is handled at issuance and deployment. Client contexts enforce TLS
1.2 or later, verify the peer against the CA, enable hostname checking, and
present a client certificate and key when configured. Public API TLS permits
an optional client CA and does not verify public clients; API-to-replica
clients use the configured client TLS context. The deployment manual describes
the file permissions, secret rotation, and restart order for certificate
changes.

### 🛠️ 7.3 Cluster control commands

`sdcalctl` provides the following subcommands. It exits with status 1 on
configuration, control, or filesystem errors.

- `validate --config`: performs the structural, placement, secret-file, TLS
  file, validity-window, and SAN checks described in section 7.1.
- `up --config --host --runtime docker|native [--dry-run]`: starts only the
  replicas placed on the named host. Docker runs the `*-replica` image with
  host networking, no Docker healthcheck, a container name
  `sdcal-replica-<id>`, read-only configuration/secret/certificate mounts, a
  writable data directory, and an automatic restart policy. Native starts
  `python -m server.cmd.sdcal_replica` with logs under
  `.sdcalctl/logs/<id>.log` and a pid file under `.sdcalctl/pids/<id>.pid`.
  `up` returns without waiting for health.
- `down --config --host --runtime docker|native [--dry-run]`: removes Docker
  containers or sends SIGTERM to native PIDs and waits up to 15 seconds. A dry
  run prints the planned actions without removing containers or signalling
  processes. It does not manage API processes.
- `status --config`: queries every replica's advertise URL through the
  cluster facade, using the internal token and a replica certificate when
  configured, and prints aggregate leader, term, applied index, alive and
  expected replica counts, quorum availability, and per-replica role, term,
  applied index, and commit index.
- `rolling-restart --config --host --runtime docker|native [--dry-run]`:
  refuses to remove an alive replica when that would drop below quorum,
  restarts non-leaders before the leader, and polls for the target and quorum
  to return. Docker uses `docker restart`; native terminates and respawns the
  process.
- `gen-certs --config [--force]`: generates the project CA and leaf
  certificates as described in section 7.2.
- `load-balancer --config --format haproxy|caddy`: renders a load-balancer
  configuration from the API binds and advertise URLs; HAProxy is the
  default.
- `probe --config [--samples N] [--timeout S]`: measures TCP connect latency
  round-robin across replicas and reports p50, p99, minimum, and maximum,
  with a suggested profile (`local` when p50 is at most 1 ms, `lan` when p99
  is at most 10 ms, otherwise `wan`). Percentiles use ceiling rank.
- `render --config --id --format systemd|docker-run|native-command`: renders
  a systemd unit, a Docker run command, or a native shell command for one
  replica. The systemd unit uses the repository root as its working directory.

Backup, restore, and certificate rotation are documented procedures rather
than control-plane commands. The runbook describes taking a snapshot through
the authenticated `POST /snapshot` route, copying the SQLite database with an
online backup and preserving the matching key, verifying integrity and the
snapshot row, stopping the replica, replacing the database and key, clearing
WAL/SHM files, and restarting to catch up. Leaf renewal calls the certificate
helper with overwrite enabled and then uses `rolling-restart`. Full CA
rotation stops APIs and replicas, runs `gen-certs --force`, validates,
restarts replicas, and restarts APIs. There is no cross-signed CA migration,
dynamic Raft membership command, token rotation command, or automated
full-cluster restore.

### 🛠️ 7.4 Deployment scripts and container images

`deploy/up-native.sh` is the reference local Docker launcher. It requires
`SDCAL_AUTH_SECRET` with at least 32 characters, generates an ephemeral
`SDCAL_INTERNAL_TOKEN` when none is supplied, and creates or reuses a
persistent 32-byte data-encryption key under `SDCAL_SECRETS_DIR` (default
`deploy/.secrets`) with restricted permissions. The generated internal token
is not persisted, so rerunning without supplying the same token changes the
value used by the APIs and replicas. The script enforces at least three
replicas and at least one API for the reference topology, builds the native
replica and API images unless `SDCAL_SKIP_BUILD=1`, uses the offline wheelhouse
when present, creates the `sdcal` network if needed, removes stale named
containers, and starts `sdcal-replica-N` containers with per-replica volumes
and a read-only key-file mount. It waits for replica health and then starts
`sdcal-api-N` containers on host ports 8081–8083, passing the peer map,
internal token, API tokens, auth secret, and rate-limit settings; APIs use
plain HTTP and set `SDCAL_ALLOW_INSECURE_HTTP=1`. A failed partial launch is
cleaned up. Replica port 8090 is not published to the host.

`deploy/stop.sh` removes exact API and replica containers while preserving
volumes and the network. `deploy/down.sh` removes the containers, the
per-replica volumes, and the network, destroying data. `deploy/test-cluster.sh`
starts the reference deployment and invokes `verify_cluster.py`; if API tokens
are not supplied, it reads them from the `sdcal-api-1` container environment.
`deploy/demo.sh` requires an auth secret, `SDCAL_DEMO_TOKEN`, and API tokens,
verifies that the demo token belongs to `alice`, posts a command through one
API and a deduplicated retry through another, checks status through the third,
and removes the deployment on exit; because it calls `down.sh`, it deletes
volumes and data.

Both container images use `python:3.12-slim`, copy `pkg`, `server`, and
`client`, optionally install offline wheels, install FastAPI, uvicorn,
cryptography, and PyYAML, and define a healthcheck against `/health`. The API
image runs `sdcald --runtime=native --host=0.0.0.0 --port=8080`; the replica
image runs `sdcal_replica` on port 8090 with data under `/app/data/raft`.
Neither image configures TLS, creates a non-root user, or uses a container
read-only root filesystem. The reference script publishes the API ports over
plain HTTP with `SDCAL_ALLOW_INSECURE_HTTP=1` and passes secrets through
container environment variables as well as secret files. That topology is
intended for the local reference workflow; deployments on shared or untrusted
hosts need the TLS termination, proxy, and host-hardening procedures in the
deployment manual and runbook.

## 🛡️ 8. Observability and diagnostics

Each replica exposes diagnostic endpoints on its internal API. `GET /status`
returns role, term, leader, log and commit positions, snapshot positions,
quorum confirmation, and the node identity through the runtime status
projection. `GET /metrics` returns in-memory summaries with count, p50, p99,
and maximum for tick duration, tick lock wait, tick lock hold, RPC lock wait,
and heartbeat gap, plus current term, leader, role, term-change count,
leader-change count, and transport error count. The runtime adds the replica
ID. Percentiles use nearest-rank selection, samples are stored in unbounded
lists, and `POST /metrics/reset` clears samples and change counters while
retaining the current term/leader/role observation baseline. A restart loses
metrics. The metrics are local and are not aggregated by the API tier.

Application logging uses a UTC formatter with ISO-style timestamps and the
format `%(asctime)s %(levelname)s %(name)s %(message)s`, lazily attaching one
stream handler to the `sdcal` logger. Replica and consensus code log tick or
request failures; the public API and startup path rely mostly on uvicorn
logging. There are no request logs, correlation IDs, structured JSON logs,
tracing hooks, or a centralized log pipeline in the repository.

Service health is split across three endpoints. API `GET /health` is a
liveness check that always returns 200 when the process serves requests.
`GET /ready` validates authentication configuration and, in cluster mode,
requires a leader and quorum, returning 503 `cluster_not_ready` with
leader/alive/quorum details otherwise. Replica `GET /health` is likewise a
liveness check and exposes only the replica ID. The aggregate `GET /v1/status`
is diagnostic: it may answer while quorum is unavailable and is not used as
the readiness gate for commands or state reads.

## 🛡️ 9. Fault model and guarantees

| Condition | Expected behavior |
| --- | --- |
| One or two replicas unavailable | Remaining majority can elect/retain a leader, commit writes, and serve reads after recent quorum confirmation. |
| Leader process or host fails while three replicas remain | Remaining members elect a higher-term leader; the API facade discovers it and clients can retry. |
| Leader is isolated from a majority | It cannot commit new commands and is not accepted for quorum-confirmed reads; the majority can elect a replacement. |
| Three or more replicas unavailable | No quorum: readiness and leader-backed operations fail rather than claiming success. |
| Replica restarts with its database | Restores persisted term, vote, snapshot, and log, then catches up with the current leader. |
| Replica restarts empty with the same identity | It must be reinitialized through the supported deployment procedure and caught up by log replication or snapshot installation. |
| One or two API processes unavailable | Other stateless APIs continue to serve; clients can fail over to another API. |
| API process unavailable | No consensus state is lost; requests require another API endpoint. |
| Client disconnects after sending a command | A retry with the same message ID is deduplicated if the first attempt committed. |

The implementation does not claim Byzantine fault tolerance. It cannot
provide availability without a majority, recover data after simultaneous loss
or corruption of a majority, or recover encrypted storage without its key. A
single physical host remains a single point of physical failure even if its
processes are assigned separate logical host labels.

## 🛡️ 10. Recorded failure experiment

The repository includes sanitized results for the `two-host-loss` scenario in
[`evidence/two-host-loss-lan.json`](evidence/two-host-loss-lan.json) and
[`evidence/two-host-loss-wan.json`](evidence/two-host-loss-wan.json). The
`deploy/validate_multihost.py` harness runs five replica processes in network
namespaces, one per logical host, with a bridge and virtual Ethernet links. It
uses `tc netem` to emulate latency, jitter, and loss; disables the leader's
logical host and a second host; proposes a command with three members left;
then restores the hosts and checks state convergence, history deduplication,
and one leader per term.

| Observation | LAN profile | WAN profile |
| --- | ---: | ---: |
| Logical hosts lost | `host-d` and `host-a` | `host-b` and `host-a` |
| Replicas lost | `n3` and `n0` | `n1` and `n0` |
| Initial leader/term | `n3`, term 1 | `n1`, term 1 |
| Replacement leader/term | `n4`, term 2 | `n3`, term 2 |
| Replicas remaining at failure | `n1`, `n2`, `n4` | `n2`, `n3`, `n4` |
| Applied index before/during failure | 1 / 2 | 1 / 2 |
| Leader-monitor sweeps/violations | 9 / 0 | 21 / 0 |
| Total duration recorded | 11.52 s | 23.397 s |
| Result | Passed | Passed |

Both runs record the pre-failure and during-failure commands in the final
state and exactly once in the sync history. The `lan` and `wan` labels denote
emulated profiles, not physical networks. All five logical hosts and replica
processes ran on one physical Linux host; therefore these results do not prove
survival of physical host failure, independent-machine behavior, or a broad
statistical reliability rate. The WAN run uses higher simulated delay and
loss and took longer, but still elected a replacement leader and committed
with a three-of-five quorum.

## 🛠️ 11. Design boundaries and ownership

- The five replica IDs are fixed membership in the cluster configuration.
  Placement validation, not automatic scheduling, enforces separation for
  LAN/WAN deployments.
- Operators own process supervision, host placement, secret distribution,
  encryption-key backups, TLS certificate lifecycle, and maintenance ordering.
  `sdcalctl` validates topology and provides lifecycle and status operations;
  it does not add dynamic Raft members.
- A follower backup or restore is distinct from full-cluster disaster
  recovery. Restoring multiple divergent replicas simultaneously is not
  covered by the two-host-loss evidence.
- Python is used across the server and operational tooling so one tested
  implementation covers the protocol, state machine, and cluster tooling.

Detailed commands and environment configuration belong to the
[deployment manual](../deploy/manual-deployment.md) and
[operations runbook](../deploy/operations-runbook.md). The chronological
engineering and acceptance record is in the
[migration log](MIGRATION_LOG.md).
