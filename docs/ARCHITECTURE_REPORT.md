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
| API cluster facade | `server/native/cluster.py` | Leader discovery, proposal forwarding, quorum checks, and replicated-state reads over pooled HTTP connections. |
| Replica runtime | `server/native/replica.py`, `server/cmd/sdcal_replica.py` | One process per replica; serializes consensus work, runs ticks, dispatches RPCs, and exposes authenticated internal endpoints. |
| Raft implementation | `server/core/consensus/` and `server/core/raft_actor.py` | Election, replication, commit, snapshots, recovery, and application callbacks. |
| Calendar state machine | `server/core/fsm.py`, `server/core/state.py` | Deterministic account, event, attendance, sharing, availability, and sync behavior. |
| Durable storage | `server/core/consensus/storage.py`, `pkg/security.py` | SQLite metadata, encrypted log entries, snapshots, and recovery. |
| Shared protocol | `pkg/protocol/` | Envelope validation, command codes, canonical serialization, and signature input. |
| Python client | `client/outbox.py` | Encrypted local queue, retries, conflict handling, and cursor-based reconciliation. |
| Web client | `ui/src/` | Calendar interface, browser-local projection and queue, command signing, API failover, and sync. |
| Cluster operations | `server/native/config.py`, `server/native/ctl.py`, `server/cmd/sdcalctl.py` | Configuration checks, strict placement, certificate generation, process lifecycle, and status. |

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

The named timeout profiles keep tick, heartbeat, transport, election, and
peer-cooldown timings consistent:

| Profile | Heartbeat | Transport timeout | Election range | Failed-peer cooldown |
| --- | ---: | ---: | ---: | ---: |
| `local` | 0.05 s | 0.1 s | 0.5–1.5 s | 0.5 s |
| `lan` | 0.10 s | 0.3 s | 1.5–3.0 s | 1.0 s |
| `wan` | 0.25 s | 1.0 s | 3.0–6.0 s | 2.0 s |

Profile validation rejects invalid timing relationships, including election
timeouts that are not safely greater than heartbeat and transport intervals.
These are configured timing values, not performance guarantees for arbitrary
networks.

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

## 📌 4. Calendar state machine and business behavior

### 📌 4.1 Deterministic application

`CalendarFSM` is applied in the same committed log order on each replica.
Applying an entry does not depend on an unrecorded local clock or randomness;
time-sensitive evaluation receives its timestamp as command data. Invalid
commands produce deterministic rejections rather than partial state changes.
Snapshots contain the state needed to resume the same future behavior.

The FSM owns accounts and device keys, events, attendance, alternate-time
proposals, calendar shares and invitations, availability updates, deduplication
records, and the bounded synchronization history. Its query projections
enforce visibility and sharing rules before exposing events.

### 🔌 4.2 Commands and event lifecycle

Commands are envelopes containing deployment and group IDs, `msg_id`, command
type, event UID, sequence, sender ID, device key ID, client timestamp, payload,
and signature. The command set includes:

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

Group meetings move through `PROPOSED`, `CONFIRMED`, `NOT_CONFIRMED`,
`EXPIRED`, and `CANCELLED`. The confirmation policy is selected when a meeting
is created (all, majority, quorum, or organizer); the state machine evaluates
the policy against recorded participant responses. A change to the meeting's
time or participant set can invalidate prior responses and require a new
decision round. Personal events are represented in the same replicated state
and use owner-editable visibility and availability fields.

### 🔌 4.3 Idempotency, sequencing, and sync

The state machine deduplicates commands by authenticated `(sender_id, msg_id)`.
A retry of the same command returns its recorded result rather than applying a
second mutation. A message ID must never be reused with different content.
Event sequences prevent an old offline edit from replacing newer event
state; stale-sequence conflicts require the client to refresh and issue a new
command with the correct sequence.

The sync API returns authorized command history after a cursor and can include
a snapshot of the caller's current projection. Private events and shared
calendar views are filtered or masked for each user. Paginated synchronization
advances the cursor only as entries are reconciled; the Python client stores
the entries and cursor in one SQLite transaction. The browser keeps its own
local projection and command queue, retries transient failures, and stops
later commands for an event when an earlier command is waiting, preserving
per-event sequence order.

### 🗓️ 4.4 Availability and sharing

Calendar shares are authorized individually per recipient:

- `freebusy` returns availability without event details;
- `details` permits viewing details allowed by the event's visibility; and
- `edit` permits changes allowed by the state machine's owner and share rules.

Share recipients remain pending until they submit an explicit response. Revoked
or filtered events are removed from the recipient's synchronized projection.
Owners can separately mark personal events private, public, busy, or free and
hide their availability. Group creation and event forms can query availability
to warn about scheduling conflicts; the authoritative request is still
validated by the server.

## 🔌 5. Client and API communication

### 🔌 5.1 Public API

The FastAPI service exposes account registration and login, Bearer validation,
command submission, state and synchronization reads, availability and
conflict queries, and user lookup/validation. Public requests use JSON and
Bearer authentication for calendar operations. Identity in a command must
match the authenticated principal; the API does not trust a client-supplied
sender ID.

The three API processes hold no durable calendar state. A browser can move to
another API after a connection failure or server-side error without changing
the authority for its data. A local development API mode may instead use the
in-process coordinator described above; that mode does not offer Raft
replication.

### 🔌 5.2 Internal API and replica transport

Each replica exposes internal status, proposal, state, account/key snapshot,
sync, snapshot, metrics, and Raft-message routes. Internal requests require
`X-SDCAL-Internal-Token`; configured deployments use mutual TLS between
replicas and APIs and between replicas. Only the replica health check is
intended to be unauthenticated on the internal network.

The `NativeRaftCluster` facade pools HTTP connections, discovers the leader,
retries a failed leader proposal with rediscovery (up to its configured
attempt limit), and maps inability to confirm service to an API error. A
client-observed `503` during election is a retryable availability condition,
not proof that its command committed.

### 🔌 5.3 Browser and offline client queues

The web application signs envelopes using a browser device key and stores
pending operations and its local calendar projection in browser storage. Its
API helper rotates through `/api/1`–`/api/3`; automatic sync retries pending
commands and fetches incremental updates. A `401` or `403` invalidates the
session; transient errors do not, and the UI remains usable against its local
projection.

The Python `client/outbox.py` persists its queue in SQLite and encrypts
commands and error details at rest. The caller supplies the Bearer token when
sending; it is not stored with queued data. Transport failure leaves a
command pending, while conflicts and permanent rejections remain explicit
states for caller action.

## 🔐 6. Persistence and security

### 💾 6.1 Per-replica durable storage

Each replica owns a separate SQLite database containing persistent Raft
metadata, its log, and its latest snapshot. Storage enables WAL,
`synchronous=FULL`, and `secure_delete`; writes are transactionally persisted.
Log commands and snapshots are encrypted using AES-256-GCM with context-bound
additional authenticated data. The 32-byte encryption key is loaded from
configured key material or a replica-specific key file alongside the
database. Backups must preserve the matching key. Loss or corruption of that
key makes encrypted records unreadable.

API containers do not hold calendar state. Replica-local diagnostic metrics
are in memory and disappear at process restart; they are not a durable,
centralized monitoring system.

### 🔐 6.2 User and service authentication

- Account passwords are stored as salted scrypt hashes; a compatibility path
  supports legacy PBKDF2 hashes.
- User Bearer tokens are signed using the configured authentication secret,
  have an expiry, and are validated without storing plaintext session tokens.
- Registered device public keys are replicated in the state machine.
  Ed25519 signatures cover a canonical envelope representation; strict
  signature enforcement can be enabled by configuration.
- Internal API-to-replica requests require a shared internal token.
  Configured cluster transport uses the project's certificate authority and
  mutual TLS.
- HTTP hardening includes bounded request bodies, authentication rate
  limiting, secure token comparison, and refusing insecure non-loopback
  listeners unless development configuration explicitly permits them.

Command signing authenticates command integrity; it is not end-to-end
encryption. Event content is readable by the server so that it can apply
authorization, availability, and conflict rules.

## 🛡️ 7. Fault model and guarantees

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

The implementation does not claim Byzantine fault tolerance. It cannot provide
availability without a majority, recover data after simultaneous loss or
corruption of a majority, or recover encrypted storage without its key. A
single physical host remains a single point of physical failure even if its
processes are assigned separate logical host labels.

## 🛡️ 8. Recorded failure experiment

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
| --- | --- | --- |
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

## 🛠️ 9. Design boundaries and operational ownership

- The five replica IDs are a fixed membership in the current cluster
  configuration. Placement validation, not automatic scheduling, enforces
  separation for LAN/WAN deployments.
- Operators own process supervision, host placement, secret distribution,
  encryption-key backups, TLS certificate lifecycle, and maintenance ordering.
  `sdcalctl` validates topology and provides lifecycle/status operations; it
  does not add dynamic Raft members.
- A follower backup or restore is distinct from a full-cluster disaster
  recovery. Restoring multiple divergent replicas simultaneously is not
  covered by the two-host-loss evidence.
- The architecture report makes no benchmark claim against another language
  or consensus implementation. Python was retained to keep one tested
  implementation of the protocol, FSM, and operational tooling.

Detailed commands and environment configuration belong to the
[deployment manual](../deploy/manual-deployment.md) and
[operations runbook](../deploy/operations-runbook.md). The chronological
engineering and acceptance record is in the
[migration log](MIGRATION_LOG.md).
