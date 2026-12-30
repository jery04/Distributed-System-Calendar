# 📌 Server Runtime

The `server/` package implements the calendar API, deterministic business
state machine, native Raft consensus runtime, command-line tools, and tests.
The replicated log is the durable source of truth; API processes are stateless
front ends.

## ⚙️ Responsibilities

- Authenticate users and requests, validate commands, and expose the public
  calendar API.
- Elect a leader, replicate ordered commands, commit entries by majority, and
  apply committed commands to an identical calendar state machine on each
  replica.
- Persist each replica's Raft metadata, encrypted log, and snapshots in its
  own SQLite database.
- Provide runtime configuration, HTTP transports, TLS/internal authentication,
  process management, readiness checks, and operational metrics.
- Verify API, business-rule, protocol, consensus, persistence, deployment, and
  failure behaviors through automated tests.

## 📂 Layout

```text
server/
|-- cmd/
|   |-- sdcald.py          Start a public API process
|   |-- sdcal_replica.py   Start one native replica process
|   `-- sdcalctl.py        Cluster administration CLI
|-- native/
|   |-- cluster.py         API-facing cluster client and leader discovery
|   |-- replica.py         Replica process runtime and internal HTTP routes
|   |-- config.py          Cluster configuration and validation
|   |-- transport.py       Native inter-replica HTTP transport
|   |-- tls.py             Certificate and TLS helpers
|   |-- auth.py            Internal request authentication
|   |-- profiles.py        Local, LAN, and WAN timeout profiles
|   |-- lock.py            Exclusive replica database lock
|   |-- metrics.py         Replica-local diagnostic metrics
|   `-- ctl.py             Host process and cluster operations
|-- core/
|   |-- api.py             Public FastAPI routes
|   |-- auth.py            Account and Bearer-token authentication
|   |-- fsm.py             Deterministic calendar state machine
|   |-- state.py           State and snapshot integration
|   |-- coordinator.py     In-process development coordinator
|   |-- raft_actor.py      Raft replica implementation
|   |-- raft_cluster.py    Shared cluster/state integration
|   |-- http_security.py   HTTP security policy
|   |-- ratelimit.py       Authentication rate limiting
|   |-- logging_config.py  Application logging
|   `-- consensus/
|       |-- node.py        Election, replication, commit, snapshots
|       |-- log.py         Raft log representation
|       |-- messages.py    Consensus message types
|       |-- codec.py       Versioned wire codec
|       |-- storage.py     SQLite persistence
|       |-- transport.py   Consensus transport contract
|       `-- clock.py       Injectable consensus clock
|-- tests/                 API, FSM, consensus, security, and integration tests
|-- __init__.py
`-- README.md
```

The `core/` package holds the runtime-independent calendar API, state machine,
authentication/security helpers, and Raft consensus library shared by the API
and native replica processes. The current production deployment uses the
native process runtime in `server/native/`; it does not require the Ray
framework.

## ▶️ Runtime shape

Each API connects to the configured five replicas through
`NativeRaftCluster`. The facade identifies a leader, requires a quorum
confirmation for reads, and forwards proposals. A replica's runtime serializes
consensus transitions, persists before applying, and serves authenticated
internal RPCs. The state machine handles calendar business rules only after
the corresponding log entry commits.

For consistency properties, known limits, and experiment evidence, see the
[distributed-system architecture](../docs/ARCHITECTURE_REPORT.md). For
installation and operator commands, see [`deploy/`](../deploy/README.md).

## 🧪 Development checks

Install the project's test extra and run the test suite from the repository
root:

```bash
python -m pip install -e ".[test]"
python -m pytest
```

The integration marker includes tests that start real native replica
processes; use the focused selectors documented in the deployment and
migration materials when a shorter feedback loop is needed.
