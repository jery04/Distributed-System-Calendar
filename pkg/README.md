# 🔐 Shared Protocol and Security Package

The `pkg/` package contains code shared by the API, replicas, clients, and
tests. It defines the canonical command envelope and message codes, along with
cryptographic primitives used for signing and protecting persisted data.

## ⚙️ Responsibilities

- Define version-independent envelope fields and command/result codes.
- Canonicalize protocol values so signatures are computed over a stable
  representation.
- Provide reusable encryption and key-handling helpers for server storage and
  the Python offline outbox.
- Keep protocol and cryptographic behavior in one importable package rather
  than duplicating it across the API and consensus runtime.

## 📂 Layout

```text
pkg/
|-- __init__.py
|-- security.py            Encryption and key-management primitives
|-- protocol/
|   |-- __init__.py
|   |-- envelope.py        Command envelope validation and signing rules
|   |-- codes.py           Protocol command/result codes
|   `-- canonical.py       Canonical serialization helpers
`-- README.md              Package contract and module map
```

## 🔐 Protocol boundary

Calendar commands travel as typed envelopes carrying a message ID, sender,
event UID, sequence, and payload. The API validates the authenticated sender
and, when device keys are registered, verifies the Ed25519 signature before
proposing a command to Raft. Retries retain the same message ID and content;
an event update advances its sequence.

Storage encryption is separate from command signing. AES-GCM helpers protect
replica log and snapshot data at rest; they do not provide end-to-end
encryption of calendar payloads. Runtime key distribution and rotation are
deployment responsibilities documented in the
[operations runbook](../deploy/operations-runbook.md).

Tests for protocol validation and storage behavior live in
[`server/tests/`](../server/README.md).
