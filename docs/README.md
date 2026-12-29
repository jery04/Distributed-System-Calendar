# 📚 Project Documentation

The `docs/` directory holds project-level technical documents and the
recorded, sanitized evidence used to describe distributed-system behavior.
It complements the implementation-focused guides in `deploy/` and the
per-directory READMEs.

## 📂 Layout

```text
docs/
|-- ARCHITECTURE_REPORT.md   Distributed-system design and evidence
|-- MIGRATION_LOG.md         Task history and acceptance record
|-- UI_GUIDE.md              Browser workflows and all UI screenshots
|-- evidence/
|   |-- two-host-loss-lan.json   Emulated LAN-profile experiment result
|   `-- two-host-loss-wan.json   Emulated WAN-profile experiment result
`-- README.md                Documentation map
```

## 🗂️ Document scope

- [Architecture report](ARCHITECTURE_REPORT.md) is the single
  system-architecture document: it covers the native Raft runtime, state
  machine, security model, failure guarantees, and reproducible experiment
  limits.
- [UI guide](UI_GUIDE.md) is exclusively about the browser product experience
  and embeds every screenshot stored in `ui/ui-screenshots/`.
- [Migration log](MIGRATION_LOG.md) preserves the chronological engineering
  record and acceptance results; it is not a second architecture guide.
- [Two-host-loss evidence](evidence/) contains sanitized JSON outputs for the
  local network-emulation runs referenced by the architecture report.

Deployment procedures remain in [`deploy/`](../deploy/README.md), where the
manual deployment guide and operations runbook are maintained.
