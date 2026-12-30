# ⚙️ Deployment and Operations

The `deploy/` directory contains the reference Docker deployment, container
images, validation harnesses, and operator scripts for SD Calendar's native
five-replica Raft cluster and stateless API tier.

## ⚙️ Responsibilities

- Build and start native replica and API containers without the retired Ray runtime.
- Stop the service while retaining its persistent data, or remove the
  deployment using the dedicated lifecycle scripts.
- Validate local and strict multi-host cluster topology before operation.
- Exercise failure scenarios, including replica and API loss.
- Provide operational instructions for deployment, maintenance, recovery,
  security, and failure handling.

## 📂 Layout

```text
deploy/
|-- Dockerfile.api-native   Native stateless API image
|-- Dockerfile.replica      Native Raft replica image
|-- up-native.sh            Build and start the reference cluster
|-- down.sh                 Stop and remove the reference deployment
|-- stop.sh                 Stop containers while preserving data
|-- test-cluster.sh         Cluster validation/test entry point
|-- demo.sh                 Demonstration launcher
|-- validate_local.py       Local native deployment validation
|-- validate_multihost.py   Isolated-host/network failure harness
|-- verify_cluster.py       Cluster response and readiness checks
|-- caos-any-two.sh         Pairwise component-failure scenarios
|-- caos-nivel2.sh          Higher-level chaos scenarios
|-- manual-deployment.md    Installation, configuration, and test guide
|-- operations-runbook.md   Multi-host operational procedures
`-- wheelhouse/             Optional offline Python wheels
```

The `wheelhouse/` directory is optional; the tracked placeholder is
`.gitkeep`. Runtime volumes, environment secrets, cluster YAML, and generated
certificates are deployment inputs and are not represented as checked-in
configuration.

## 🧭 Deployment boundaries

The Docker setup is a convenient single-host reference environment. Its
separate replica containers do not make the physical host highly available.
For a LAN/WAN configuration, strict validation requires five replicas on five
distinct logical hosts and three APIs on three distinct logical hosts. A
three-of-five quorum is required to commit writes and serve the cluster's
quorum-confirmed reads.

## 📖 Operator documentation

- [Manual deployment](manual-deployment.md) covers prerequisites, environment
  variables, startup, API access, testing, and known limits.
- [Operations runbook](operations-runbook.md) covers multi-host placement,
  backups, recovery, rolling restarts, certificate rotation, and monitoring.
- [Distributed-system architecture](../docs/ARCHITECTURE_REPORT.md) describes
  consensus, replication, guarantees, and the failure evidence.

Python deployment and validation scripts are exercised by the test suite under
`server/tests/`. Destructive actions, such as deleting persisted data, belong
to explicit lifecycle or recovery procedures; the normal stop operation
retains data.
