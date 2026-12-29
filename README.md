# 📌 Calendar - Distributed System

A shared calendar for organizing events, invitations, and availability.
The project synchronizes state across replicas, detects conflicts, and
allows multiple API instances to handle requests.

The backend uses FastAPI over a native HTTP Raft cluster. The web interface
uses React and Vite, and the reference deployment runs the services in Docker.

## 📂 Project structure

```text
Distributed-System-Calendar/
|-- client/   Client-side project code
|-- deploy/   Docker deployment scripts and images
|-- docs/     Architecture and deployment documentation
|-- pkg/      Shared protocol and security code
|-- server/   FastAPI and native Raft implementation
|-- ui/       React and Vite web interface
|-- README.md Project overview
|-- start.ps1 Windows startup script
|-- stop.ps1  Windows shutdown script
`-- reset.ps1 Windows reset script
```

## ⚙️ Run on Linux / macOS

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
./deploy/up-native.sh
```

In another terminal:

```bash
cd ui
npm install
npm run dev
```

Open <http://localhost:5173>.

To stop the containers while keeping their data:

```bash
./deploy/stop.sh
```

## ⚙️ Run on Windows

Open PowerShell at the repository root and run:

```powershell
.\start.ps1
```

To rebuild the containers from the current source:

```powershell
.\start.ps1 -Rebuild
```

To stop the containers without deleting their data:

```powershell
.\stop.ps1
```

To permanently erase the stored calendar data:

```powershell
.\reset.ps1
```

## 📚 More information

### 🗓️ Directory guides

- [`client/README.md`](client/README.md): Python offline outbox, retry,
  conflict handling, and incremental reconciliation.
- [`deploy/README.md`](deploy/README.md): deployment scripts, validation
  harnesses, and operator documentation.
- [`docs/README.md`](docs/README.md): document map and evidence scope.
- [`pkg/README.md`](pkg/README.md): shared command protocol and cryptographic
  primitives.
- [`server/README.md`](server/README.md): API, native Raft runtime, state
  machine, CLI, and test suite.
- [`ui/README.md`](ui/README.md): React application, browser synchronization,
  and local development.

### 🛠️ Product, architecture, and operations

- [`docs/UI_GUIDE.md`](docs/UI_GUIDE.md): user-facing interface guide with all
  screenshots from `ui/ui-screenshots/`.
- [`docs/ARCHITECTURE_REPORT.md`](docs/ARCHITECTURE_REPORT.md): distributed
  system design, consensus and replication, fault model, and the recorded
  two-host-loss experiment with its local network-emulation limits.
- [`docs/MIGRATION_LOG.md`](docs/MIGRATION_LOG.md): task-by-task migration
  history, verification, and acceptance record.
- [`deploy/manual-deployment.md`](deploy/manual-deployment.md): installation,
  environment variables, authentication, timeouts, testing, and known limits.
- [`deploy/operations-runbook.md`](deploy/operations-runbook.md): multi-host
  deployment operations, recovery, backups, certificate rotation, and
  monitoring.
- [`docs/evidence/two-host-loss-lan.json`](docs/evidence/two-host-loss-lan.json)
  and [`docs/evidence/two-host-loss-wan.json`](docs/evidence/two-host-loss-wan.json):
  sanitized results from locally emulated network profiles; these are not
  measurements from physical LAN/WAN hosts.
