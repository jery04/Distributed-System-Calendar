# 📆 Calendar · Distributed System (DS)

A shared calendar for organizing events, invitations, and availability. The
project keeps state synchronized across replicas, detects conflicts, and lets
multiple API instances handle requests.

The backend is FastAPI over a native HTTP Raft cluster (no Ray); the web
interface is React + Vite. The reference deployment runs the services in
Docker containers.

## 🧩 Project structure

```text
SD-Calendario/
├── deploy/   Docker scripts and images
├── server/   API and Raft consensus
├── ui/       React web interface
└── client/   Project client
```

## 🏗️ Architecture and resilience

The reference deployment starts **8 containers** on a single machine:

```text
Web interface (Vite, port 5173)
     │
  3 stateless APIs (8081-8083)
     │  HTTP + versioned Raft message codec
  5 native Raft replicas n0..n4 (port 8090, internal only)
```

- **5 Raft replicas**: `sdcal-replica-1..5` run `n0..n4`. Each stores its own
  SQLite database (`n*.db`) in `sdcal-data-1..5`, with an exclusive file lock
  to prevent two writers. Consensus requires a quorum of 3 out of 5, so it can
  tolerate the loss of up to **2 replicas**.
- **3 stateless APIs**: `sdcal-api-1..3` handle requests on `8081`–`8083` and
  talk directly to every replica over the internal Docker network. Any API can
  serve any request; the system can lose up to 2 APIs while one remains. The
  web UI proxies `/api/1..3` to the three APIs on the same origin and fails
  over automatically on connection errors or 5xx responses.
- **No coordinator/head node**: there is no equivalent to the former Ray head
  or its GCS/dashboard. The leader is one of the Raft replicas and another
  replica is elected if it fails. Docker restarts failed containers
  (`restart: unless-stopped` plus healthchecks).
- Replica ports (`8090`) are internal to the `sdcal` Docker network and are not
  published on the host.
- All containers in `deploy/up-native.sh` run on the same machine, so that
  reference script protects against container failures but not host failure.
  Multi-host placement uses the shared `cluster.yaml` plus `sdcalctl` and
  `sdcald --config cluster.yaml --api-id api-N`; the client-side API URL list
  is the `apis[].advertise_url` entries from that file.

See [`deploy/manual-deployment.md`](deploy/manual-deployment.md) for the full
topology, endpoint authentication, failure model, environment variables and
timeouts. Only replica `/health` is public on the internal network; `/status`
and all other replica endpoints require `X-SDCAL-Internal-Token` in deployment.

## 📋 Requirements

- Docker Engine and Docker CLI running.
- Git.
- Bash to run the `deploy/` scripts (Git Bash or WSL on Windows).
- PowerShell to use the simple start and stop commands on Windows.
- Node.js 18 or later and npm to run the web interface.
- Python 3.10 or later and pip to run the backend locally and the tests.
- Python 3 to generate an authentication secret.
- Internet access when building the images for the first time (unless wheels
  are available in `deploy/wheelhouse/`).
- Available ports: `5173` and `8081`–`8083`.

Backend dependencies (`fastapi`, `uvicorn`, `cryptography`, `PyYAML`; tests add
`pytest` and `httpx`) are declared in `pyproject.toml` and installed in the
Docker images. No Ray installation is needed anywhere.

## 🚀 Start the containers

On Windows, open PowerShell at the repository root and run:

```powershell
.\start.ps1
```

The script creates a local secret in `.env.local` (excluded from Git), reuses
the native images when present, and runs `deploy/up-native.sh`, which starts
5 replicas and 3 APIs. The first run may take a few minutes. To force rebuilding
from the current source:

```powershell
.\start.ps1 -Rebuild
```

To remove the containers without deleting their data:

```powershell
.\stop.ps1
```

Volumes are retained and reused when you run `.\start.ps1` again.

To permanently erase the calendar data stored in the Docker volumes:

```powershell
.\reset.ps1
```

Confirm by typing `BORRAR`. This removes the deployment containers, data
volumes, and Docker network; the next `.\start.ps1` starts with an empty
calendar. Browser storage is separate from Docker: after a successful new
registration, the UI also clears cached data for that same user on that
browser, including custom calendar layers and pending offline commands.

With Bash (Git Bash or WSL), or on Linux/macOS, start the backend with:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
./deploy/up-native.sh
```

Optional variables:

```bash
export SDCAL_API_TOKENS='{"alice":"<at-least-32-character-token>"}'
export SDCAL_SKIP_BUILD=1   # reuse already built images
./deploy/up-native.sh
```

In another terminal, start the web interface:

```bash
cd ui
npm install
npm run dev
```

Open **http://localhost:5173**. The Vite development proxy exposes the three
APIs as `/api/1`, `/api/2` and `/api/3` (mapped to `localhost:8081`–`8083`),
and the interface fails over between them if one or two APIs are down. The same
proxy is configured for `npm run preview`; for another static host, set
`VITE_API_BASES` to its same-origin/CORS-enabled API base URLs.

## ✅ Verify, test and stop

Once the backend is running, check that the API is ready:

```bash
curl http://localhost:8081/health
curl http://localhost:8081/ready
python3 deploy/verify_cluster.py
```

`./deploy/stop.sh` removes the containers while keeping the volumes and
network. `./deploy/down.sh` also deletes the volumes; use it only when you want
to remove the persisted data.

Run the test suite (including the multi-process native Raft suite) with:

```bash
python3 -m pip install -e ".[test]"
pytest
```

Run the chaos scripts against the Docker deployment with:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
export SDCAL_API_TOKENS='{"alice":"<at-least-32-character-token>"}'
export SDCAL_SKIP_BUILD=1   # reuse images if they are already built
./deploy/caos-nivel2.sh
./deploy/caos-any-two.sh
```

`caos-nivel2.sh` stops 2 APIs and 2 replicas, verifies that 3/5 replicas keep
confirming writes, and checks recovery and deduplication. `caos-any-two.sh`
tests all 28 pairs of the 8 containers, exercising auth reads, personal event
creation/edit, the full group lifecycle, busy updates, availability/conflicts
and sync for every pair. Both scripts write events to the persisted volumes;
`caos-any-two.sh` uses fixed date windows, so a second run on already populated
volumes can fail with an organizer conflict (409). Run it against clean volumes
when repeating it. Also note that `deploy/demo.sh` runs `deploy/down.sh` on exit
and therefore deletes the deployment volumes.

## 📚 More information

- [`deploy/manual-deployment.md`](deploy/manual-deployment.md): deployment,
  failure model, environment variables, timeouts, tests and chaos scripts.
- [`docs/ARCHITECTURE_REPORT.md`](docs/ARCHITECTURE_REPORT.md): architecture
  report without Ray, component sheets, end-to-end operation and the
  reproducible `two-host-loss` experiment (emulated LAN/WAN profile evidence
  in `docs/evidence/`).
- `RAY_REMOVAL_HANDOFF.md` (local planning note, ignored by Git): section 19
  documents the final native runtime after the Ray removal.
- [`docs/MIGRATION_LOG.md`](docs/MIGRATION_LOG.md): task-by-task migration log
  and acceptance results.
