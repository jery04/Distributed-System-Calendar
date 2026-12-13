# 📆 Calendar · Distributed System (DS)

A shared calendar for organizing events, invitations, and availability. The
project keeps state synchronized across replicas, detects conflicts, and lets
multiple API instances handle requests.

The backend uses FastAPI and Ray; the web interface uses React and Vite. The
reference deployment runs the services in Docker containers.

## 🧩 Project structure

```text
SD-Calendario/
├── deploy/   Docker scripts and images
├── server/   API and Raft consensus
├── ui/       React web interface
└── client/   Project client
```

## 🏗️ Architecture and resilience

The deployment starts **9 containers** on a single machine:

```text
Web interface
     │
  3 APIs
     │
  Ray head
     │
  5 Raft workers
```

- **5 Raft replicas**: consensus requires a quorum of 3 out of 5, so it can
  tolerate the loss of up to **2 replicas**.
- **1 Ray head** coordinates the cluster, and **3 APIs** handle requests.
- All containers run on the same machine, so this is not high availability
  across servers. The Ray head remains a single point of failure.

## 📋 Requirements

- Docker Engine and Docker CLI running.
- Git.
- Bash to run the `deploy/` scripts (Git Bash or WSL on Windows).
- PowerShell to use the simple start and stop commands on Windows.
- Node.js 18 or later and npm to run the web interface.
- Python 3.10 or later and pip to run the backend locally.
- Ray 2.61.0 with client support (`ray[client]`) to run the backend locally.
  The version is pinned because Ray 2.61 enables token authentication by
  default.
- Python 3 to generate an authentication secret when using the Bash deployment
  script.
- Internet access when building the images for the first time.
- Available ports: `5173`, `6379`, `8265`, and `8081`–`8083`.

Backend dependencies, including Ray, are installed in the Docker images from
`pyproject.toml`. You do not need to install Ray locally for the recommended
deployment. To run the backend directly, install dependencies with
`python -m pip install -e .` and make sure Ray is available. Install the web
interface dependencies with npm as shown below.

## 🚀 Start the containers

On Windows, open PowerShell at the repository root and run:

```powershell
.\start.ps1
```

The script creates a local secret in `.env.local` (excluded from Git), builds
the images, and starts the coordinator, 5 workers, and 3 APIs. The first run
may take a few minutes. To remove the containers without deleting their data:

```powershell
.\stop.ps1
```

Volumes are retained and reused when you run `.\start.ps1` again. These
commands manage the 9 backend containers; start the web interface separately.
Existing images are reused automatically. To rebuild them after changing the
code, run `.\start.ps1 -Rebuild`.

In another terminal, start the web interface:

```bash
cd ui
npm install
npm run dev
```

Open **http://localhost:5173**. The interface connects to the API at
`http://localhost:8081` through the Vite development proxy.

## ✅ Verify and stop

Once the backend is running, check that the API is ready:

```bash
curl http://localhost:8081/ready
```

If you are using Bash (Git Bash or WSL), you can start the backend with:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
./deploy/up.sh
```

`./deploy/stop.sh` removes the containers while keeping the volumes and
network. `./deploy/down.sh` also deletes the volumes; use it only when you want
to remove the persisted data.

## 📚 More information

See [`deploy/manual-deployment.md`](deploy/manual-deployment.md) for a concise
deployment overview.
