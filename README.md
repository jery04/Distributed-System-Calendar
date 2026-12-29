# Calendar - Distributed System

A shared calendar for organizing events, invitations, and availability.
The project synchronizes state across replicas, detects conflicts, and
allows multiple API instances to handle requests.

The backend uses FastAPI over a native HTTP Raft cluster. The web interface
uses React and Vite, and the reference deployment runs the services in Docker.

## Project structure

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

## Run on Linux / macOS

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

## Run on Windows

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
