# 📌 Deploy SD Calendar

This guide covers running SD Calendar with Docker. The native deployment has
no Ray dependency: 5 Raft replica containers store the state and 3 stateless
API containers serve requests. The startup script prepares everything and waits
until the APIs are ready with a leader and quorum.

## 🧩 How it is organized

```text
Web interface (Vite, 5173)
  -> sdcal-api-1..3 (host ports 8081-8083, container port 8080)
       -> sdcal-replica-1..5 == Raft replicas n0..n4
          (HTTP over the internal Docker network, container port 8090)
```

- Network: `sdcal` (override with `SDCAL_NETWORK`).
- Replicas: `sdcal-replica-1..5` map to stable IDs `n0..n4`. Each container
  mounts one data volume, `sdcal-data-1..5`, at `/app/data`; its SQLite
  database is `/app/data/raft/n0.db`..`n4.db`, with a sidecar
  `n*.db.lock` enforcing a single writer.
- Replica port `8090` is internal only; it is never published on the host.
- APIs: `sdcal-api-1..3` publish `8081`, `8082`, `8083` and talk directly to
  all replicas. They hold no persistent state.
- Replicas communicate Raft messages over HTTP with a versioned, non-pickle
  codec and a synchronous transport.

## 🛡️ Failure model

| Failure | Behavior |
| --- | --- |
| 1 or 2 replicas down | Quorum remains 3/5 (or 4/5); writes and quorum-confirmed reads continue. If quorum cannot be confirmed, reads return 503 instead of serving stale data. Docker restarts failed containers (`restart: unless-stopped`) and the replica recovers from its SQLite file and catches up from the leader (log replication or snapshot install). |
| Two logical hosts down in `1-1-1-1-1` | Two replicas are lost (3/5 remain). If the leader is one of them, the remaining replicas elect a new leader in a higher term and continue committing writes; `two-host-loss` passed with the local harness using emulated `lan`/`wan` profiles (`tc netem`, see `docs/evidence/two-host-loss-lan.json` and `docs/evidence/two-host-loss-wan.json`). This models two logical hosts on one physical machine with a simulated network profile, not two physical machines or a physical LAN/WAN. |
| 3 or more replicas down | No quorum. `/ready` returns 503, writes are rejected, and reads are not served as valid (503). Already committed data remains on disk and service resumes once enough replicas return. |
| Leader down | The remaining replicas elect a new leader (election timeout 0.5–1.5 s). APIs discover the highest-term leader and retry proposals up to 3 times. |
| 1 or 2 APIs down | The remaining APIs keep serving; requests can be sent to any API. The web UI tries `/api/1`, `/api/2` and `/api/3` (proxied by Vite dev/preview to ports 8081–8083 on the same origin) in order and sticks to the last healthy API, so losing any two API containers does not break UI sessions, outbox retries or reads. |
| Any two of the 8 containers | Covered by `deploy/caos-any-two.sh` (28 pairs): if both are replicas, 3/5 quorum remains; replica + API leaves 4/5 replicas and 2 APIs; two APIs leave 1 API and 5 replicas. |
| Lost follower that restarts empty | It rejoins with the same replica ID; the leader replicates missing entries or installs a snapshot. |
| Host or Docker daemon down | The whole single-host deployment is unavailable. There is no cross-host high availability. |

There is **no head/coordinator single point of failure**: the former Ray head
(and its GCS/dashboard ports `6379`/`8265`) no longer exists. The Raft leader
is an ordinary replica and is replaceable by election, and every API talks to
the replicas directly.

## 📋 Requirements

- Docker running.
- Bash, available through Git Bash or WSL on Windows.
- Python 3.10+ (with `python3`) and pip for the backend and tests.
- Python 3 to generate the authentication secret.
- Node.js and npm to run the web interface.
- Available host ports: `5173` and `8081`–`8083`.

Backend dependencies are `fastapi`, `uvicorn`, `cryptography` and `PyYAML`
(`pytest`, `httpx`, and `httpx2` for tests) from `pyproject.toml`. Ray is not required.

## 🚀 Start the deployment

Open Bash at the project root and run:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
./deploy/up-native.sh
```

To also configure static bearer tokens:

```bash
export SDCAL_API_TOKENS='{"alice":"<at-least-32-character-token>"}'
./deploy/up-native.sh
```

`SDCAL_AUTH_SECRET` is required and must be at least 32 characters. Store it
securely and reuse it after restarting if you want to keep existing sessions.
On Windows PowerShell, `.\start.ps1` stores the secret in `.env.local`
(excluded from Git), reuses the images when they exist and calls
`deploy/up-native.sh` through WSL.

What `up-native.sh` does:

1. Validates the secret and topology (`SDCAL_REPLICAS` >= 3, `SDCAL_APIS` >= 1).
2. Creates the Docker network if missing and removes stale containers with the
   expected names.
3. Generates `SDCAL_INTERNAL_TOKEN` for this run if it is not set.
4. Builds `sdcal-native:local-replica` and `sdcal-native:local-api` from
   `deploy/Dockerfile.replica` and `deploy/Dockerfile.api-native` unless
   `SDCAL_SKIP_BUILD=1`. If `deploy/wheelhouse/*.whl` exists, pip installs
   offline from it.
5. Starts the replicas with their volumes, waits for each container healthcheck
   (`/health` on port 8090), then starts the APIs and waits up to 90 s per API
   for `/ready` (leader and quorum available).

The first run may take a few minutes while Docker downloads dependencies and
builds the images. When it finishes, the APIs are available at
`http://localhost:8081`, `http://localhost:8082`, and
`http://localhost:8083`. `.\start.ps1 -Rebuild` forces a build from the current
source; `SDCAL_SKIP_BUILD=0` does the same from Bash.

## 🧩 Multi-host `cluster.yaml` (replicas and APIs)

The shared `cluster.yaml` format is the source of truth for a multi-host
placement. It names the timeout profile, secret/TLS files, exactly 5 replica
entries (`n0..n4`) and exactly 3 stateless API entries (`api-1..api-3`). Each
entry has a logical placement `host`, a `bind` listen address and an
independent `advertise_url`; relative paths resolve beside the YAML file.

The `host` values are logical placement labels. The validation and `two-host-loss`
evidence executed on this repository use local network namespaces and emulated
`lan`/`wan` profiles (`tc netem`) on one physical host, not separate physical
machines or a physical LAN/WAN; real multi-machine deployment requires
providing the hosts and network named in `cluster.yaml` externally.

Strict placement for `profile: lan` and `profile: wan`:

- **one replica per logical host** (`n0..n4` on five distinct `host` values),
  and
- **three APIs on three distinct logical hosts** (`api-1..api-3`).

`ClusterConfig.placement_violations()` enforces this and `sdcalctl validate`
rejects a `lan`/`wan` configuration that violates it with `CtlError`. The
historical `2-2-1` co-located placement from T17 is no longer accepted for
LAN/WAN; it remains only as recorded history. The `profile: local` development
profile still allows several components to share one host.

```bash
# 1) Create the secret files named by cluster.yaml first (auth_secret_file,
#    internal_token_file, api_tokens_file), each at least 32 characters, and
#    distribute cluster.yaml plus secrets to the hosts.

# 2) Generate the project CA and per-replica/API certificates once.
python3 -m server.cmd.sdcalctl gen-certs --config cluster.yaml

# 3) Check files, counts and strict placement (fails on LAN/WAN violations).
python3 -m server.cmd.sdcalctl validate --config cluster.yaml

# 4) Start only the replicas placed on one host (docker default, or native).
python3 -m server.cmd.sdcalctl up --config cluster.yaml --host host-a
python3 -m server.cmd.sdcalctl up --config cluster.yaml --host host-a --runtime native

# 5) Serve one stateless API entry from the same file (repeat API 1..3 on their hosts).
python3 -m server.cmd.sdcald --config cluster.yaml --api-id api-1
```

An API process started with `--config` takes its bind host/port from its
`apis[]` entry, talks to all 5 replica `advertise_url` values, and reads the
auth/secret and TLS files named by the YAML (no duplicate secret environment
variables are required). If replica URLs are `https://`, the API entry must
have both `tls_cert_file` and `tls_key_file`: they are its client certificate
to the replicas and its HTTPS server certificate for clients. `validate`
requires the secret files and certificates to exist, enforces strict placement
for `lan`/`wan`, and still emits warnings for risky non-production layouts;
`up` starts the host processes without waiting for health, and `sdcalctl
status` shows leader, term, applied index and every replica's view.

Reads and state-dependent lookups (`GET /v1/kv/{key}`, `/v1/availability`,
`/v1/conflicts`, `/v1/sync`, `POST /v1/users/validate`, `GET /v1/users/search`,
account checks during login, and user/key validations before writes) require a
leader with recently confirmed quorum. The cluster facade rejects the read
with `NoLeaderError("raft: leader has no confirmed quorum")` and the API
answers `503` when quorum cannot be confirmed, instead of serving a
potentially stale leader snapshot. `GET /v1/auth/me` only validates the Bearer
token, `GET /v1/status` returns the aggregated status (including
`quorum_available`) without requiring quorum, and `/ready` returns `503`
without quorum.

The client-side list of API URLs is the list of `apis[].advertise_url` values
in `cluster.yaml` (for example `https://api-a.example:8081`,
`https://api-b.example:8082`, `https://api-c.example:8083`). Clients may send
requests to any entry and retry another if one API is down. The web UI defaults
to same-origin `/api/1`, `/api/2` and `/api/3` bases; Vite's development and
preview proxies route them to `http://localhost:8081`, `8082` and `8083`, and
the client retries the next base on a network error or 5xx response. A static
UI deployment should provide equivalent `/api/1..3` same-origin proxies (or set
`VITE_API_BASES` to same-origin/CORS-enabled URLs) instead of configuring a
single API endpoint. If an external load balancer is desired,
`sdcalctl load-balancer --config cluster.yaml --format haproxy`
(or `--format caddy`) prints plain load-balancing plumbing over those API
URLs; it is optional plumbing, not part of consensus or replica failover.

For routine operations (add or replace a host, backup and restore from one
replica snapshot, rolling upgrade, certificate rotation, `/metrics` monitoring
and the T17 failure-model table), follow
[`operations-runbook.md`](operations-runbook.md).

## 🔐 HTTP endpoint authentication

Replica port `8090` is only reachable on the internal Docker network, but not
every endpoint on it requires a shared secret.

### 🔐 Replica HTTP endpoints

| Endpoint | Authentication |
| --- | --- |
| `GET /health` | Public on the internal network (no token); used only by container healthchecks. It exposes liveness and the replica id, not calendar data or Raft metadata. |
| `GET /status`, `GET /metrics`, `POST /metrics/reset`, `POST /message`, `POST /propose`, `POST /snapshot`, `GET /state`, `GET /accounts`, `GET /keys`, `GET /sync` | Require `X-SDCAL-Internal-Token` matching the trimmed `SDCAL_INTERNAL_TOKEN`. A missing token returns 401 and an incorrect token returns 403. `/message` carries the Raft RPCs, and `NativeTransport` sends the header on every replica call. `/keys` returns registered device public keys and accepts an optional `user_id` filter. |

`SDCAL_INTERNAL_TOKEN` is trimmed, and blank or whitespace-only values are
treated as unset. The replica refuses to start without a token unless
`SDCAL_INTERNAL_DEV_MODE=1` (or `true`/`yes`/`on`) is set explicitly; that
development mode disables the token check on protected replica endpoints and
must not be used in a deployment. `sdcalctl status` and the cluster facade
read `/status` with the token configured by `cluster.yaml`.

### 🔐 API HTTP endpoints

API containers publish ports `8081`–`8083`. Route authentication is separate
from the replica shared secret:

| Endpoint | Authentication |
| --- | --- |
| `GET /health`, `GET /ready`, `POST /v1/auth/register`, `POST /v1/auth/login` | Public (no bearer token). Register/login and `/ready` require `SDCAL_AUTH_SECRET`; register/login are rate-limited. `/ready` also requires a leader with quorum in cluster mode. |
| `GET /v1/auth/me`, `GET /v1/users/search`, `POST /v1/users/validate`, `POST /v1/keys`, `POST /v1/commands`, `POST /v1/command`, `GET /v1/status`, `GET /v1/kv/{key}`, `GET /v1/availability`, `GET /v1/conflicts`, `GET /v1/sync` | Require `Authorization: Bearer <token>` issued by login/register or configured through `SDCAL_API_TOKENS`. In cluster mode, state-dependent lookups that consult the leader (`GET /v1/kv/{key}`, `/v1/availability`, `/v1/conflicts`, `/v1/sync`, `GET /v1/users/search`, `POST /v1/users/validate`, and checks before writes) answer 503 when no confirmed-quorum leader exists; `GET /v1/auth/me` only validates the Bearer token and `GET /v1/status` returns aggregated status (including `quorum_available`) without requiring quorum. `POST /v1/keys` registers the authenticated user's Ed25519 device public key (`key_id` and hex `public_key`); once a user has a registered key, commands for that user must carry a valid signature from that key. `GET /docs`, `GET /redoc` and `GET /openapi.json` are disabled (404). |

### 🔌 Additional API hardening

- Every HTTP response includes `X-Content-Type-Options: nosniff`,
  `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`,
  `Cache-Control: no-store` and a restrictive `Permissions-Policy`;
  HTTPS responses also set HSTS.
- API request bodies are capped at 64 KiB by default
  (`SDCAL_MAX_REQUEST_BYTES`); replica request bodies are capped at 8 MiB
  (`SDCAL_REPLICA_MAX_REQUEST_BYTES`). Oversized requests receive HTTP 413
  `{"detail":{"reason":"request_too_large"}}`.
- Passwords for new accounts are hashed with scrypt; legacy PBKDF2 records
  still verify. Login timing is equalized for missing accounts.
- The authentication rate limiter keeps at most 10,000 active buckets and
  evicts the oldest bucket instead of clearing all counters.
- `sdcald` binds to `127.0.0.1` by default and refuses plain HTTP on a
  non-loopback address unless API TLS is configured or
  `SDCAL_ALLOW_INSECURE_HTTP=1` is set explicitly. The Docker reference
  deployment sets that opt-in because it serves plain HTTP on a private
  Docker network.
- Secrets named by `cluster.yaml` are loaded into the API process memory
  instead of being copied into `os.environ`.
- `SDCAL_REQUIRE_SIGNATURES=1` rejects unsigned commands even before the user
  has registered a device key.

## ⚙️ Environment variables

Deployment scripts:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SDCAL_AUTH_SECRET` | — (required, >= 32 chars) | Shared secret for signed user sessions and `/ready` in every mode. |
| `SDCAL_API_TOKENS` | empty | Optional JSON map `user -> token` or `user -> [tokens]`; each token >= 32 chars. Passed to APIs. |
| `SDCAL_INTERNAL_TOKEN` | generated per run | Shared secret (`X-SDCAL-Internal-Token`) for protected internal replica endpoints (including `/status`), passed to replicas and APIs. `/health` stays public. |
| `SDCAL_SECRETS_DIR` | `deploy/.secrets` | Host directory where `up-native.sh` stores the generated AES-256-GCM data key (`data-encryption.key`, mode `0600`). It is mounted read-only into every replica. Back it up out of band with the data volumes. |
| `SDCAL_REPLICAS` | `5` | Number of Raft replicas (and `sdcal-data-N` volumes); must be >= 3 for a quorum. |
| `SDCAL_APIS` | `3` | Number of API containers, published on `8081` .. `8080+SDCAL_APIS`. |
| `SDCAL_NETWORK` | `sdcal` | Docker network name. |
| `SDCAL_NATIVE_IMAGE` | `sdcal-native:local` | Image prefix; scripts use `-replica` and `-api` suffixes. |
| `SDCAL_SKIP_BUILD` | `0` | `1` reuses the existing native images. |
| `SDCAL_AUTH_RATE_LIMIT` | `30` | Register/login attempts per IP and window. |
| `SDCAL_AUTH_RATE_WINDOW_S` | `60` | Rate-limit window in seconds. |
| `SDCAL_DEMO_TOKEN` | — | Token for `alice` required by `deploy/demo.sh`. |

API process (`python -m server.cmd.sdcald`):

| Option / variable | Default | Meaning |
| --- | --- | --- |
| `--runtime native` | `native` | Only supported runtime; `ray` is rejected. |
| `SDCAL_RAFT_PEERS` / `--raft-peers` | — (required in cluster mode) | JSON map of replica ID to base URL, for example `{"n0":"http://sdcal-replica-1:8090",...}`. |
| `SDCAL_CLUSTER_CLIENT_TIMEOUT` | `3.0` s | HTTP client timeout used by the API-side cluster facade. |
| `SDCAL_INTERNAL_TOKEN` | — (required with authenticated replicas) | Sent as `X-SDCAL-Internal-Token` on protected internal calls. |
| `SDCAL_AUTH_SECRET` | — | Session signing secret (`/ready` requires it). |
| `SDCAL_API_TOKENS` | — | Static bearer tokens (JSON map user -> token/list). |
| `--no-ray`, `--embedded`, `--raft-replicas 0` | cluster mode | Local single-process coordinator without Raft, for development only. |
| `--host` / `--port` | `127.0.0.1` / `8080` | Bind address and port. The Docker reference deployment passes `--host=0.0.0.0` with `SDCAL_ALLOW_INSECURE_HTTP=1`. |
| `SDCAL_ALLOW_INSECURE_HTTP` | unset | Explicit opt-in (`1`/`true`/`yes`/`on`) for plain HTTP on a non-loopback bind; refused by default. |
| `SDCAL_MAX_REQUEST_BYTES` | `65536` | Maximum request body size accepted by the API. |
| `SDCAL_REQUIRE_SIGNATURES` | unset | `1`/`true`/`yes`/`on` requires a registered-key Ed25519 signature on every command, even before a user registers a key. |
| `SDCAL_AUTH_RATE_LIMIT` / `SDCAL_AUTH_RATE_WINDOW_S` | `30` / `60` | Auth rate limiting. |

Replica process (`python -m server.cmd.sdcal_replica`):

| Option / variable | Default | Meaning |
| --- | --- | --- |
| `--replica-id` / `SDCAL_REPLICA_ID` | — (required) | Stable ID `n<number>`; never derived from startup order. |
| `--peers` / `SDCAL_REPLICA_PEERS` | `{}` in code; required in deployment | JSON map replica ID -> base URL. The replica ignores its own entry. |
| `--data-dir` / `SDCAL_REPLICA_DATA_DIR` | `data/raft` (`/app/data/raft` in the image) | Directory holding `n*.db`, `n*.db.lock` and the default per-database encryption key `n*.db.key`. |
| `--host` / `SDCAL_REPLICA_HOST` | `127.0.0.1` | Listen address. The Docker image sets `0.0.0.0` because replicas communicate over the container network. |
| `--port` / `SDCAL_REPLICA_PORT` | `8090` | Listen port. |
| `--tick-interval` / `SDCAL_REPLICA_TICK_INTERVAL` | `0.05` s | Interval between Raft ticks. |
| `--election-timeout-low` / `SDCAL_REPLICA_ELECTION_TIMEOUT_LOW` | `0.5` s | Minimum election timeout. |
| `--election-timeout-high` / `SDCAL_REPLICA_ELECTION_TIMEOUT_HIGH` | `1.5` s | Maximum election timeout. |
| `--heartbeat-interval` / `SDCAL_REPLICA_HEARTBEAT_INTERVAL` | `0.05` s | Leader heartbeat interval. |
| `--snapshot-threshold` / `SDCAL_REPLICA_SNAPSHOT_THRESHOLD` | `1000` | Applied log entries between automatic snapshots. |
| `SDCAL_INTERNAL_TOKEN` | — | Shared secret required on protected replica endpoints (`/health` stays public); `/status` requires it. |
| `SDCAL_INTERNAL_DEV_MODE` | unset | `1`/`true`/`yes`/`on` explicitly allows protected replica endpoints without a token (development only). |
| `SDCAL_DATA_ENCRYPTION_KEY` | unset | Optional base64url or hex 256-bit AES-GCM key overriding the key file. Prefer `SDCAL_DATA_ENCRYPTION_KEY_FILE` so the key is not in the environment. |
| `SDCAL_DATA_ENCRYPTION_KEY_FILE` | unset | Optional path to a 32-byte key file (created atomically with mode `0600` if missing). When unset, each database uses `<db>.key` beside it. `up-native.sh` mounts a shared key read-only and sets this variable. |

Replica-to-replica transport (read by each replica process):

| Variable | Default | Meaning |
| --- | --- | --- |
| `SDCAL_RAFT_TRANSPORT_TIMEOUT` | `0.1` s | Per-RPC HTTP timeout between replicas. |
| `SDCAL_RAFT_TRANSPORT_FAILURE_THRESHOLD` | `2` | Consecutive failures before marking a peer down. |
| `SDCAL_RAFT_TRANSPORT_FAILURE_COOLDOWN` | `0.5` s | How long a failed peer is skipped. |
| `SDCAL_INTERNAL_TOKEN` | — | Sent as `X-SDCAL-Internal-Token` on replica RPCs (`/message`). |

## 🔒 Encryption at rest

- Raft SQLite log commands and snapshot blobs (`n*.db`) are encrypted with
  AES-256-GCM using random 96-bit nonces and context-specific AAD. The
  database enables `secure_delete`. Existing plaintext rows are still readable
  and are rewritten encrypted on the next write.
- The Python client outbox (`client/outbox.py`) encrypts command payloads,
  stored errors, remote events and attendance data using the same format.
- Key files are created atomically with mode `0600`; parent directories are
  kept readable only by the owner. The environment variables
  `SDCAL_DATA_ENCRYPTION_KEY` / `SDCAL_DATA_ENCRYPTION_KEY_FILE` can supply a
  cluster-wide key instead.
- Losing the key makes the encrypted database rows unrecoverable. Back up the
  key file with the database (for the Docker reference deployment, back up
  `deploy/.secrets/data-encryption.key`; for native per-replica databases,
  back up `data/raft/n*.db.key` alongside `n*.db`). There is no automatic key
  rotation; rotating the key requires a full restore or replica replay with
  the old key available.
- Event payloads are **not** end-to-end encrypted: the server must read them
  for calendar conflict checks, availability, sharing and the deterministic
  FSM.

## ⏱️ Timeouts and timings

| Setting | Value |
| --- | --- |
| Replicas / quorum | 5 / 3 |
| APIs | 3 (stateless) |
| Election timeout | 0.5–1.5 s |
| Heartbeat interval | 0.05 s |
| Replica tick interval | 0.05 s |
| Raft transport timeout | 0.1 s |
| Transport failure threshold / cooldown | 2 failures / 0.5 s |
| Cluster client timeout | 3.0 s |
| Propose attempts | 3 |
| Snapshot threshold | 1000 applied entries |
| Replica Docker healthcheck | every 5 s, timeout 3 s, start period 5 s, 12 retries |
| API Docker healthcheck | every 5 s, timeout 3 s, start period 10 s, 12 retries |
| `up-native.sh` waits | replica healthy up to 60 s each; API `/ready` up to 90 s each |

Election timeouts and the 0.1 s transport timeout are tuned together; avoid
raising latency beyond the transport timeout or elections may churn. All of
these values are configurable through the variables above.

## 🌐 Start the web interface

In another terminal, from the project root:

```bash
cd ui
npm install
npm run dev
```

Open `http://localhost:5173` in your browser.

## ✅ Check, test and stop

Check that the APIs respond:

```bash
curl http://localhost:8081/health
curl http://localhost:8081/ready
python3 deploy/verify_cluster.py
```

`verify_cluster.py` requires the native deployment and the API containers
(topology, `SDCAL_REPLICAS`/`SDCAL_APIS` are read from the environment with
defaults 5/3). It checks that the 8 containers are running on the network,
replica ports are internal, every API reports `middleware: "native"` with a
valid leader, 5 replicas and quorum, and that replicas and APIs communicate.
It rejects `SDCAL_RUNTIME` values other than `native`. It reads an API token
from the container environment, so `SDCAL_API_TOKENS` must be non-empty.

`deploy/test-cluster.sh` runs `deploy/up-native.sh` followed by
`deploy/verify_cluster.py`:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
export SDCAL_API_TOKENS='{"alice":"<at-least-32-character-token>"}'
export SDCAL_SKIP_BUILD=1
./deploy/test-cluster.sh
```

To stop the containers and keep the data:

```bash
./deploy/stop.sh
```

To also delete the containers, volumes and network (data loss):

```bash
./deploy/down.sh
```

⚠️ `deploy/down.sh` deletes `sdcal-data-1..5` (and the network). Do not run it
if you want to preserve the calendar data.

## 🧪 Run the tests

Install the project and test dependencies, then run the suite from the
repository root (no Ray needed):

```bash
python3 -m pip install -e ".[test]"
pytest
pytest server/tests/test_fsm.py -q          # single file example
```

Markers declared in `pyproject.toml`:

```bash
pytest -m integration          # multi-process native Raft suite (~3.5 min)
pytest -m "not integration"    # unit/API/deployment tests only
pytest -m "not slow"           # skip the 30 s quiet-window scenarios
```

The full suite includes the non-Ray multi-process integration scenarios
(election, replicated write, leader kill and re-election, follower kill and
rejoin, restart recovery from SQLite, snapshot install, dedupe, 30 s quiet
windows) plus API, deployment and chaos-script tests.

Local single-node development API (no Raft cluster):

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
python3 -m server.cmd.sdcald --no-ray --port 8081
```

In local mode `/v1/status` reports `middleware: "local"` and
`coordinator_alive: true`; as in cluster mode, `/ready` requires
`SDCAL_AUTH_SECRET` and `/health` does not.

## 💥 Run the chaos scripts

Both scripts start the reference deployment with `deploy/up-native.sh`, require
exactly 5 replicas and 3 APIs, and need `SDCAL_API_TOKENS` with an `alice`
token plus `SDCAL_AUTH_SECRET`:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
export SDCAL_API_TOKENS='{"alice":"<at-least-32-character-token>"}'
export SDCAL_SKIP_BUILD=1   # optional: reuse existing native images
./deploy/caos-nivel2.sh
./deploy/caos-any-two.sh
```

- `deploy/caos-nivel2.sh`: confirms command A, stops `sdcal-api-2`,
  `sdcal-api-3`, `sdcal-replica-4` and `sdcal-replica-5`, confirms command B
  with 3/5 replicas, verifies command A survived, restarts everything, checks
  all 5 replicas apply and that retrying command A on API 8082 is
  deduplicated.
- `deploy/caos-any-two.sh`: stops/starts every pair of the 8 containers
  (28 pairs), requiring recovery of readiness, expected replica count, one
  leader, auth/status/validate reads, personal event creation and edit, every
  group-event lifecycle command (create, counter, decline counter, reanchor,
  reply, close, reopen, cancel), busy update plus availability/conflicts reads,
  a deduplicated command retry and the authorized sync snapshot for each pair.

Operational notes:

- Both scripts write events through the API into the persistent volumes.
  `caos-any-two.sh` uses fixed date windows (starting 2030-01-01, one day per
  pair), so repeating it on volumes already used by a previous run can fail
  with HTTP 409 `organizer_schedule_conflict`. Run it against clean volumes
  when repeating it, or expect to reset the data first.
- `deploy/demo.sh` (requires `SDCAL_DEMO_TOKEN` for `alice`) demonstrates a
  command, a deduplicated retry through a second API and the status through a
  third API. Its cleanup trap runs `deploy/down.sh`, so it **deletes the
  containers and data volumes** on exit.
- `deploy/caos-nivel2.sh` and `deploy/caos-any-two.sh` leave the deployment
  running; stop it with `./deploy/stop.sh`.

## 🖥️ Windows wrappers

`.\start.ps1` stores the secret in `.env.local`, forwards `SDCAL_AUTH_SECRET`,
`SDCAL_SKIP_BUILD` and `SDCAL_NATIVE_IMAGE` through WSL and calls
`deploy/up-native.sh`. `.\stop.ps1` calls `deploy/stop.sh`. All containers and
volumes keep their native names; no Ray head or worker exists.

## 🚫 Known limitations

- The reference `deploy/up-native.sh` still runs all containers on one host;
  multi-host placement is defined by `cluster.yaml` and operated per host with
  `sdcalctl` (see the multi-host section above).
- The Ray ports (`6379`, `8265`) are no longer used or published.
- The calendar API, state machine, and consensus library live in `server/core`;
  the package contains no Ray dependency or runtime code.
- The offline-first UI defaults to same-origin `/api/1..3` bases for the three
  reference APIs and fails over between them automatically; `VITE_API_BASES`
  overrides the list at build time. A custom static host must proxy those
  prefixes to the APIs (or expose CORS-enabled API URLs) since the API itself
  does not enable cross-origin browser access. The client-side API URL list in
  `cluster.yaml` remains `apis[].advertise_url`.
