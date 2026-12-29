# 📘 Migration log

## 📘 T0 — Baseline

Date: 2026-12-13
Branch: `main` at `be70bbd` (T0 commit `5f1a9ce`)

### ⚙️ Environment

- System Python: 3.13.3.
- The host has no `pip`, no `venv`/`ensurepip`. Node is available (`node v22.24.0`, `npm 10.9.9`).
- Docker client 29.10.2 is installed, but the current user cannot access `/var/run/docker.sock` (`permission denied`).
- Created an isolated environment with `python3 -m venv --without-pip`, bootstrapped `pip` with `get-pip.py`, then installed the project and test dependencies:

```bash
python3 -m venv --without-pip /tmp/opencode/sdcal-venv-nopip
/tmp/opencode/sdcal-venv-nopip/bin/python get-pip.py
/tmp/opencode/sdcal-venv-nopip/bin/python -m pip install -e ".[test]"
```

Installed versions:

| Package | Version |
|---|---|
| ray | 2.61.0 |
| fastapi | 0.168.0 |
| pytest | 9.2.0 |
| httpx | 0.29.0 |
| cryptography | 51.0.1 |
| uvicorn | 0.56.0 |

### 🧪 Test baseline

Command:

```bash
/tmp/opencode/sdcal-venv-nopip/bin/python -m pytest -q -rs --junitxml=/tmp/opencode/sdcal-baseline.xml
```

Result: **exit 0 — 279 passed, 0 failed, 0 errors, 0 skipped, 75.641 s** (JUnit XML totals). The console output showed one `StarletteDeprecationWarning` about `httpx`; it did not affect the result.

Ray integration tests were installed and all ran (no skips):

| Test file | Tests |
|---|---:|
| `test_ray_cluster.py` | 1 |
| `test_ray_monitor.py` | 3 |
| `test_ray_placement.py` | 2 |
| `test_ray_raft.py` | 7 |
| `test_ray_supervisor.py` | 6 |
| `test_ray_ticker.py` | 7 |

Full per-file counts: `test_api` 22, `test_api_raft` 28, `test_auth` 2, `test_dedupe` 1, `test_envelope` 26, `test_fsm` 61, `test_outbox` 10, `test_raft_clock` 2, `test_raft_level2` 4, `test_raft_log` 12, `test_raft_network` 5, `test_raft_node` 13, `test_raft_placement` 15, `test_raft_pre_vote` 8, `test_raft_replication` 9, `test_raft_snapshots` 11, `test_raft_startup` 8, `test_raft_storage` 12, `test_sdcald` 1, `test_state` 3.

### ⚙️ Deployment baseline

Deferred to **T0b** below: at T0 the Docker client was installed but the current
user could not access the Docker daemon:

```text
permission denied while trying to connect to the Docker API at unix:///var/run/docker.sock
```

The user was not in the `docker` group, so `./deploy/up.sh`,
`./deploy/verify_cluster.py`, `./deploy/caos-nivel2.sh` and
`./deploy/caos-any-two.sh` were **not run** at T0.

### 📘 Changes

- Added `docs/MIGRATION_LOG.md`.
- Added `/RAY_REMOVAL_HANDOFF.md` to `.gitignore` (local planning document).

No source code was changed in T0.

---

## ⚙️ T0b — Deployment baseline (Docker)

Date: 2026-12-13
Branch: `main`, after the T0 commit.

T0's acceptance is "baseline numbers recorded; no code changes". T0b is a
**separate** commit for the deployment baseline, because the reference
deployment turned out to be broken and needed a fix before it could be
measured.

### 📌 Access

- The user added `alex` to the `docker` group. `docker info` reports
  `29.10.2 | Ubuntu 25.04`, no `sudo`.
- Docker Hub is unreachable from this network: `docker pull python:3.12-slim`
  fails with `403 Forbidden` on the manifest HEAD request, `docker login` as
  `alexby9511` does not help, and `https://auth.docker.io/token` answers
  `RBAC: access denied`. The mirrors `public.ecr.aws`, `mirror.gcr.io` and
  several third-party mirrors also failed on the blob download.
- `ghcr.io` works, so the base image came from
  `ghcr.io/astral-sh/uv:python3.12-bookworm-slim` (Debian bookworm, Python
  3.12.12) tagged locally as `python:3.12-slim`, which is what the three
  Dockerfiles request. This is a host/network workaround, not a repository
  change; on a host with Docker Hub access the build pulls the official image.

### 🛡️ Bug found: Ray 2.61 enables token authentication by default

`./deploy/up.sh` failed on the first real run. The head exited with:

```text
PANIC scripts.py:1081 -- Token authentication is enabled but no authentication token was found.
```

and every API failed with:

```text
ray.exceptions.AuthenticationError: Token authentication is enabled on this client,
but it has no token or the cluster has token authentication disabled.
```

No test detected this: the `test_ray_*` suites call `ray.init()` **in process**,
never the `ray://` client path that `sdcald --ray-address` uses.

Fix (T0b commit):

| File | Change |
|---|---|
| `deploy/ray-head.sh` | `export RAY_AUTH_MODE=disabled` |
| `deploy/ray-worker.sh` | `export RAY_AUTH_MODE=disabled` |
| `deploy/up.sh` | `-e RAY_AUTH_MODE=disabled` on the API containers |
| `deploy/verify_cluster.py` | `docker exec -e RAY_AUTH_MODE=disabled` for `ray status`; `docker exec` does not inherit the entrypoint environment |
| `pyproject.toml` | `ray[client]>=2.60.0` → `ray[client]==2.61.0` |
| `deploy/Dockerfile{,.api,.worker}` | repeat the `ray[client]==2.61.0` pin, so a divergence fails the build instead of silently changing the default |

Every site carries a `Temporal: se elimina junto con Ray en T10` comment.

### 📌 Port exposure

`up.sh` published the head ports on every interface:

```text
-p 6379:6379 -p 8265:8265
```

With `RAY_AUTH_MODE=disabled` the Ray dashboard on `8265` executes arbitrary
code in the cluster and the GCS port `6379` admits any client, so both are now
bound to loopback:

```text
$ docker port ray-head
6379/tcp -> 127.0.0.1:6379
8265/tcp -> 127.0.0.1:8265
```

The API ports stay on all interfaces (`0.0.0.0:8081-8083`): they require a
bearer token. `verify_cluster.py` and the chaos scripts use `localhost`, so the
loopback binding does not affect them.

### 🧪 Verification results

All commands ran on this host with:

```bash
export SDCAL_AUTH_SECRET="<64 chars>"
export SDCAL_API_TOKENS='{"alice":"aaaa...","bob":"bbbb..."}'
export SDCAL_SKIP_BUILD=1
```

1. Image build — `docker build` of the three Dockerfiles: **exit 0**. Installed
   `ray-2.61.0-cp312` from PyPI inside the image (81.3 MB wheel).

2. `./deploy/up.sh` — **exit 0**. Nine containers on the `sdcal` network: 1
   head, 5 workers, 3 APIs. All three `/ready` endpoints returned
   `status: ready`; the first `docker run` failure is what exposed the auth bug.

3. `python3 deploy/verify_cluster.py` — **exit 0**, 6/6 checks:

```text
OK: 9 contenedores activos en la red sdcal
OK: Ray registra el head y los 5 workers
OK: API 8081, líder n0, 5 réplicas en nodos distintos y quórum disponible
OK: API 8082, líder n0, 5 réplicas en nodos distintos y quórum disponible
OK: API 8083, líder n0, 5 réplicas en nodos distintos y quórum disponible
OK: head, workers, réplicas Raft y APIs están comunicándose
```

Placement was `resource:sdcal-node-1..5`, one replica per worker, all five
`ray_node_id` distinct, `leader_id` identical in the three APIs.

4. `./deploy/caos-nivel2.sh` — **exit 0**, all 18 steps and all 12 assertions
   passed:

- 5 replicas, 1 leader, one placement per worker before the fault.
- Command A confirmed with HTTP 200 and `deduplicated: false`.
- Stopped `sdcal-api-2`, `sdcal-api-3`, `ray-worker-4`, `ray-worker-5`:
  exactly 3 replicas remained, still 1 leader, no split brain.
- Command B confirmed with HTTP 200 with 3/5 replicas (quorum 3).
- Command A still readable at `/v1/kv/alice:<msg>`, so the commit survived.
- Workers back: 5 replicas, 1 leader, `min(last_applied) = 2`, no split brain.
- APIs 2 and 3 healthy again.
- Retrying command A through API 8082 returned HTTP 200 and
  `deduplicated: true`.

5. Full suite with the pin in place:
   `/tmp/opencode/sdcal-venv/bin/python -m pytest -q -rs --junitxml=...`
   → **279 passed, 0 failed, 0 errors, 0 skipped, 87.904 s** (JUnit XML
   totals). Same counts as T0; slower only because six Ray containers were
   running on the same host. The virtualenv had to be recreated because
   `/tmp/opencode` was cleaned during the session.

### 🛡️ Incident after the chaos run

About 55 minutes after the deployment came up, `ray-worker-1` exited with
`137` (`SIGTERM`, then `SIGKILL` 10 s later), with `OOMKilled=false`. Its Ray
log shows the node draining on `SIGTERM`, and no chaos step was running at that
time. The host has 15 GB of RAM shared with six Ray containers, and
`systemd-oomd` is active, but the journal is not readable without `sudo`, so
**the cause is unverified**.

Two facts are worth keeping:

- While the worker was gone, `/v1/status` reported `alive_replicas: 4` with
  `quorum_available: true` and the cluster kept serving: the degradation is
  graceful, as designed.
- `docker start ray-worker-1` restored 5/5 replicas in 3 s, but the
  `sdcal-node-1` Ray resource took ~18 s to reappear. Running
  `verify_cluster.py` immediately after a worker restart fails with
  `Ray no registra el recurso sdcal-node-1`; re-running it after that delay
  passes.

### 📌 Not run

- `./deploy/caos-any-two.sh` (36 pairs / 9 containers): not part of T0 and not
  requested; it is the T9 comparison point.
- UI (`npm run dev` / `npm run build`): unchanged in T0b.

### 📘 Changes

Deployment and documentation only; no `server/`, `pkg/`, `client/` or `ui/`
code was touched:

- `deploy/ray-head.sh`, `deploy/ray-worker.sh`, `deploy/up.sh`,
  `deploy/verify_cluster.py`: `RAY_AUTH_MODE=disabled`.
- `deploy/up.sh`: head ports bound to `127.0.0.1`.
- `pyproject.toml` and the three Dockerfiles: Ray pinned to `2.61.0`.
- `README.md`: Ray requirement now `2.61.0` and the reason it is pinned.
- `RAY_REMOVAL_HANDOFF.md` (gitignored): §10 and §14 record the auth default,
  the ghcr base-image workaround and the loopback binding.

### 📌 Open issues

- The Ray head is still a single point of failure, and the deployment assumes
  the host can hold six Ray processes.
- Native runtime does not exist yet; T1 starts with transport injection.

---

## 🧩 T1 — Raft transport injection seam

Date: 2026-12-13
Branch: `main`, after T0b (`4462f68`)

### 📘 Changes

- Added an optional `transport` argument to `RaftReplica`. The parameter is
  appended after the existing constructor arguments, so the positional actor
  creation calls in `start_raft_cluster` and the supervisor remain unchanged.
- `RaftReplica` passes the injected transport to `RaftNode`. When no transport
  is supplied, it still creates `RayTransport(namespace=namespace,
  timeout=transport_timeout)` exactly as before.
- Added `ReplicaTransport`, a structural protocol for the synchronous
  `send(source, target, message)` transport interface.
- Added `server/tests/test_raft_actor.py`:
  - two replicas built with the same `InMemoryNetwork` elect a leader without
    starting Ray;
  - a replica built without an injected transport still uses `RayTransport`.

This is an injection seam only. Message encoding, transport failure handling,
timeouts, the Raft protocol, the public HTTP API and the SQLite schema are
unchanged.

### 🧪 Test-first sequence

Before the implementation, the new test file was run with:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_raft_actor.py -q -rs
```

It failed as intended: **1 failed, 1 passed**. The failure was
`TypeError: RaftReplica.__init__() got an unexpected keyword argument
'transport'`, proving that the injection seam did not exist yet.

After the implementation:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_raft_actor.py --junitxml=/tmp/opencode/sdcal-t1-specific.xml
```

→ **2 passed, 0 failed, 0 errors, 0 skipped, 0.17 s**.

The related Raft tests, including the Ray-backed Raft integration tests, were
also run:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_raft_*.py server/tests/test_ray_raft.py -q -rs
```

→ **108 passed, 0 failed, 0 errors, 0 skipped**.

### 🧪 Full-suite result

Command:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest -rs --junitxml=/tmp/opencode/sdcal-t1.xml
```

Result: **exit 0 — 281 passed, 0 failed, 0 errors, 0 skipped, 72.26 s** (JUnit
XML totals). This is the T0b baseline of 279 tests plus the two new T1 tests.
All 26 Ray integration tests ran; none was skipped. The only warning was the
pre-existing `StarletteDeprecationWarning` about `httpx` in FastAPI's
`TestClient`.

### 🧪 Acceptance

- A `RaftReplica` can be built with an in-memory transport and communicates
  through it.
- Omitting the transport preserves the `RayTransport` default.
- The whole existing suite remains green with no skipped Ray tests.

### 📌 Open issues

- The native transport and wire codec are intentionally deferred to T2 and T4.
- No deployment or runtime-mode changes were made in T1.

---

## 🧩 T2 — Versioned Raft wire codec

Date: 2026-12-14
Branch: `main`, after T1 (`0a40031`)

### 📘 Changes

- Added `server/ray_app/consensus/codec.py` with `CODEC_VERSION = 1`,
  `encode(message) -> bytes`, `decode(data)` and `CodecError`.
- The wire format is deterministic JSON with a versioned envelope:

  ```json
  {"payload": {...}, "type": "PreVote", "version": 1}
  ```

- Supported types: `LogEntry`, `PreVote`, `PreVoteResponse`, `RequestVote`,
  `RequestVoteResponse`, `AppendEntries`, `AppendEntriesResponse`,
  `InstallSnapshot` and `InstallSnapshotResponse`.
- `LogEntry.command` is encoded and decoded as a JSON object.
- `InstallSnapshot.data` is encoded as standard padded base64 and decoded with
  strict validation.
- Decoding validates the version, message type, field types and base64 before
  constructing the frozen dataclasses. Unknown versions and message types raise
  `CodecError`.
- The codec uses `json.dumps`/`json.loads` with sorted keys and ASCII escaping.
  It never imports or uses `pickle`.
- Exported `CODEC_VERSION`, `CodecError`, `encode` and `decode` from
  `server/ray_app/consensus/__init__.py`.

### 🧪 Test-first sequence

Before the implementation, the new test file was run with:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_raft_codec.py -rs
```

It failed as intended during collection with
`ModuleNotFoundError: No module named 'server.ray_app.consensus.codec'`, proving
that the codec did not exist yet.

After the implementation:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_raft_codec.py -rs
```

→ **23 passed, 0 failed, 0 errors, 0 skipped, 0.22 s**.

Coverage includes:

- round-trip of all nine message types;
- `InstallSnapshot` with empty, binary and 1 MiB payloads, including an
  assertion that the wire field is base64;
- empty and large JSON commands, including Unicode and nested data;
- empty and 512-entry `AppendEntries`;
- unknown versions `2`, `None`, `"1"` and `True`;
- unknown message types and invalid base64;
- rejection of non-JSON commands instead of falling back to pickle.

### 🧪 Related and full-suite results

The related Raft suite, including the Ray-backed Raft integration test, was run
with:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_raft_*.py server/tests/test_ray_raft.py --junitxml=/tmp/opencode/sdcal-t2-related.xml
```

→ **131 passed, 0 failed, 0 errors, 0 skipped, 9.08 s**.

Full suite:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest -rs --junitxml=/tmp/opencode/sdcal-t2-final.xml
```

→ **exit 0 — 304 passed, 0 failed, 0 errors, 0 skipped, 80.01 s** (JUnit XML
totals). This is the T2 baseline of 281 tests plus the 23 codec tests. All 26
`test_ray_*` integration tests ran; none was skipped. The only warning was the
pre-existing `StarletteDeprecationWarning` about `httpx`.

The server restart during this task wiped `/tmp/opencode`, so the virtualenv was
recreated with `pip install -e ".[test]"`. Ray remained pinned to **2.61.0**;
the loose FastAPI/uvicorn ranges resolved to 0.168.1 and 0.57.0 respectively,
and the full suite passed with those versions.

### 🧪 Acceptance

- Every type in `consensus/messages.py` has an explicit round-trip test.
- `LogEntry.command`, empty and large payloads, and `InstallSnapshot` bytes are
  preserved exactly.
- Unknown versions are rejected.
- No pickle is used.

### 📌 Open issues

- The codec is not wired into a transport yet; `NativeTransport` will use it in
  T4. Ray actors continue to pickle messages until T10, which is unchanged in
  T2.
- Commands are required to be JSON objects. Non-JSON command values are
  rejected rather than serialized with a fallback such as pickle.

---

## 📌 T3 — Native replica process

Date: 2026-12-14
Branch: `main`, after T2 (`422ec13`)

### 📘 Changes

- Added `server/cmd/sdcal_replica.py`, one process per replica:
  - stable replica ID from `--replica-id` or `SDCAL_REPLICA_ID`;
  - peer map from `--peers` or `SDCAL_REPLICA_PEERS` (JSON object);
  - data directory from `--data-dir` or `SDCAL_REPLICA_DATA_DIR`;
  - host/port from `--host`/`--port` or `SDCAL_REPLICA_HOST`/`SDCAL_REPLICA_PORT`;
  - tick interval from `--tick-interval` or `SDCAL_REPLICA_TICK_INTERVAL`,
    defaulting to 50 ms.
- Replica IDs are restricted to `n<number>`, so an ID cannot escape the data
  directory. The database remains `<data-dir>/n<number>.db`; the schema is the
  existing `meta`, `log` and `snapshot` schema owned by `SQLiteStorage`.
- Added `server/native/lock.py`. Before opening SQLite, the process takes a
  non-blocking exclusive `fcntl.flock` on the sidecar `n<number>.db.lock`. A
  second process using the same database exits with status 2 and
  `raft: database is already locked`.
- Added `server/native/replica.py`:
  - `ReplicaRuntime` owns a 50 ms tick thread and one `RLock` shared by tick,
    incoming RPCs and status reads, matching the serialization the Ray actor
    previously provided implicitly;
  - `PendingNativeTransport` is a temporary transport that rejects sends until
    T4 supplies `NativeTransport`;
  - `build_replica` constructs the existing `RaftReplica` with an injected
    transport, preserving the consensus core and storage;
  - `create_replica_app` exposes `GET /health`, `GET /status` and
    `POST /message`. `/message` accepts and returns the T2 codec bytes.
- Fixed `RaftReplica.status` to report `ray_node_id` only when Ray is actually
  initialized. Inside a Ray actor the behavior is unchanged; a native process
  with Ray installed but not initialized no longer raises.

### 🧪 Test-first sequence

Before the implementation:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_replica.py -rs
```

→ collection error: `ModuleNotFoundError: No module named 'server.native'`.

The first run after the implementation had **5 passed, 1 failed**. The process
did complete Uvicorn's graceful shutdown, but returned `-SIGTERM`: Uvicorn
0.57 deliberately re-raises the captured signal after closing the app. The test
was corrected to require either `0` or `-SIGTERM`, plus
`Application shutdown complete`, SQLite `integrity_check=ok` and a reacquirable
lock. This validates the actual clean-shutdown contract rather than weakening
it.

Final task-specific run:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_replica.py -rs
```

→ **7 passed, 0 failed, 0 errors, 0 skipped, 1.29 s**.

Coverage includes:

- environment and CLI configuration precedence;
- stable `n*.db` naming and rejection of path-traversal replica IDs;
- exclusive lock refusal and reacquisition after release;
- background tick execution and cleanup;
- `/message` round-trip through the versioned codec and rejection of invalid
  bodies;
- a real subprocess serving `/health` and `/status`, creating the expected
  schema, refusing a second writer on the same database, shutting down through
  Uvicorn's lifespan, preserving SQLite integrity and releasing the lock.

### 🧪 Related and full-suite results

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_replica.py server/tests/test_raft_*.py server/tests/test_ray_raft.py --junitxml=/tmp/opencode/sdcal-t3-related.xml
```

→ **138 passed, 0 failed, 0 errors, 0 skipped, 10.20 s**.

Full suite:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest -rs --junitxml=/tmp/opencode/sdcal-t3-final.xml
```

→ **exit 0 — 311 passed, 0 failed, 0 errors, 0 skipped, 74.66 s** (JUnit XML
totals). This is the T2 baseline of 304 tests plus the seven T3 tests. All 26
`test_ray_*` integration tests ran; none was skipped.

### 🧪 Acceptance

- The process starts, serves health/status, and shuts down through the app
  lifespan with a valid SQLite database.
- A second process on the same database refuses to start.
- The database keeps the `n*.db` name and the existing schema.
- Tick and RPC/status access are serialized by the same runtime lock.

### 📌 Open issues

- `PendingNativeTransport` is temporary; T4 replaces it with the synchronous
  native HTTP transport and its timeout/failure semantics.
- The peer map is parsed and passed to `RaftNode`, but addresses are not used
  until T4.
- Replica endpoints are intended for the internal Docker network; shared-secret
  authentication is still to be decided during deployment hardening.
- `fcntl` makes the native lock Unix-only. The Windows wrapper runs through
  WSL, so this matches the current deployment model.

---

## 🔌 T4 — Synchronous native transport

Date: 2026-12-14
Branch: `main`, after T3 (`bc6e23b`)

### 📘 Changes

- Added `server/native/transport.py` with `NativeTransport`, a synchronous
  `send(source, target, message)` implementation over HTTP.
- Messages are serialized with the T2 codec (`encode`/`decode`); no pickle and
  no Ray ObjectRef is involved. Snapshot `bytes` therefore use the codec's
  base64 wire representation.
- Each peer is addressed as `<peer-url>/message`. Peer URLs must be explicit
  `http://` or `https://` endpoints; invalid schemes, empty hosts, queries and
  fragments are rejected at startup.
- `urllib.request` is used with a `ProxyHandler({})` opener so `HTTP(S)_PROXY`
  cannot redirect internal Raft traffic.
- Failure semantics match `RayTransport`:
  - every failed send increments a per-target counter;
  - the second failure (`failure_threshold`) starts a `failure_cooldown` and
    resets the counter;
  - sends during cooldown raise
    `TransportError("raft: target <id> is marked as down")` without touching the
    network;
  - a successful reply clears the counter and the cooldown;
  - an unmapped peer is treated like Ray's missing actor: it raises
    `TransportError` and counts as a failure.
- `reset(target)` forgets the state for one peer.
- Timing policy is configurable through:
  - `SDCAL_RAFT_TRANSPORT_TIMEOUT` (default `0.1` s);
  - `SDCAL_RAFT_TRANSPORT_FAILURE_THRESHOLD` (default `2`);
  - `SDCAL_RAFT_TRANSPORT_FAILURE_COOLDOWN` (default `0.5` s).
- `build_replica` now creates `NativeTransport` from `ReplicaConfig.peers` and
  the environment. `PendingNativeTransport` was removed, and the T3 message
  test now uses an empty `NativeTransport`.

### 🧪 Test-first sequence

Before the implementation:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_transport.py -rs
```

→ collection error:
`ModuleNotFoundError: No module named 'server.native.transport'`.

After the implementation:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_transport.py -rs
```

→ **20 passed, 0 failed, 0 errors, 0 skipped, 3.26 s**.

The tests use a real `ThreadingHTTPServer` on localhost, not a mocked client.
Coverage includes:

- a successful `PreVote` request/response round trip;
- an `InstallSnapshot` carrying all 256 byte values, proving binary payloads
  survive the HTTP and codec path;
- connection refused;
- a peer that sleeps longer than the configured timeout, with an elapsed-time
  assertion;
- HTTP 500 responses;
- exactly two failures followed by a silent cooldown, then recovery after the
  cooldown;
- success clearing a previous failure count;
- an unmapped peer counting as a failure;
- environment overrides and rejection of zero/NaN/negative policy values;
- rejection of peer URLs without an explicit HTTP(S) scheme or host;
- `reset(target)`;
- `build_replica` wiring the peer map and timeout into `NativeTransport`.

### 🧪 Related and full-suite results

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_transport.py server/tests/test_native_replica.py server/tests/test_raft_*.py server/tests/test_ray_raft.py --junitxml=/tmp/opencode/sdcal-t4-related.xml
```

→ **158 passed, 0 failed, 0 errors, 0 skipped, 13.65 s**.

Full suite:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest -rs --junitxml=/tmp/opencode/sdcal-t4-final.xml
```

→ **exit 0 — 331 passed, 0 failed, 0 errors, 0 skipped, 75.09 s** (JUnit XML
totals). This is the T3 baseline of 311 tests plus the 20 T4 tests. All 26
`test_ray_*` integration tests ran; none was skipped.

### 🧪 Acceptance

- Success against a local server: passed.
- Connection refused: passed.
- Slow peer: bounded by the configured timeout.
- Cooldown after two failures: passed, including proof that no HTTP request is
  issued while blocked.
- Recovery after cooldown: passed.
- Timeouts and failure policy configurable through the environment: passed.

### 📌 Open issues

- `ReplicaRuntime.tick` holds the consensus lock while `RaftNode` sends RPCs,
  as Ray's single-threaded actor did implicitly. With synchronous HTTP this can
  delay inbound messages until the tick finishes. T5 must measure election
  churn over the required quiet window; if it appears, the lock scope or the
  tick's outbound-send strategy will need to be revisited.
- `urllib` applies the timeout per socket operation, not as a strict total
  deadline. For local peers this is equivalent in practice, but a peer that
  trickles bytes could exceed the nominal timeout.
- The replica endpoints still have no shared-secret authentication. They are
  intended for the internal Docker network and will be hardened in deployment.

## 🗓️ T5 — Non-Ray multi-process integration suite

### 📘 Changes

- `server/native/metrics.py` (new) — `ReplicaMetrics` with nearest-rank
  percentiles for tick wall time, tick lock wait, lock-held time and incoming
  RPC lock wait, plus term/leader change counters and the transport error count.
- `server/native/replica.py` — `ReplicaRuntime` now runs a two-phase tick: it
  builds outbound Raft messages while holding the consensus lock, releases the
  lock to perform the HTTP sends, and reacquires it to apply the responses.
  It drives follow-up rounds (conflict retries, snapshot-then-append) the same
  way. New internal endpoints `GET /metrics`, `POST /metrics/reset`,
  `POST /propose` and `POST /snapshot`. Every mutation endpoint is a plain
  `def`, so FastAPI serves it from the worker threadpool instead of the event
  loop.
- `server/native/config.py`, `server/cmd/sdcal_replica.py` — configurable
  election timeout (low/high), heartbeat interval and snapshot threshold, via
  CLI or `SDCAL_REPLICA_*` environment variables, still defaulting to the
  production values.
- `server/native/transport.py` — `error_count` / `reset_metrics()` so a test
  window can count `TransportError`s per replica.
- `server/ray_app/consensus/node.py` — deferred-send mode: `enable_deferred_sends`,
  `take_outbound`, `deliver`, `deliver_all`, `propose_handle` and `result_at`.
  With the mode off (Ray) the code path is unchanged; with it on, `tick()`,
  `propose()` and the replication loop enqueue `Outbound(peer, message, kind)`
  instead of calling the transport. Late responses are revalidated by the same
  handlers (`term`/role checks), and a stale reply returns `stop` without
  touching `match_index`, `commit_index` or the term.
- `server/ray_app/raft_actor.py` — `snapshot_threshold` passthrough and the
  deferred-send helpers used by the native runtime.
- `pyproject.toml` — `integration` and `slow` markers.
- Tests: `server/tests/test_native_integration.py` (multi-process harness),
  `server/tests/test_raft_deferred.py` (stale-response revalidation),
  `server/tests/test_native_metrics.py` (metrics, endpoints, threadpool
  serving, lock release while sending).

### 📌 Harness

`NativeCluster` launches real `python -m server.cmd.sdcal_replica` processes
with dynamic loopback ports, a per-test temporary directory and one SQLite file
per replica. It never imports Ray; the replica entrypoint only pulls
`server.ray_app.raft_actor`, which degrades to `ray = None` when Ray is absent.
Health is polled over `/health`; leadership is discovered from `/status`; writes
go through `/propose`; kills use `SIGKILL`, hangs use `SIGSTOP`/`SIGCONT`, and
restarts reuse the same port and database.

```bash
# full suite, including the multi-process scenarios
pytest
# only the native multi-process suite (~3.5 min)
pytest -m integration
# everything except the multi-process suite
pytest -m "not integration"
# skip only the deliberately slow scenarios
pytest -m "not slow"
```

`SDCAL_T5_METRICS=/path/to/file.jsonl` appends every measurement taken, so the
numbers below are reproducible.

### 🧪 Test-first sequence

1. `server/tests/test_raft_deferred.py` — queued sends never touch the
   transport; old-term `AppendEntriesResponse` cannot commit; a newer term in a
   late reply steps the leader down; a late pre-vote reply cannot revive an
   abandoned candidacy; an old-term vote reply cannot elect; a stale success
   cannot complete a quorum; a conflict reply queues exactly one retry.
2. `server/tests/test_native_metrics.py` — percentile math, reset baseline,
   runtime instrumentation, `/propose` 409/503 mapping, `/snapshot`,
   `/metrics`+`/metrics/reset`, a real uvicorn instance proving `/health` is not
   serialized behind a blocked `/message`, and a blocking fake transport proving
   an in-flight send does not hold the consensus lock.
3. `server/tests/test_native_integration.py` — election, replicated write,
   leader kill and re-election, follower kill and rejoin, restart from the
   database, `InstallSnapshot` to a lagging replica, `sender_id`+`msg_id`
   dedupe, five 30 s quiet windows, and the two stress scenarios.

### 🧪 Scenarios covered

| Scenario | Test |
| --- | --- |
| Election of a single leader, quorum writes | `test_cluster_elects_one_leader_and_replicates_writes` |
| Leader killed → re-election → old leader rejoins | `test_leader_failure_triggers_reelection_and_preserves_data` |
| Follower killed → writes continue → rejoin catches up | `test_follower_failure_and_rejoin_catches_up` |
| Restart recovers term/log/applied state from `n*.db` | `test_replica_restart_recovers_its_database` |
| `InstallSnapshot` to a lagging replica | `test_lagging_replica_installs_a_snapshot` |
| Dedupe by `sender_id` + `msg_id` | `test_duplicate_sender_and_msg_id_is_deduplicated` |
| Quiet window: 5 × 30 s, zero term/leader changes | `test_quiet_cluster_has_no_term_or_leader_changes` |
| All 5 replicas ticking under continuous writes | `test_concurrent_ticks_with_continuous_writes` |
| Leader with 2 hung followers, quorum still available | `test_leader_with_two_hung_followers_keeps_quorum` |

### 🧪 Results

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest server/tests/test_native_integration.py -m integration -rs -v
```

→ **13 passed, 0 failed, 0 errors, 0 skipped, 213.56 s**.

The same command in a clean virtualenv with no Ray
(`/tmp/opencode/sdcal-noray-venv`, `pip list | grep -i ray` empty,
`importlib.util.find_spec("ray") is None`):

→ **13 passed, 0 failed, 0 errors, 0 skipped, 205.38 s** (rerun on the committed
tree; the first run took 208.95 s).

Full suite, Ray present (the current default runtime), including the 26
`test_ray_*` tests:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest --junitxml=/tmp/opencode/sdcal-t5-full.xml
```

→ **exit 0 — 369 passed, 0 failed, 0 errors, 0 skipped, 323.91 s**. The 26 Ray
tests are part of that count and none was skipped. One earlier run of the same
tree had `test_ray_placement.py::test_replica_follows_its_node_when_the_node_rejoins`
time out after 30 s while a Ray node was removed and re-added; it passed on
every other run, including in isolation, at `a923076` and in the final run
above. It is a timing-sensitive Ray cluster-churn test, not a native-path
regression, and no test was skipped or weakened because of it.

### 📌 Medidas de tick/lock

Measured with the default production timings — tick 50 ms, heartbeat 50 ms,
election timeout 500–1500 ms, transport timeout 100 ms, 2 failures / 0.5 s
cooldown — on 5 local processes. Times are per replica and in milliseconds.

**Before the lock-scope change** (the T4 open issue materialised). Leader with
two `SIGSTOP`ped followers, 10 s of continuous writes:

| Metric (leader) | p50 | p99 | max |
| --- | --- | --- | --- |
| tick wall time | 12.05 | **443.88** | 443.88 |
| tick lock wait | 0.61 | **217.23** | 217.23 |
| tick execution (lock held) | 10.67 | 228.35 | 228.35 |
| incoming RPC lock wait | 0.005 | **215.36** | 216.90 |

The tick p99 (0.444 s) was 89 % of the 0.5 s minimum election timeout and 1.7×
the 0.25 s half-timeout threshold, and an inbound RPC could wait 0.215 s for the
lock. A second pre-fix run reproduced it (tick p99 433.10 ms, lock wait p99
212.26 ms, RPC wait p99 213.93 ms), and the same measurement with every replica
healthy already showed lock waits of 23 ms and RPC waits of 17 ms. That is the
condition the handoff flags for a lock-scope review, so the timeouts were
**not** changed.

**After releasing the lock during sends** — same scenario:

| Metric (leader) | p50 | p99 | max |
| --- | --- | --- | --- |
| tick wall time | 12.37 | 233.15 | 233.15 |
| tick lock wait | 0.004 | 1.30 | 1.30 |
| tick lock held | 0.28 | 0.67 | 0.67 |
| incoming RPC lock wait | 0.004 | 0.009 | 0.024 |

The wall time stays high because the leader still pays the 2 × 100 ms transport
timeout when it probes the two hung peers (the cooldown means only about one
tick in ten pays it). What changed is that the consensus lock is held for
sub-millisecond periods, so heartbeats, inbound RPCs and writes are never
queued behind a dead peer. A rerun on the committed tree, on a less loaded
host, produced 750 commits in 10 s with tick p99 227.90 ms, lock held p99
0.50 ms and RPC lock wait p99 0.007 ms; the conclusion does not change.

**All five replicas ticking under continuous writes** (10 s, 384 committed
commands; the committed-tree rerun reached 739):

| Metric (leader / follower) | p50 | p99 | max |
| --- | --- | --- | --- |
| tick wall time | 21.08 / 0.04 | 32.65 / 0.66 | 37.88 / 1.61 |
| tick lock held | 0.22 / 0.04 | 0.59 / 0.05 | 0.62 / 0.15 |
| incoming RPC lock wait | 0.004 / 0.58 | 0.02 / 0.58 | 0.05 / 1.48 |

**Quiet windows** (5 consecutive runs of 30 s on an otherwise idle cluster):

| Run | Term changes | Leader changes | Worst tick p99 | Worst RPC lock wait |
| --- | --- | --- | --- | --- |
| 0 | 0 | 0 | 21.57 | 0.03 |
| 1 | 0 | 0 | 53.38 | 0.38 |
| 2 | 0 | 0 | 21.73 | 0.16 |
| 3 | 0 | 0 | 21.57 | 0.13 |
| 4 | 0 | 0 | 21.58 | 0.09 |

`transport_errors` was 0 on every replica in every quiet window. The 53 ms
outlier in run 1 is a scheduling hiccup on the leader's heartbeat send, still
10× below the minimum election timeout.

**Conclusion.** No churn: zero term or leader changes in the two stress
scenarios and in all five 30 s quiet windows, and the quiet windows passed
5/5. After the lock-scope change the tick lock-held time and the inbound RPC
lock wait are two to three orders of magnitude below half the minimum election
timeout, so the decision is to keep the production timeouts at 50 ms tick,
50 ms heartbeat and 500–1500 ms election, and to keep the send-outside-the-lock
design. No per-peer send threads or outbound queue were needed: the measured
blocking came entirely from the lock, not from the transport itself, and one
round trip per peer per tick was enough to sustain 38–74 commits/s (384 to 750
commands in 10 s, depending on host load) with five processes on one host.

### 🧪 Acceptance

- Suite runs without Ray: passed (clean venv, `pip list | grep -i ray` empty).
- Dynamic ports and temporary directories: passed (no fixed ports, no shared
  state between tests).
- Slow tests marked and documented: passed (`integration`, `slow`).
- All T5 row scenarios covered: passed (table above).
- Replica HTTP server serves requests in threads: passed — `test_replica_server_serves_sync_endpoints_in_threads`
  drives a real uvicorn server, blocks one `/message` and still gets a `/health`
  answer in under 0.5 s.
- Churn criterion (30 s window, 0 term changes, 5 consecutive runs): passed 5/5.
- Stress scenarios (a) and (b): passed; see the measurements above.
- Full suite with Ray: 369 passed, 0 failed, 0 skipped.

### 📘 Commits

- `test: add non-ray multi-replica integration suite` (`6fd3ecc`) — harness,
  scenarios, metrics, internal endpoints, configurable timings.
- `refactor: release the raft lock while rpc messages are in flight` — deferred
  sends, stale-response revalidation tests, tightened lock-latency assertions
  and the measurements above. It is the commit that adds this T5 section, so it
  refers to itself by message instead of by hash.

### 📌 Open issues

- *(Resolved in PRE-T6 (b).)* The leader's tick wall time reached ~233 ms with
  two hung peers because each probe waited for the 100 ms transport timeout.
  The send ordering and the parallel pool documented in the PRE-T6 section
  brought the tick p99 to ~138 ms and the healthy followers' worst heartbeat
  gap to ~127 ms.
- *(Resolved in PRE-T6 (b).)* `transport_errors` counted fast-fail sends to a
  peer in cooldown. Peers in cooldown are now skipped before the send, so the
  counter only reflects real attempts; the quiet-window assertion is unchanged.
- The replica endpoints still have no shared-secret authentication (unchanged
  from T4; addressed by T6 requirement 6).

## 📌 PRE-T6 — Stale responses and tick send ordering

Two short prerequisites before the native cluster facade.

### 🧪 (a) Stale-response cases covered by `test_raft_deferred.py`

| Required case | Test |
| --- | --- |
| Late `AppendEntriesResponse` with an old term | `test_late_append_entries_response_with_old_term_is_discarded` |
| Late reply carrying the **current** term after leadership was lost and won back | `test_late_reply_after_a_leadership_cycle_cannot_commit_an_old_term_entry` |
| Late reply after `next_index`/`match_index` changed, or after the log was truncated | `test_late_success_does_not_rewind_match_or_next_index`, `test_stale_replication_reply_does_not_commit_a_replaced_entry`, `test_mismatched_reply_queues_exactly_one_retry` |
| Late `InstallSnapshot` reply | `test_late_install_snapshot_reply_is_discarded_after_step_down`, `test_install_snapshot_reply_advances_and_queues_the_append` |
| `commit_index` only advances over entries of the current term | `test_late_reply_after_a_leadership_cycle_cannot_commit_an_old_term_entry`, `test_stale_replication_reply_does_not_commit_a_replaced_entry` |
| An inbound message that changes state while the tick is sending | `test_incoming_message_during_a_send_discards_the_stale_reply` (node level) and `test_runtime_releases_the_lock_while_sending_rpcs` (runtime level) |

Additional guards in the same file: deferred `tick()` never calls the transport,
a leader queues one heartbeat per peer, a newer term in a late reply steps the
leader down, a late pre-vote reply cannot revive an abandoned candidacy, and an
old-term vote reply cannot elect a candidate.

Writing the `next_index`/`match_index` case exposed a real defect: a duplicate
success reply from an earlier attempt in the same term rewound
`_match_index[peer]` and `_next_index[peer]`, discarding progress and forcing
needless resends. `_apply_append_entries_response` now keeps both monotonic
within a term (`max()` on the stored match index and on the next index), which
is what the retry loop implicitly assumed.


### 📌 (b) Tick send ordering and heartbeat delay

The T5 open issue was real: a leader with two `SIGSTOP`ped followers still
reached a 264.88 ms tick and left the healthy followers with a 271.60 ms
maximum gap between `AppendEntries` arrivals. The target was that a hung peer
can no longer delay a healthy heartbeat.

Changes:

- `ReplicaMetrics` records `heartbeat_gap`, the time between consecutive
  `AppendEntries` arrivals measured on each replica (leaders never receive
  them, so the series is empty there). `POST /metrics/reset` also restarts the
  gap baseline.
- `NativeTransport.is_blocked(target)` / `is_degraded(target)` expose the
  cooldown state so the runtime can order its sends.
- `ReplicaRuntime._send_order` drops messages for peers in cooldown (the
  transport would fail them without network I/O anyway) and stable-sorts the
  rest so peers with recent failures go last.
- `ReplicaRuntime` overlaps the sends to different peers with a shared
  `ThreadPoolExecutor` (8 workers) and collects the replies in Raft order, so
  the deterministic delivery order is unchanged while one hung peer no longer
  costs the sum of every timeout.

Measurements, same scenario as T5: leader, two `SIGSTOP`ped followers, 10 s of
continuous writes, default timings. Leader tick and the gap seen by the two
healthy followers, in milliseconds:

| Variant | tick p99 | tick max | healthy gap p99 | healthy gap max |
| --- | --- | --- | --- | --- |
| Before (sequential, no skip) | 264.88 | 264.88 | 237.4–242.7 | 264.4–271.6 |
| Healthy-first + skip cooldown, still sequential | 224.66 | 224.66 | 153.7–156.6 | 221.4–226.1 |
| + parallel sends | 137.89 | 137.89 | 116.7–117.2 | 125.4–127.7 |

The sequential reordering alone did not fix the gap: the tick thread still paid
2 × 100 ms before it could start the next tick, so the next heartbeat was late
regardless of its position in the queue. Overlapping the sends removes that
compounding and keeps the worst gap at ~127 ms, four times below the 500 ms
minimum election timeout and half of the 250 ms half-timeout threshold. It also
raised throughput in the same window (356 writes versus 284 before). That
measurement is the justification for the pool; per-peer threads and an outbound
queue were not needed.

Full integration suite after the change (Ray venv): **13 passed, 0 failed, 0
skipped, 239.59 s**. In the no-Ray venv: **13 passed, 0 failed, 0 skipped,
202.96 s**. Five quiet windows again had zero term and leader changes; the worst
healthy-follower gap in a quiet window was 140.44 ms, still below the half
timeout. Full non-integration suite: **365 passed, 0 failed, 0 skipped**
(26 Ray tests included), 81.20 s.

Tests added or extended: `test_runtime_records_only_append_entries_gaps_and_resets_them`,
`test_runtime_skips_cooling_peers_and_sends_to_healthy_peers_first`,
`test_runtime_overlaps_the_sends_to_different_peers`,
`test_transport_reports_cooling_down_and_degraded_peers`, plus the five
stale-response cases above.

**Known flake (unchanged).** During the first full run of this step,
`test_ray_placement.py::test_replica_follows_its_node_when_the_node_rejoins`
missed its 30 s recovery window while the host load average was ~5 and another
multi-process suite had just finished; it passes in isolation and the rerun of
the whole suite was green. It is the same Ray cluster-churn timing test seen
during T5, not affected by the native send changes (Ray never enables deferred
sends), and it was neither skipped nor weakened. On 2026-12-15 the module
failed twice in a row in the full suite (victim's replica was only recreated at
teardown time) while the module passed with `RAY_DEDUP_LOGS=0`; a comparison
run of the same module at `aa9a7b3` (before the PRE-T6 commits) also passed,
confirming it is a Ray cluster-churn timing flake rather than a consensus
regression.

### 📘 Commits

- `test: cover stale raft replies and keep replication progress monotonic`
  (`4febb01`) — the five stale-response cases and the monotonic `match_index`
  fix they exposed.
- `perf: overlap the raft sends and skip peers in cooldown` — heartbeat-gap
  metric, transport state queries, send ordering and the parallel pool, with
  the measurements above.


## 🧩 T6 — Native cluster client and leader-side availability

Date: 2026-12-15
Branch: `main`, after PRE-T6 (`8096d55`)

### 📘 Changes

- Added `server/native/cluster.py` with `NativeRaftCluster`, the Ray-free
  counterpart of `RaftCluster`. It keeps the same facade: `propose`,
  `status`, `snapshot`, `accounts_snapshot`, `availability`, `conflicts`,
  `sync`, `leader`, `statuses`, `call_leader` and the shared `NoLeaderError`.
  - `PooledHttpClient` keeps one `http.client` keep-alive connection per
    origin. A request reuses an idle connection instead of opening a new one
    per call; non-reusable responses and transport failures discard the
    connection.
  - `SDCAL_CLUSTER_CLIENT_TIMEOUT` (default 3 s, overridable in the
    constructor) sets the facade HTTP timeout. It is independent from the
    replica transport timeout `SDCAL_RAFT_TRANSPORT_TIMEOUT` (default 0.1 s).
  - Leader discovery performs two full `/status` sweeps. The candidate must
    be the highest-term leader in both sweeps, keep the same term, and no
    other replica may report a higher term. An isolated old-term leader is
    never selected.
  - `propose` keeps the three attempts, re-discovers the leader on each one
    and preserves the existing 503 reasons. A leader that accepted a command
    but could not commit it returns `None`, which `api.py` already maps to
    `raft: command not committed (no quorum)`. A retry after an
    unacknowledged commit is deduplicated by the FSM on `sender_id` +
    `msg_id`.
  - `status` keeps every public field (`leader_id`, `replicas`,
    `expected_replicas`, `alive_replicas`, `quorum_size`, `quorum_available`,
    `applied_index`) and adds `middleware: "native"`. `quorum_available`
    requires both `alive_replicas >= quorum_size` and the leader's recent
    majority confirmation, so an isolated leader is not reported ready.
  - `availability` and `conflicts` read one leader snapshot and run
    `_run_calendar_query` locally: no `ray.put`, no `ray.wait`, no actor.
- `RaftNode.status()` now exposes `quorum_confirmed`. The leader counts
  itself plus every peer that acknowledged a current-term `AppendEntries` or
  `InstallSnapshot` inside one minimum election timeout. The record is reset
  on every role change, so acknowledgements from an earlier leadership do
  not count.
- Added `server/native/auth.py`: `InternalAuth`, `resolve_internal_auth`,
  the `X-SDCAL-Internal-Token` header and the `SDCAL_INTERNAL_TOKEN` /
  `SDCAL_INTERNAL_DEV_MODE` variables. A missing token is a 401, a wrong
  token is a 403, and startup refuses to expose an unauthenticated internal
  surface unless `SDCAL_INTERNAL_DEV_MODE=1` is explicit.
- `server/native/replica.py` protects `/propose`, `/snapshot`, `/metrics`,
  `/metrics/reset`, the new leader read endpoints `/state`, `/accounts` and
  `/sync`, and the Raft RPC endpoint `/message`. `NativeTransport` sends the
  shared token on replica RPCs. `/health` and `/status` stay public at this
  stage of the migration (later superseded in T20, where `/status` requires
  the internal token and only `/health` stays public).
- `server/cmd/sdcal_replica.py` resolves the internal auth policy at startup
  and passes it to `create_replica_app`.
- Existing native tests now state their auth policy explicitly
  (`InternalAuth.dev()` for in-process apps, `SDCAL_INTERNAL_TOKEN` for the
  subprocess and multi-replica harnesses).

### ⚙️ Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `SDCAL_CLUSTER_CLIENT_TIMEOUT` | `3.0` s | Facade HTTP timeout, separate from the replica transport |
| `SDCAL_INTERNAL_TOKEN` | — | Shared secret required by internal replica endpoints (`/health` and `/status` stayed public at this stage; T20 made `/status` token-protected) |
| `SDCAL_INTERNAL_DEV_MODE` | unset | `1`/`true`/`yes`/`on` explicitly allows an unauthenticated internal surface |
| `SDCAL_RAFT_TRANSPORT_TIMEOUT` | `0.1` s | Replica-to-replica Raft RPC timeout (T4, unchanged) |

### 🧪 Test-first sequence

Before the implementation:

```bash
/tmp/opencode/sdcal-venv/bin/python -m pytest \
  server/tests/test_cluster_contract.py server/tests/test_native_cluster.py -q
```

→ collection error: `ModuleNotFoundError: No module named 'server.native.cluster'`.

After the implementation, the same command is green: **24 passed** (8 shared
contract tests × 2 backends, plus 8 native client tests). The shared contract
file parametrizes the same test functions over `RaftCluster` with a fake Ray
and over `NativeRaftCluster` with local HTTP replicas; it is not a copy per
backend.

### 🧪 Results

- Contract + native client, Ray venv: **24 passed, 0 failed, 0 skipped**.
- Contract + native client + internal auth, no-Ray venv: **29 passed, 0
  failed, 0 skipped** in 3.84 s.
- Real-replica facade tests (no-Ray venv, `-m integration`):
  **4 passed, 0 failed, 0 skipped** — leader down and re-election, minority
  partition with `SIGSTOP` and recovery, follower restart and catch-up, and
  reads/writes through the facade.
- `test_raft_node.py`, `test_raft_replication.py`, `test_raft_deferred.py`:
  green, including the new
  `test_leader_quorum_confirmation_requires_recent_majority_acks`.
- Full suite with Ray (four consecutive runs): **411 passed, 1 failed, 0
  skipped** in 334.18 s, 336.65 s, 336.43 s (`RAY_DEDUP_LOGS=0`) and 331.54 s.
  All four failures are the known
  `test_ray_placement.py::test_replica_follows_its_node_when_the_node_rejoins`
  cluster-churn flake already documented under PRE-T6. The T6 diff does not
  touch Ray transport, placement or supervisor code. Evidence that it is the
  environment and not the Ray path:
  - the failing test passes alone (12.30 s) and its module passes alone
    (2 passed, 16.26 s);
  - the six `test_ray_*` modules together are green: **26 passed, 0 failed,
    0 skipped** in 70.53 s;
  - the native integration block followed by `test_ray_placement.py` is green:
    **19 passed, 0 failed, 0 skipped** in 240.15 s.
  The failure only appears after the accumulated full suite: the supervisor
  logs the victim replica and ticker recreation only near the end of the
  test's 30 s window, and the recovery predicate (new `ray_node_id` and
  `last_log_index == 1`) never becomes true in time.
- Full no-Ray integration suite: **17 passed, 0 failed, 0 skipped** in
  219.03 s.

The contract cases cover the highest-term leader, three propose attempts, no
leader, commit-before-response deduplication, every status field, leader
reads, one-snapshot calendar queries and three read retries. The native-only
cases cover two-sweep confirmation, the higher-term follower guard, the
alive-count × confirmation conjunction, pooled connections, the independent
client timeout, the internal token and the absence of Ray calls.

PRE-T6 (a) and (b) remain as recorded above: the five stale-response cases
and the send-ordering/parallel-send measurements (tick p99 264.88 ms → 137.89
ms; healthy-follower gap max 271.60 ms → 127.7 ms).

### 🧪 Acceptance

- Same facade and `NoLeaderError`: passed (shared contract tests).
- Leader discovery picks the highest term and confirms it twice: passed.
- An isolated leader is not ready and writes return the 503 no-quorum
  reason: passed.
- Three propose attempts and no duplicate after an unacknowledged commit:
  passed.
- Client HTTP timeout configurable and separate from the transport: passed.
- Internal endpoints reject missing (401) and wrong (403) tokens: passed.
- Ray path unchanged: all six `test_ray_*` modules green (26 passed, 0
  skipped); the full suite's only failure is the pre-existing placement flake
  described under Results.
- Real replicas: leader down, `SIGSTOP` minority and restart: passed.

### 📘 Commits

- `feat: native RaftCluster client and leader-side availability` — this
  section, the facade, internal auth, protected read endpoints, the leader
  `quorum_confirmed` signal, contract/native/auth tests and the real-replica
  facade scenarios.

### 📌 Open issues

- *(For T7.)* `sdcald` still defaults to the Ray runtime; `NativeRaftCluster`
  is not wired into the API entrypoint yet.
- *(For T8.)* Replica containers do not receive `SDCAL_INTERNAL_TOKEN` from
  the deployment scripts yet; the multi-process harness does.

## 📌 T7 — Runtime switch

Date: 2026-12-16
Branch: `main`, after T6 (`f03ec61`)

### 📘 Changes

- `server/cmd/sdcald.py`:
  - Added `--runtime {ray,native}` with default `ray`. Ray remains the
    default until T10.
  - Kept `--no-ray` as the single-node/dev mode (no Ray, no Raft cluster,
    local coordinator) and added `--embedded` as its alias.
  - Added `--raft-peers` (JSON object mapping replica IDs to base URLs) and
    the `SDCAL_RAFT_PEERS` fallback for `--runtime=native`. A missing or
    invalid peer map is a CLI error (exit status 2). `--raft-replicas 0`
    disables the cluster in native mode as it does in Ray mode.
  - Native mode attaches a `NativeRaftCluster` and never calls
    `connect_ray`, never creates Ray actors/tickers/supervisors and closes
    the facade when the API stops. `--runtime=native` combined with
    `--no-ray`/`--embedded` is rejected as contradictory.
  - Split `build_parser()` and `native_cluster_from_args()` out of `main()`
    so the runtime switch is covered without starting uvicorn.
- `api.py`: its Ray imports were already optional (`try: import ray`), and
  the cluster routes return the facade result directly instead of passing
  through `resolve()`/`ObjectRef`. Added a characterization test that drives
  every route with a native cluster while `api.ray` is replaced by a stub
  that raises on any attribute access.
- The native API does not require `SDCAL_INTERNAL_TOKEN` at startup; the
  replicas decide the policy (token or explicit dev mode) and
  `NativeRaftCluster` reads the same variable from the environment.

### 🧪 Test-first sequence

Before the implementation, the new tests in `test_sdcald.py` failed with
`AttributeError: module 'server.cmd.sdcald' has no attribute 'build_parser'`
and `unrecognized arguments: --runtime native` (7 failed, 2 passed). After
the implementation the same file is **9 passed, 0 failed, 0 skipped**.

### 🧪 Results

- `test_api.py`, `test_api_raft.py`, `test_sdcald.py` and
  `test_native_cluster.py` with Ray: **68 passed, 0 failed, 0 skipped**.
- The same four files without Ray: **67 passed, 0 failed, 1 skipped**
  (`test_ray_get_timeout_returns_503`, the existing Ray-only exception test
  that skips when Ray is not installed).
- New real-replica test
  `test_native_integration.py::test_sdcald_native_runtime_serves_api_against_real_replicas`:
  **1 passed** (2.31 s) — `sdcald --runtime=native` against five native
  replicas serves `/ready`, `/v1/status`, `/v1/commands` and `/v1/sync`.
- Full suite with Ray: **422 passed, 0 failed, 0 skipped** in 307.52 s
  (401 non-integration + 21 integration; includes all 26 `test_ray_*`
  tests). The Ray placement flake seen during T6 did not reproduce.
- Full no-Ray integration suite: **18 passed, 0 failed, 0 skipped** in
  220.66 s.

### 🧪 Acceptance

- `sdcald --runtime=ray|native`: passed; `--no-ray` still works and is
  aliased to `--embedded`.
- `test_api.py` and `test_api_raft.py` pass in both modes: passed (Ray: 0
  skipped; no-Ray: only the existing Ray-specific timeout test skips).
- Full suite with Ray: passed, 0 failed, 0 skipped.
- Routes, status fields, and 503/422/403/401 behavior unchanged: passed
  (unchanged route code; T6/T7 tests cover the native status and 503 paths).
- Native path never touches `ObjectRef`/Ray: passed (route test with a
  raising Ray stub).

### 📘 Commits

- `feat: add --runtime switch for native raft backend` — this section, the
  CLI runtime switch and peer configuration, the native runtime tests and
  the real-replica API test.

### 📌 Open issues

- *(For T8.)* The deployment scripts still start the Ray topology; native
  APIs need `SDCAL_RAFT_PEERS` and replicas need `SDCAL_INTERNAL_TOKEN` from
  the native deployment path.
- The full-suite Ray placement flake from T6 remains open and is not
  addressed by T7.


## ⚙️ T8 — Native deployment

Date: 2026-12-16
Branch: `main`, after T7 (`8ee8ea6`)

### 📘 Changes

- `deploy/Dockerfile.replica`: native replica image on `python:3.12-slim`,
  installing only `fastapi`, `uvicorn` and `cryptography` (no Ray and no
  project install), with the replica healthcheck and
  `server.cmd.sdcal_replica` as entrypoint.
- `deploy/Dockerfile.api-native`: native API image with the same dependencies
  (no Ray), healthcheck on `/health` and
  `sdcald --runtime=native --host=0.0.0.0 --port=8080`.
- `deploy/up-native.sh`: native eight-container topology:
  - 5 `sdcal-replica-1..5` containers, one per `sdcal-data-1..5` volume,
    `--restart unless-stopped`, healthchecks, internal port `8090` (no
    published host ports), `SDCAL_REPLICA_DATA_DIR=/app/data/raft` so the
    existing `n*.db` files in the T0 volumes are reused.
  - 3 stateless `sdcal-api-1..3` containers on the same API ports
    (`8081`-`8083`), receiving `SDCAL_RAFT_PEERS`,
    `SDCAL_INTERNAL_TOKEN`, `SDCAL_API_TOKENS` and `SDCAL_AUTH_SECRET`.
  - Generates `SDCAL_INTERNAL_TOKEN` when omitted, validates
    `SDCAL_AUTH_SECRET` and a quorum-capable replica count, and polls
    `/ready` on every API.
- `deploy/verify_cluster.py`: supports both topologies. With
  `SDCAL_RUNTIME=auto` (default) it detects a native deployment by
  `sdcal-replica-1` and Ray by `ray-head`; `SDCAL_RUNTIME=ray|native`
  forces one. Native checks verify the 8 containers, running state, network
  membership, internal-only replica ports, `/ready`, `/v1/status`
  `middleware: native`, leader/term agreement, 5 replicas and quorum. Ray
  checks are preserved unchanged.
- `deploy/stop.sh` and `deploy/down.sh`: also remove the
  `sdcal-replica-1..5` containers (volumes still preserved by `stop.sh`).
- `server/tests/test_deploy_native.py`: fake-Docker/fake-curl tests for the
  Dockerfiles, native `up` topology, validation errors, stop/down cleanup and
  native/Ray `verify_cluster.py` paths.

### 🧪 Test-first sequence

Before the implementation, `test_deploy_native.py` failed **9 failed, 0
passed** (missing `Dockerfile.replica`, `up-native.sh`, native cleanup and
`verify_cluster.container_exists`). After the implementation the same file
is **9 passed, 0 failed, 0 skipped** with Ray and also **9 passed, 0 failed,
0 skipped** in the no-Ray environment.

### 🧪 Acceptance (real Docker run)

- `./deploy/up-native.sh` built both native images, started 5 replicas and 3
  APIs, and reported `despliegue nativo listo: APIs en 8081-8083`.
  `curl /ready` on 8081, 8082 and 8083 returned `status: ready`; all 8
  containers reported `healthy`.
- `python3 deploy/verify_cluster.py` (auto-detected native): **exit 0**:
  ```text
  OK: 8 contenedores activos en la red sdcal
  OK: los puertos de las 5 réplicas son internos
  OK: API 8081, líder n1, 5 réplicas nativas y quórum disponible
  OK: API 8082, líder n1, 5 réplicas nativas y quórum disponible
  OK: API 8083, líder n1, 5 réplicas nativas y quórum disponible
  OK: réplicas nativas y APIs están comunicándose
  ```
  Existing volume data was recovered (leader term 7, applied index 9).
- Images do not contain Ray:
  ```text
  sdcal-native:local-replica ray= None
  sdcal-native:local-api ray= None
  ```
  (`docker run --rm --entrypoint python <image> -c importlib.util.find_spec('ray')`).
- `start.ps1` still works: executed with PowerShell 7.4.6 on Linux
  (`pwsh -File start.ps1`) using the existing Ray images; it reused them,
  ran `bash deploy/up.sh`, and `python3 deploy/verify_cluster.py` then
  verified the Ray topology: **exit 0**, 9 containers, Ray head/workers,
  and all 3 APIs healthy. All containers were stopped afterwards with
  `deploy/stop.sh`; volumes were retained.
- Targeted tests: `test_deploy_native.py` **9 passed, 0 failed, 0 skipped**
  (both with and without Ray).
- Full suite with Ray: **431 passed, 0 failed, 0 skipped** in 307.14 s.

### 🧪 Acceptance column

- `up` reaches `/ready` on all APIs: passed (real `up-native.sh` + `curl` all
  three APIs).
- `verify_cluster.py` passes: passed for native and Ray topologies.
- images do not contain Ray: passed (`find_spec('ray') is None` in both).
- `start.ps1` still works: passed with PowerShell 7.4.6.

### 📘 Commits

- `feat: native docker deployment without ray head/workers` — this section,
  native Dockerfiles, `up-native.sh`, `stop.sh`/`down.sh` native cleanup,
  native `verify_cluster.py` support and the deployment tests.

### 📌 Open issues

- *(For T9.)* `caos-nivel2.sh` and `caos-any-two.sh` still target the Ray
  nine-container topology (`ray-head`/`ray-worker-*`).
- *(For T10.)* Ray Dockerfiles, Ray scripts and the Ray branch of
  `verify_cluster.py` remain until T10.


## 🛡️ T9 — Native chaos scripts

Date: 2026-12-16
Branch: `main`, after T8 (`6329c39`)

### 📘 Changes

- `deploy/caos-nivel2.sh` now runs against the native eight-container
  deployment (`deploy/up-native.sh`):
  - validates exactly 5 `SDCAL_REPLICAS` and 3 `SDCAL_APIS`;
  - stops `sdcal-api-2`, `sdcal-api-3`, `sdcal-replica-4` and
    `sdcal-replica-5`, leaving 3/5 replicas and the API on 8081;
  - checks the 3/5 quorum write, the survival of the pre-fault command, the
    recovered `last_applied` on all five replicas, and dedupe through API 8082;
  - restores native replicas/APIs on exit instead of Ray containers.
  - Removed the Ray-only `placement_key` reporting.
- `deploy/caos-any-two.sh` now iterates the 8 native containers
  (`sdcal-replica-1..5`, `sdcal-api-1..3`), so the pair count is 28 instead of
  36. Replica failures are computed from `sdcal-replica-*`; the Ray head
  restart check and `docker kill` special case are gone.
- `server/tests/test_chaos_native.py` adds:
  - static topology checks for both scripts;
  - a fake Docker/curl simulator that executes the complete level-2 flow and
    the complete 28-pair flow without touching the host deployment;
  - validation tests for non-5/3 topologies.
- `server/tests/test_ray_placement.py`: fixed a pre-existing race in
  `test_replica_follows_its_node_when_the_node_rejoins`. It asserted
  `last_log_index == 1`, but when the removed replica was the initial leader,
  the new leader appends a term-2 noop at index 2 before the recreated replica
  catches up. The assertion now waits for `last_log_index >= 1` and
  `last_applied >= 1` while still requiring the replica on the new Ray node.
  This keeps the recovery check without depending on the noop race. (The
  test and the rest of the Ray suite are removed in T10.)

### 🧪 Test-first sequence

Before changing the scripts, `test_chaos_native.py` was **7 failed, 0 passed**
(the scripts still invoked `deploy/up.sh`, named Ray containers and used 36
pairs). After the implementation the same file is **7 passed, 0 failed,
0 skipped** with Ray. The deployment regression tests plus the new chaos tests
are **16 passed, 0 failed, 0 skipped** with Ray and also **16 passed, 0 failed,
0 skipped** in the no-Ray environment.

### 🧪 Real Docker acceptance

Both chaos scripts ran on the real native deployment with
`SDCAL_SKIP_BUILD=1`, the T8 native images and the existing
`sdcal-data-1..5` volumes:

1. `./deploy/caos-nivel2.sh` — **exit 0**:
   - initial state: 5 replicas and 1 leader;
   - stopped APIs 2/3 and replicas 4/5; exactly 3 replicas remained with one
     leader;
   - command B was confirmed with 3/5 replicas;
   - command A was still present at `/v1/kv/alice:<msg>`;
   - after restarting replicas 4/5: 5 replicas, one leader and
     `last_applied` minimum 13;
   - APIs 2/3 returned healthy; retrying command A through API 8082 returned
     `deduplicated: true`.

2. `./deploy/caos-any-two.sh` — **exit 0**, all **28/28** pairs:
   ```text
   ==> par 1/28: caída de sdcal-replica-1 y sdcal-replica-2
   ...
   ==> par 28/28: caída de sdcal-api-2 y sdcal-api-3
   ==> completadas las 28 combinaciones; el despliegue queda ejecutándose
   ```
   Every pair recovered readiness, the expected replica count, a single
   leader, one replicated write and the authorized sync snapshot.

3. `python3 deploy/verify_cluster.py` after the 28 pairs — **exit 0**:
   ```text
   OK: 8 contenedores activos en la red sdcal
   OK: los puertos de las 5 réplicas son internos
   OK: API 8081, líder n0, 5 réplicas nativas y quórum disponible
   OK: API 8082, líder n0, 5 réplicas nativas y quórum disponible
   OK: API 8083, líder n0, 5 réplicas nativas y quórum disponible
   OK: réplicas nativas y APIs están comunicándose
   ```

4. Full suite with Ray: **438 passed, 0 failed, 0 skipped** in 323.91 s.
   The first two full runs hit the pre-existing Ray placement race above
   (`437 passed, 1 failed`); the isolated test passed (`1 passed`) and after
   the race fix the isolated file (`2 passed`) and the full suite passed.

All containers were stopped with `deploy/stop.sh` afterwards; the data volumes
were retained.

### 🧪 Acceptance column

- Quorum 3/5 write test passes: passed (`caos-nivel2.sh`, real Docker).
- Every pair of failures keeps or recovers service as expected: passed
  (`caos-any-two.sh`, 28/28 pairs).
- Dedupe verified after recovery: passed (`caos-nivel2.sh`, API 8082).
- Results saved in the migration log: this section.

### 📘 Commits

- `test: adapt chaos scripts to native topology` — both chaos scripts,
  `test_chaos_native.py`, the `test_ray_placement.py` recovery-race fix and
  this section.

### 📌 Open issues

- *(For T10.)* Ray Dockerfiles, Ray scripts, Ray modules and the Ray branch of
  `verify_cluster.py` remain until Ray is removed.
- *(For T11.)* README and `RAY_REMOVAL_HANDOFF.md` still describe the Ray
  deployment and its 36-pair chaos count.

## 📌 T10 — Remove Ray runtime and dependencies

### 📘 Changes

- `server/cmd/sdcald.py`: `DEFAULT_RUNTIME = "native"` and the parser only
  accepts `--runtime native`. `--no-ray`/`--embedded` and
  `--raft-replicas 0` keep the local coordinator; the default runtime requires
  `--raft-peers` or `SDCAL_RAFT_PEERS` and wires `NativeRaftCluster`. Removed
  Ray connection, node waiting, strict-placement recovery, actor startup,
  ticker/supervisor startup and `RayConnectionMonitor`.
- `server/ray_app/api.py` and `coordinator.py`: removed optional Ray imports,
  `CoordinatorActor`, `coordinator_actor`, `reset_coordinator`, Ray
  `ObjectRef`/`ActorHandle` handling, and the Ray `GetTimeoutError` timeout
  tuple (kept `TimeoutError`). Local status is always `middleware: "local"`;
  routes and 503/422/403/401 behavior are unchanged.
- `server/ray_app/raft_actor.py`: kept `RaftReplica`, `ReplicatedState`,
  `ReplicaTransport` and the default timing constants. An explicit transport
  is now required (no `RayTransport` default); `ray_node_id` and
  `placement_key` are no longer added to replica status. Removed the Ray
  actor wrapper and cluster start/stop helpers.
- `server/ray_app/raft_cluster.py`: removed `RaftCluster`, Ray error mapping
  and the Ray query task; kept `NoLeaderError` and `_run_calendar_query` for
  `server/native/cluster.py` and the tests.
- Deleted Ray-only modules: `raft_transport.py`, `raft_supervisor.py`,
  `raft_ticker.py`, `raft_placement.py`, `raft_startup.py`,
  `ray_monitor.py`, and removed their exports from `server/ray_app/__init__.py`.
- Deleted Ray deployment artifacts: `deploy/Dockerfile`,
  `deploy/Dockerfile.api`, `deploy/Dockerfile.worker`, `deploy/ray-head.sh`,
  `deploy/ray-worker.sh`, `deploy/up.sh`. Updated `stop.sh` and `down.sh` to
  manage only native replicas/APIs and native data volumes; `verify_cluster.py`
  verifies only the native topology and rejects non-native `SDCAL_RUNTIME`;
  `test-cluster.sh` and `demo.sh` call `deploy/up-native.sh`; `start.ps1`
  targets `sdcal-native:local-replica`/`-api` (or `SDCAL_NATIVE_IMAGE`) and
  calls `deploy/up-native.sh`.
- `pyproject.toml`: removed the `ray[client]==2.61.0` dependency.

### 🧪 Tests: TDD and removed/changed tests

Test-first targeted files initially failed against the Ray-default code
(`test_sdcald.py` first failure, then the old default blocked on Ray connect).
After implementation the targeted group
(`test_ray_removed.py`, `test_sdcald.py`, `test_raft_actor.py`, `test_api.py`,
`test_api_raft.py`, `test_native_cluster.py`, `test_deploy_native.py`) was
**83 passed, 0 failed, 0 skipped** in 4.01 s in the no-Ray environment.

Changes and removals, per the working rule:

- Deleted Ray-only test modules: `test_ray_cluster.py`,
  `test_ray_monitor.py`, `test_ray_placement.py`, `test_ray_raft.py`,
  `test_ray_supervisor.py`, `test_ray_ticker.py`, `test_raft_placement.py`,
  `test_raft_startup.py` — they imported and tested modules deleted in T10.
- `test_cluster_contract.py`: removed the fake Ray runtime/query task and
  `RayContractBackend`; all contract scenarios still run against the real
  `NativeRaftCluster` HTTP backend.
- `test_api_raft.py`: removed `test_ray_get_timeout_returns_503` (Ray-specific
  `GetTimeoutError`; the generic `TimeoutError` 503 test remains) and the
  `RaftCluster` implementation tests for the deleted Ray cluster class; API
  cluster route/error coverage remains with `FakeCluster`.
- `test_sdcald.py`: removed `_scan_existing_raft_db_indices` (helper existed
  only for Ray strict placement) and Ray patching; now asserts native default,
  native cluster wiring, `--no-ray`/`--embedded` local mode and rejected
  `--runtime ray`.
- `test_raft_actor.py`: replaced the Ray-transport default assertion with
  `test_replica_requires_an_explicit_transport`.
- `test_native_cluster.py`: removed Ray stand-in monkeypatches; API route test
  now asserts `api` has no `ray` attribute.
- `test_deploy_native.py`: updated stop/down expectations to native-only,
  added deletion checks for Ray artifacts/dependency/start.ps1 and a rejection
  test for `SDCAL_RUNTIME=ray`.
- Added `test_ray_removed.py`: deleted modules/tests are absent, removed
  symbols are not exported, and `server`/`deploy`/`pyproject.toml` contain no
  Ray imports or `ray.` code references.

### 🧪 Verification

- Ray uninstalled check in `/tmp/opencode/sdcal-noray-venv/bin/python`:
  `import ray` raises `ModuleNotFoundError: No module named 'ray'`.
- Full suite in the no-Ray environment:
  `/tmp/opencode/sdcal-noray-venv/bin/python -m pytest -o addopts="" -q -p no:warnings`
  — **385 passed, 0 failed, 0 skipped** in 246.17 s.
- Acceptance grep (`grep -ri "import ray\|from ray\|ray\." server deploy
  pyproject.toml`, after removing stale untracked `__pycache__` directories):
  no matches. `git diff --check` clean.

### 🧪 Real Docker acceptance (T8/T9 re-run)

Rebuilt both native images from the T10 tree (`SDCAL_SKIP_BUILD=0
./deploy/up-native.sh`; API and replica images report
`importlib.util.find_spec("ray") is None`).

- `caos-nivel2.sh` — **exit 0**: 3/5 quorum write, command A preserved,
  replicas recovered (`last_applied` minimum 47), APIs recovered and retry
  through API 8082 returned `deduplicated: true`.
- `caos-any-two.sh` — **exit 0**, all **28/28** pairs recovered readiness,
  expected replica count, one leader, replicated write and authorized sync
  snapshot. The first attempt on the preserved volumes failed at pair 1 with
  HTTP 409 because the fixed test date windows already contained events from
  T9. The original volumes were backed up, emptied for the acceptance run,
  and restored afterwards.
- `python3 deploy/verify_cluster.py` after the 28 pairs — **exit 0**: 8
  containers active, 5 internal replica ports, all 3 APIs report native
  runtime with leader/quorum, and native replicas/APIs are communicating.
  A separate earlier call immediately after an idle period hit a transient
  `/ready` 503 on its first request (existing pooled keep-alive staleness,
  unchanged by T10); the repeat and the post-chaos run passed.
- All containers were stopped with `deploy/stop.sh`; the original data
  volumes were restored and retained. `deploy/down.sh` was not run.

### 🧪 Acceptance column

- Acceptance grep finds nothing relevant: passed.
- Full `pytest` passes with 0 skipped due to missing Ray and Ray uninstalled:
  passed (385 passed, 0 failed, 0 skipped).
- T8/T9 checks pass again: passed (native rebuild, verify, level-2 chaos,
  28/28 pairs).

### 🧪 Document check

- No contradiction in `RAY_REMOVAL_HANDOFF.md` T10 row found. T11 still owns
  updating README, the handoff and `deploy/manual-deployment.md`, which still
  reference the removed Ray deployment/`up.sh`.

### 📘 Commits

- `chore: remove ray runtime and dependencies` — runtime/API/deploy/pyproject
  cleanup, test updates removals, `test_ray_removed.py` and this section.

## 🛡️ T11 — Document native runtime and failure model

Date: 2026-12-17
Branch: `main`, after T10 (`31c4ef1`)

### 📘 Changes

- `README.md`: replaced the Ray/9-container description with the native
  8-container topology (3 stateless APIs + 5 native Raft replicas), explained
  that there is no coordinator/head node, documented requirements without Ray,
  native start (`deploy/up-native.sh`), `.\start.ps1`/`.\stop.ps1`,
  verification, tests, chaos scripts and their operational caveats.
- `deploy/manual-deployment.md`: rewrote as the operator guide for the native
  deployment: topology, volumes/ports, failure model (including the 28 pairs,
  quorum loss and single-host limitation), startup flow, full environment
  variable tables for scripts/API/replica/transport, timeouts/timings,
  verification (`verify_cluster.py`, `test-cluster.sh`), tests and markers,
  chaos scripts, Windows wrappers, known limitations.
- `RAY_REMOVAL_HANDOFF.md` (local planning note, listed in `.gitignore` and
  not part of the commit): added a migration-complete banner, marked the
  historical Ray sections as historical, and added §19 "Final native runtime"
  with the current topology, startup/supervision/recovery, failure model,
  environment variables, timeouts, tests, deployment/chaos commands and
  documentation-verification notes.
- `pyproject.toml`: metadata cleanup for the removed runtime — project name
  `sd-calendario` (was `sd-calendario-ray`) and description "Calendario
  distribuido con Raft nativo" (was "con Ray"). Dependencies are unchanged
  (`fastapi`, `uvicorn`, `cryptography`; tests `pytest`, `httpx`).
- `deploy/stop.sh`: restored the executable bit (`100755`) so the documented
  `./deploy/stop.sh` command works without `bash`; it had been committed as
  `100644` in T10.

### 🧪 Commands documented and verification

The previous `/tmp/opencode` virtualenv had been cleaned by the environment;
a fresh environment was created as in T0:

```bash
python3 -m venv --without-pip /tmp/opencode/sdcal-venv
/tmp/opencode/sdcal-venv/bin/python /tmp/opencode/get-pip.py -q
/tmp/opencode/sdcal-venv/bin/python -m pip install -e ".[test]"
/tmp/opencode/sdcal-venv/bin/python -c "import importlib.util; print(importlib.util.find_spec('ray'))"
```

The editable install is now `sd-calendario 0.1.0`; `ray` is `None`
(not installed). The system `python3` on this host has no pip/fastapi, so the
venv interpreter was used for the pytest runs and the local API smoke test.

Test commands (all exit 0, **0 skipped**):

| Command | Result |
| --- | --- |
| `pytest server/tests/test_fsm.py -q` | **61 passed** in 0.06 s |
| `pytest` | **385 passed**, 0 failed, 0 skipped in 245.67 s (1 warning) |
| `pytest -m "not integration"` | **367 passed**, 18 deselected in 25.45 s |
| `pytest -m integration` | **18 passed**, 367 deselected in 222.51 s |
| `pytest -m "not slow"` | **378 passed**, 7 deselected in 60.03 s |

Docker deployment commands (existing T10 native images reused with
`SDCAL_SKIP_BUILD=1`, preserved `sdcal-data-1..5` volumes):

1. `./deploy/up-native.sh` — **exit 0**; 5 replicas healthy, 3 APIs ready on
   8081-8083.
2. `curl http://localhost:8081/health` — `{"status":"ok"}`.
   The immediately following `curl http://localhost:8081/ready` returned 503
   once, and `python3 deploy/verify_cluster.py` then failed on API 8082 with
   the same transient `/ready` 503 seen in T10 (existing pooled keep-alive
   staleness, unchanged by T11).
3. `./deploy/test-cluster.sh` (which reruns `up-native.sh` + `verify_cluster.py`)
   — **exit 0**: 8 containers on the network, replica ports internal, all three
   APIs report native runtime with leader `n0`, 5 replicas and quorum, and
   replicas/APIs communicate.
4. `./deploy/caos-nivel2.sh` — **exit 0**: 3/5 quorum write, command A
   preserved, replicas recovered (`last_applied` minimum 55), APIs recovered
   and dedupe retry returned `deduplicated: true`.
5. `./deploy/stop.sh` (now executable) — **exit 0**; containers removed,
   `sdcal-data-1..5` volumes and network preserved.

Local API smoke test (documented `--no-ray` command, run on port 18081):

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
/tmp/opencode/sdcal-venv/bin/python -m server.cmd.sdcald --no-ray --port 18081
curl http://localhost:18081/health   # {"status":"ok"}
curl http://localhost:18081/ready    # {"status":"ready","mode":"local"}
```

Not executed in T11, with reasons:

- `./deploy/caos-any-two.sh`: requires clean volumes because it writes events
  into fixed date windows; the T10 acceptance already ran all **28/28** pairs
  on the identical runtime code, and T11 changed only documentation/metadata.
  The fixed-window repeat caveat is now documented in README, manual and
  handoff.
- `./deploy/down.sh` and `./deploy/demo.sh` (whose exit trap calls `down.sh`):
  they delete `sdcal-data-1..5`; per the working rules the preserved volumes
  were not deleted. Their behavior is covered by
  `server/tests/test_deploy_native.py`.
- Windows-only `.\start.ps1` / `.\stop.ps1`: no PowerShell/Windows on this Linux
  host; covered by deployment tests and unchanged from T8/T10.

### 🧪 Acceptance column

- Docs match the code: passed (README, `deploy/manual-deployment.md` and
  handoff §19 checked against scripts, config defaults, timeouts and images;
  stale `up.sh`/Ray references removed from tracked docs; metadata updated).
- Every documented command was run once: passed for all Bash/Linux commands
  above; Windows wrappers, `down.sh` and `demo.sh` are marked not run with
  reasons, and `caos-any-two.sh` was verified in T10 on the same runtime code.

### 📌 Open issues

- `RAY_REMOVAL_HANDOFF.md` is intentionally gitignored (local planning note),
  so its T11 update exists on disk but is not committed.

### 📘 Commits

- `docs: document native runtime and failure model` — README,
  `deploy/manual-deployment.md`, `pyproject.toml` metadata, `deploy/stop.sh`
  executable bit and this section.

## 🧩 T12 — Cluster configuration

Date: 2026-12-18
Branch: `main`, after T11 (`bf6fb68`)

### 📘 Changes

- Added the project-owned `cluster.yaml` schema and strict loader in
  `server/native/config.py`:
  - top-level `profile` (`local`, `lan`, `wan`),
    `internal_token_file`, `api_tokens_file`, `auth_secret_file` and
    `tls_ca_file`;
  - exactly five replicas `n0`..`n4` with `id`, `host`, `bind`
    (`host:port`, including bracketed IPv6), independent `advertise_url`,
    `data_dir`, `tls_cert_file` and `tls_key_file`;
  - exactly three API entries with `id`, `host`, `bind`, `advertise_url` and
    optional `tls_cert_file`/`tls_key_file` pairs.
- Relative paths resolve against the directory containing `cluster.yaml`.
  Duplicate replica/API IDs and duplicate advertised URLs across both
  replica and API entries are rejected, as are wrong counts, invalid URL
  schemes/paths and malformed bind addresses.
- Added `ClusterConfig.placement_warnings()`: warns when one placement host
  holds more than two of the five replicas (losing that host would lose
  quorum).
- Extended `ReplicaConfig` with the profile, token/certificate path fields
  and cluster-derived conversion. `sdcal_replica.py` accepts
  `--config cluster.yaml --id nX` (in addition to the existing
  `--replica-id` and environment variables); when a config supplies an
  internal token file and `SDCAL_INTERNAL_TOKEN` is unset, the token is read
  from that file.
- Added `PyYAML>=6` to project dependencies.

### 🧪 Test-first sequence

`server/tests/test_cluster_config.py` was written first and failed with
`ImportError` for the missing loader. It covers valid local/LAN/WAN files,
bind independent from advertised URL, missing top-level and replica fields,
duplicate IDs/URLs, wrong replica/API counts, invalid bind/URL/profile/ID
values, placement warnings, `--config`/`--id` selection, unknown replica IDs
and paths not requiring secrets/certs on disk.

### 🧪 Verification

Targeted command:

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest \
  server/tests/test_cluster_config.py server/tests/test_native_replica.py \
  server/tests/test_native_transport.py server/tests/test_native_cluster.py \
  server/tests/test_ray_removed.py -q
```

Result: **90 passed**, 0 failed, 0 skipped (1 third-party deprecation
warning). Full-suite verification is deferred to the multi-host validation
tasks; no Ray import or deployment artifact was added.

### 🧪 Acceptance column

- Loader valid/missing/duplicates/wrong-count/bind-vs-advertise tests:
  passed.
- Same format works for local, LAN and WAN: passed in loader tests (real
  multi-host networking is covered by T17/T18 and is not run on this host).

### 📌 Open issues

- T13 will apply the named timeout profile; T14 will consume the TLS paths
  and certificate generator; T15/T16 will consume the config for CLI and API
  startup.

### 📘 Commits

- `feat: cluster.yaml configuration for replicas and peers`

## ⚙️ T13 — Timeout profiles

Date: 2026-12-18
Branch: `main`, after T12 (`a831f2a`)

### 📘 Changes

- Added `server/native/profiles.py` with validated `local`, `lan` and `wan`
  timeout profiles:
  - `local`: tick/heartbeat `0.05` s, transport `0.1` s, election
    `0.5–1.5` s, cooldown `0.5` s (keeps T11 defaults).
  - `lan`: tick `0.05` s, heartbeat `0.10` s, transport `0.3` s, election
    `1.5–3.0` s, cooldown `1.0` s.
  - `wan` starting hypotheses (to be measured, not trusted): tick `0.05` s,
    heartbeat `0.25` s, transport `1.0` s, election `3.0–6.0` s, cooldown
    `2.0` s.
- Validation rejects non-positive/non-finite timings, negative cooldown,
  high <= low, election low <= 3 heartbeats and election low <= transport
  timeout.
- Cluster profile now supplies replica tick/election/heartbeat/transport and
  failure-cooldown values; `build_replica` passes profile transport defaults
  to `NativeTransport`, while legacy `SDCAL_RAFT_TRANSPORT_*` environment
  variables still override them for compatibility.

### 🧪 Test-first sequence

`server/tests/test_timeout_profiles.py` was written first and failed with
`ModuleNotFoundError` for the missing profiles module. Tests cover the three
profiles, WAN hypothesis ranges, validation failures, cluster profile flow
into replica and transport, legacy env precedence, and a WAN-delay transport
test where the local timeout fails and the WAN profile succeeds.

### 🧪 Verification

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest \
  server/tests/test_timeout_profiles.py server/tests/test_cluster_config.py \
  server/tests/test_native_replica.py server/tests/test_native_transport.py \
  server/tests/test_native_cluster.py -q
```

Result: **93 passed**, 0 failed, 0 skipped. The `tc netem` five-window LAN/WAN
stability measurement was not executed: it requires network namespace /
traffic-control privileges unavailable to this user. The local-vs-WAN timeout
churn behavior is covered by the local delayed-peer test; T17 records the
full LAN/WAN validation status and limitations.

### 🧪 Acceptance column

- Profile validation and selection: passed by unit tests.
- LAN/WAN netem 5 x 60 s windows and p50/p99 recording: **not verified in this
  environment** (no `tc netem`/namespace privilege); explicit local-churn vs
  WAN-delay test passed. Full netem harness is covered by T17 and must be run
  on a privileged Linux test host before claiming acceptance.

### 📌 Open issues

- `sdcalctl probe` (optional RTT measurement suggesting a profile) will be
  added with the CLI in T15.

### 📘 Commits

- `feat: timeout profiles with netem stability tests`

## 🔐 T14 — Mutual TLS with project CA

Date: 2026-12-18
Branch: `main`, after T13 (`66f1384`)

### 📘 Changes

- Added `server/native/tls.py`:
  - self-signed project EC P-256 CA (CA key beside `tls_ca_file` with
    `.key` suffix);
  - one server+client certificate per replica, SAN derived from its
    `advertise_url` hostname or IP, reissue helper for rotation and an
    optional pair per API entry when configured;
  - private keys written with `0600` permissions and public certificates
    with `0644`; existing material is refused unless `overwrite=True`;
  - `create_server_ssl_context` requires a project client certificate;
  - `create_client_ssl_context` verifies the project CA and hostname and
    presents the configured client certificate.
- `NativeTransport` can load the CA/cert/key paths or receive an SSL context;
  it uses an `HTTPSHandler` with the project context and keeps sending
  `X-SDCAL-Internal-Token`. `build_replica` passes the cluster TLS paths.
- `NativeRaftCluster` / `PooledHttpClient` also support project TLS paths for
  HTTPS replica endpoints.
- `sdcal_replica` starts uvicorn with `ssl_cert_reqs=CERT_REQUIRED`,
  `ssl_ca_certs`, `ssl_certfile` and `ssl_keyfile` when started from
  `cluster.yaml`, validating certificate files before taking the DB lock.
- Added `server/cmd/sdcalctl.py` with `gen-certs --config PATH [--force]` and
  a `sdcalctl` console entry point. It prints paths only, never key contents.

### 🧪 Test-first sequence

`server/tests/test_mtls.py` was written first and failed because
`server.native.tls` did not exist; the CLI test then failed because
`server.cmd.sdcalctl` did not exist. Tests cover CA/cert generation, SAN and
extended key usage, restrictive key modes, valid CA+client cert round trip
with token header, missing client cert, unknown CA, expired client cert, SAN
mismatch, the CLI without key logging/overwrite refusal/`--force`, and a real
`sdcal_replica --config ... --id n0` process requiring client certificates
over HTTPS.

### 🧪 Verification

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest server/tests/test_mtls.py \
  server/tests/test_native_cluster.py server/tests/test_native_transport.py \
  server/tests/test_native_replica.py server/tests/test_cluster_config.py \
  server/tests/test_timeout_profiles.py -q
```

Result: **101 passed**, 0 failed, 0 skipped. The real replica integration
process test passed with mTLS required; no private key material appeared in
captured process output. No private keys or generated certificate material
were added to Git.

### 🧪 Acceptance column

- Valid CA accepted; unknown CA, missing client cert, expired cert and SAN
  mismatch rejected: passed.
- No private key logged or committed: passed (CLI and integration tests
  assert output has no private key material; only Python sources/tests are
  committed).
- `sdcalctl gen-certs`: passed.

### 📌 Open issues

- Full multi-host certificate distribution and rotation commands are part of
  T15/T19; the reusable reissue helper and `--force` option are in place.

### 📘 Commits

- `feat: mutual TLS between replicas with project CA`

## 📌 T15 — sdcalctl operator CLI

Date: 2026-12-18
Branch: `main`, after T14 (`d2ceca8`)

### 📘 Changes

- Added `server/native/ctl.py` with:
  - `validate_cluster`: requires 5 replicas (`n0..n4`), 3 APIs, project CA,
    CA key, per-replica certificates/keys, secrets and valid certificate
    validity/SANs; returns placement warnings when a host holds more than two
    replicas.
  - `up_host` / `down_host`: scope Docker or native actions to one placement
    host. Docker replicas run with `--restart unless-stopped`,
    `--network host`, `--no-healthcheck`, same-path read-only config/cert/
    secret bind mounts and a writable data-dir mount. Native startup records
    PIDs under the cluster directory and supports terminating them.
  - `docker_run_command`, `native_replica_command` and `systemd_unit`:
    render commands/unit without secret values.
  - `get_status` / `format_status`: query every replica and display leader,
    term, applied index, quorum and per-replica reachability/role views;
    supports project mTLS client context and internal token.
  - `rolling_restart`: followers first, leader last, one replica at a time;
    refuses a stop that would leave fewer than 3 healthy replicas and waits
    for target recovery before the next step.
  - `probe_cluster` / `suggest_profile`: measures RTT samples (p50/p99
    nearest-rank) and suggests `local`/`lan`/`wan`.
- Expanded `server/cmd/sdcalctl.py` with `validate`, `up`, `down`, `status`,
  `rolling-restart`, `gen-certs`, `probe` and `render --format systemd|
  docker-run|native-command`.
- Updated both native Dockerfiles to install `PyYAML>=6` so container
  entrypoints can load `cluster.yaml`. `docker_run_command` uses the image
  entrypoint and passes `--config PATH --id nX`.

### 🧪 Test-first sequence

`server/tests/test_sdcalctl.py` was written first and failed collection with
`ModuleNotFoundError: server.native.ctl`. After the initial module passed,
CLI subprocess tests for `validate`, `up`/`down` dry-run and `render` were
added and failed because the commands were not registered yet. Additional
tests for API-token list validation and the Docker image YAML dependency
failed before the corresponding fixes. Tests cover host-scoped actions,
secret-free rendering, status aggregation/formatting, follower-first dry-run
and executed rolling restart, quorum-loss refusal, probe statistics/profile
thresholds and CLI error exits.

### 🧪 Verification

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest \
  server/tests/test_sdcalctl.py server/tests/test_mtls.py \
  server/tests/test_cluster_config.py server/tests/test_timeout_profiles.py \
  server/tests/test_native_transport.py server/tests/test_native_cluster.py \
  server/tests/test_native_replica.py -q
```

Result: **112 passed**, 0 failed, 0 skipped (one third-party Starlette/httpx
deprecation warning). Full suite: **469 passed**, 0 failed, 0 skipped.

### 🧪 Acceptance column

- Unit tests with fake process runner and dry-run output: passed.
- Host-scoped `up`/`down`, restart policy, systemd unit and `docker run`
  rendering without secret exposure: passed.
- `status` shows leader, term, applied index and alive replicas from every
  replica view: passed (aggregate fake client; real multi-host status is
  covered by T17/T18).
- `rolling-restart` refuses when quorum would be lost and orders followers
  before the leader: passed.
- Real Docker/native multi-host deployment execution: **not run here**
  (deployment and data-volume mutation scripts are outside this validation
  session; T17/T18 own real environment results).

### 📌 Open issues

- Native `up` starts recorded processes; durable restart-on-failure for
  native hosts is provided by the rendered systemd unit (Linux) or service
  wrapper (Windows) documented in T19.
- T16 still needs to launch the 3 stateless API entries from the same
  `cluster.yaml`.

### 📘 Commits

- `feat: sdcalctl for validate, up, down, status and rolling restart`

## 🧩 T16 — Multi-host API configuration

Date: 2026-12-18
Branch: `main`, after T15 (`1638788`)

### 📘 Changes

- Added `ApiConfig` and `api_config_from_cluster` / `api_config_from_args` in
  `server/native/config.py`. An API entry selects its `bind` host/port,
  `profile` and optional API TLS cert/key, and receives all 5 replica
  `advertise_url` values plus the shared internal-token, API-tokens, auth
  secret and CA paths from `cluster.yaml`.
- Extended `server/cmd/sdcald.py` with `--config PATH` and
  `--api-id`/`--id api-N`:
  - applies `SDCAL_AUTH_SECRET`, `SDCAL_API_TOKENS` and
    `SDCAL_INTERNAL_TOKEN` from the YAML files for the serving lifetime and
    restores the previous environment afterward;
  - validates certificate/secret files before attaching the cluster;
  - connects to HTTPS replicas with the project CA and the API entry's
    client certificate/key, and serves HTTPS with the same cert/key when
    configured. HTTP replica entries remain supported without API TLS paths.
- Fixed `build_replica` / `transport_from_environment` so replicas started
  from `cluster.yaml` use the internal token file for outbound Raft RPCs as
  well as inbound authentication. This was found by the real integration
  test returning 401 on `/message` before the fix.
- Added `haproxy_config` and `caddy_config` in `server/native/ctl.py` plus
  `sdcalctl load-balancer --config PATH --format haproxy|caddy`. Both are
  documented as optional plain load-balancing plumbing, not consensus or
  failover, and print only API endpoints.
- Documented the client-side API URL list as `apis[].advertise_url` in
  `cluster.yaml` in `README.md` and `deploy/manual-deployment.md`. The
  offline-first UI was not changed.

### 🧪 Test-first sequence

`server/tests/test_api_config.py` was written first and failed collection
with `ImportError: cannot import name 'api_config_from_cluster'`. After the
configuration and CLI wiring passed, the load-balancer CLI test failed with
`invalid choice: 'load-balancer'` before that command was added. The real
5-replica + 3-API HTTPS integration test then failed because replica RPCs
received 401 responses; loading the internal token file in the replica
transport fixed it and the test passed.

### 🧪 Verification

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest \
  server/tests/test_api_config.py server/tests/test_sdcalctl.py \
  server/tests/test_mtls.py server/tests/test_cluster_config.py \
  server/tests/test_timeout_profiles.py server/tests/test_native_transport.py \
  server/tests/test_native_cluster.py server/tests/test_native_replica.py \
  server/tests/test_sdcald.py -q
```

Result: **131 passed**, 0 failed, 0 skipped (one third-party Starlette/httpx
warning). Full suite: **479 passed**, 0 failed, 0 skipped.

### 🧪 Acceptance column

- All 3 stateless APIs run from the same `cluster.yaml` in a real
  local-process integration test: 5 HTTPS replicas and 3 HTTPS APIs from one
  config all answer `/ready` with a leader and quorum. Passed.
- APIs serve the same data: a command written through `api-1` appears through
  `api-2` and `api-3`. Passed.
- Killing one API does not stop the others: after terminating `api-1`, the
  remaining two still answer `/ready` and serve the data. Passed.
- Client-side API URL list documented from `apis[].advertise_url`; optional
  HAProxy/Caddy output contains only API endpoints. Passed.
- Separate physical hosts for the 3 APIs: **not verified here**; local
  multi-process HTTPS validation only. T17/T18 own cross-host/OS validation.

### 📘 Commits

- `feat: multi-host API configuration`

## 🧪 T17 — Linux LAN/WAN validation with latency and partitions

Date: 2026-12-19
Branch: `main`, after T16 (`87e1960`)

> **Historical note (2026-12-27):** the `2-2-1` cells below were produced
> before strict placement was enforced. Current `sdcalctl validate` and
> `deploy/validate_multihost.py` accept only `1-1-1-1-1` for `lan`/`wan`
> (one replica per logical host and APIs on three distinct logical hosts); see
> T21. The "LAN"/"WAN" cells are **emulated profiles** applied with `tc netem`
> and `iptables` inside local Linux network namespaces on a single physical
> host, not a physical LAN/WAN or separate machines. The raw JSON outputs under
> `/tmp/opencode/t17-official/` are not in the repository and are no longer
> present in the current environment; only the recorded values in this log,
> the runbook and the architecture report remain.

### 📘 Changes

- Added `deploy/validate_multihost.py`, a Linux-only harness that builds real
  host network namespaces under `unshare -Urnm`, a bridge (`sdcal17br`), veth
  pairs, project-CA mTLS, internal-token authentication and two placements:
  `2-2-1` (3 hosts, up to 2 replicas per host) and `1-1-1-1-1` (5 hosts, one
  replica each).
- The harness runs actual `server.cmd.sdcal_replica` processes inside the
  namespaces and applies `tc qdisc netem` and `iptables DROP` faults from the
  root namespace. Each scenario records the executed commands and its own
  result in the output JSON.
- Implemented the T17 scenarios: host loss, minority partition, isolated
  leader, packet loss (1% on every host), WAN high latency (100 ms +/- 50 ms
  per direction with 1% loss), rolling restart, replica restart from its own
  SQLite DB, empty-data replacement via `InstallSnapshot`, no duplicate writes
  after recovery, and a continuous monitor asserting at most one leader per
  term. A filtered timeout probe checks that dropped packets fail with a
  connection timeout rather than hanging; this covers the case `SIGSTOP` does
  not exercise.
- Quiet windows require a stable leader identity and term in status snapshots
  and zero `term_changes` metrics. A transient local `leader_id=None` during a
  failed pre-vote counts in `leader_changes` but does not increment the term;
  this case is unit-tested and discussed below.
- Added `server/tests/test_multihost_validation.py` covering topology and
  placement, namespace/bridge/veth setup, netem/iptables command generation,
  generated mTLS certificates, scenario selection (high latency is WAN-only),
  CLI dry-run JSON, leader-per-term monitor, quiet-window transition handling
  and prerequisite/environment sanitization.

### 🧪 Test-first sequence

`server/tests/test_multihost_validation.py` covers the pure validation surface
before the real namespace matrix: plan/commands, certificates, scenario
filtering and monitoring. The quiet-window regression test was added after
the first official LAN run failed on `n3 leader_changes=2`; it reproduced a
non-term pre-vote local leader-view reset and asserted that term churn still
fails the window.

### 🧪 Verification

Unit tests:

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest \
  server/tests/test_multihost_validation.py -q
```

Result: **9 passed**, 0 failed, 0 skipped.

Official full-duration matrix (5 consecutive 60 s quiet windows, all scenarios,
run in parallel on the 12-core Linux host):

```bash
/tmp/opencode/sdcal-venv/bin/python -B deploy/validate_multihost.py \
  --distribution 2-2-1 --profile lan --scenarios all \
  --workdir /tmp/opencode/t17-official/2-2-1-lan/run \
  --output /tmp/opencode/t17-official/2-2-1-lan/results.json \
  --windows 5 --window-seconds 60
/tmp/opencode/sdcal-venv/bin/python -B deploy/validate_multihost.py \
  --distribution 2-2-1 --profile wan --scenarios all \
  --workdir /tmp/opencode/t17-official/2-2-1-wan/run \
  --output /tmp/opencode/t17-official/2-2-1-wan/results.json \
  --windows 5 --window-seconds 60
/tmp/opencode/sdcal-venv/bin/python -B deploy/validate_multihost.py \
  --distribution 1-1-1-1-1 --profile lan --scenarios all \
  --workdir /tmp/opencode/t17-official/1-1-1-1-1-lan/run \
  --output /tmp/opencode/t17-official/1-1-1-1-1-lan/results.json \
  --windows 5 --window-seconds 60
/tmp/opencode/sdcal-venv/bin/python -B deploy/validate_multihost.py \
  --distribution 1-1-1-1-1 --profile wan --scenarios all \
  --workdir /tmp/opencode/t17-official/1-1-1-1-1-wan/run \
  --output /tmp/opencode/t17-official/1-1-1-1-1-wan/results.json \
  --windows 5 --window-seconds 60
```

All four runs exited 0 with `result: passed`:

| Matrix cell | Total duration | `one-leader-per-term` sweeps / violations | Timeout probe |
| --- | --- | --- | --- |
| `2-2-1` LAN | 343.9 s | 1232 / 0 | 0.551 s of 0.55 s, `TimeoutError` |
| `2-2-1` WAN | 715.9 s | 1821 / 0 | 1.251 s of 1.25 s, `TimeoutError` |
| `1-1-1-1-1` LAN | 350.7 s | 1258 / 0 | 0.551 s of 0.55 s, `TimeoutError` |
| `1-1-1-1-1` WAN | 717.5 s | 1805 / 0 | 1.251 s of 1.25 s, `TimeoutError` |

All scenarios passed in every cell; `high-latency` ran in both WAN cells and
was skipped in LAN with `high-latency requires profile wan`. Notable observed
transitions (each from a real fault, healed with quorum intact):

| Scenario | `2-2-1` LAN | `2-2-1` WAN | `1-1-1-1-1` LAN | `1-1-1-1-1` WAN |
| --- | --- | --- | --- | --- |
| host-loss | host-a `n0,n1` lost; leader `n1` t1 -> `n4` t2 | host-b `n2,n3` lost; leader `n3` t1 -> `n0` t2 | host-a `n0` lost; leader `n0` t1 -> `n1` t2 | host-a `n0` lost; leader `n0` t1 -> `n4` t2 |
| minority-partition | host-a `n0,n1` isolated; leader remains `n4` | host-b `n2,n3` isolated; leader remains `n0` | host-a `n0` isolated; leader remains `n1` | host-a `n0` isolated; leader remains `n4` |
| isolated-leader | `n4` isolated; leader `n4` t2 -> `n1` t3 | `n0,n1` isolated; leader `n0` t2 -> `n2` t3 | `n1` isolated; leader `n1` t2 -> `n0` t3 | `n4` isolated; leader `n4` t2 -> `n2` t3 |
| rolling-restart | passed (9.1 s) | passed (23.3 s) | passed (15.8 s) | passed (24.3 s) |
| replica-restart | passed (1.6 s) | passed (4.5 s) | passed (1.6 s) | passed (3.2 s) |
| empty-data-replacement | passed (1.7 s, InstallSnapshot) | passed (6.0 s, InstallSnapshot) | passed (1.8 s, InstallSnapshot) | passed (8.8 s, InstallSnapshot) |
| no-duplicate-writes | passed (2.0 s) | passed (5.2 s) | passed (2.0 s) | passed (5.3 s) |

Five consecutive 60 s quiet-window results (metrics recorded per window and
per node; values below are the maxima across all 5 windows and all 5 replicas):

| Matrix cell / scenario | tick p50 max | tick p99 max | heartbeat-gap p50 max | heartbeat-gap p99 max | term changes |
| --- | --- | --- | --- | --- | --- |
| `2-2-1` LAN packet-loss (1%) | 14.05 ms | 303.23 ms | 119.23 ms | 489.63 ms | 0 |
| `2-2-1` WAN packet-loss (1%) | 373.06 ms | 1003.90 ms | 432.79 ms | 1642.40 ms | 0 |
| `2-2-1` WAN high-latency (100 +/- 50 ms, 1% loss) | 738.79 ms | 1705.54 ms | 816.93 ms | 4627.68 ms | 0 |
| `1-1-1-1-1` LAN packet-loss (1%) | 15.36 ms | 303.07 ms | 120.12 ms | 628.15 ms | 0 |
| `1-1-1-1-1` WAN packet-loss (1%) | 385.32 ms | 1003.71 ms | 444.70 ms | 1644.26 ms | 0 |
| `1-1-1-1-1` WAN high-latency (100 +/- 50 ms, 1% loss) | 764.28 ms | 1713.11 ms | 851.90 ms | 2657.55 ms | 0 |

One WAN high-latency window (`2-2-1`) recorded `leader_changes=2` with
`term_changes=0`: a follower reset its local `leader_id` during a failed
pre-vote and restored the same leader, with no new term and no second leader
status observed. The leader-per-term monitor recorded zero violations in all
runs, and all result JSON files were scanned to confirm they contain no
private keys, certificates or internal tokens.

### 🧪 Acceptance column

- Linux LAN/WAN validation with both distributions, netem loss/latency and
  iptables partitions: passed, commands and results recorded above.
- Dropped packets with connection timeouts (not only `SIGSTOP`): passed in
  minority-partition and isolated-leader probes.
- 5 consecutive 60 s quiet windows with p50/p99 recorded: passed for packet
  loss in all four cells and high latency in both WAN cells.
- At most one leader per term: passed with zero violations across all cells.
- Data recovery features (rolling/replica restart, empty replacement via
  InstallSnapshot, no duplicate writes): passed in all four cells.
- Windows local validation is T18 and was **not** run in T17.

### 📌 Open issues

- The harness requires rootless user/network namespace and `tc`/`iptables`
  privileges; it is intentionally Linux-only and is not run in unit CI.
- T18 owns Windows/Linux localhost validation; T19 owns the operations runbook
  and failure-model table derived from these results.

### 📘 Commits

- `test: linux lan/wan validation with latency and partitions`

## 🧪 T18 — Local deployment validation on Windows and Linux

Date: 2026-12-19
Branch: `main`, after T17 (`e93efec`)

### 📘 Changes

- Added Windows support to the native SQLite database lock in
  `server/native/lock.py`:
  - keeps `fcntl.flock` on POSIX and uses `msvcrt.locking(LK_NBLCK/LK_UNLCK)`
    on a one-byte region when `fcntl` is unavailable;
  - reports a clear missing-backend error (`requires fcntl or msvcrt`) if
    neither module exists;
  - maps Windows lock-busy errors (`EACCES`, `EDEADLK`) to
    `DatabaseLockError` with the same `database is already locked` message.
- Added a Windows-safe certificate writer fallback in `server/native/tls.py`:
  `_write_bytes` uses `os.fchmod` when available and falls back to
  `os.chmod` when it is absent.
- Extended `deploy/verify_cluster.py` with `--config cluster.yaml` local
  verification. The existing Docker verification path is unchanged. Local
  mode requires `host: localhost`, `bind: 127.0.0.1` and loopback
  `advertise_url` for 5 replicas and 3 APIs, checks mTLS replica `/health`,
  `/status` and token-protected `/metrics`, asserts one leader and matching
  terms/leader IDs, then checks all 3 HTTPS APIs' `/ready` and `/v1/status`
  with the configured token.
- Added `deploy/validate_local.py`, a Linux/Windows harness that generates the
  shared `cluster.yaml` with `host: localhost`, project-CA certificates and
  secret files, and verifies:
  - 5 native replicas launched through `sdcalctl up --runtime native`;
  - a second replica process on the same DB is refused by the SQLite lock;
  - all replica/API listeners bind loopback only (probed from a non-loopback
    local IPv4 address when one exists);
  - 3 HTTPS APIs launched with `--config ... --api-id api-N` serve writes and
    reads, and all APIs see the same leader;
  - killing the leader produces a new leader in a higher term with 4/5 alive;
  - restarting the killed replica from its own DB catches it up as a follower
    through the new leader's commit index, preserves both events, and passes
    SQLite `PRAGMA integrity_check`;
  - `sdcalctl status` reports 5/5 quorum and `verify_cluster.py --config`
    passes; APIs and replicas are cleaned up.
- Added `server/tests/test_local_validation.py` covering fake `msvcrt` lock
  behavior, missing-backend error, `fchmod` fallback, localhost YAML fixture,
  non-loopback rejection, leader-term extraction and the real integration
  harness. POSIX permission assertions are guarded on Windows; API/replica
  ports are checked closed after cleanup.

### 🧪 Test-first sequence

The non-integration tests for the `msvcrt` branch, TLS fallback, localhost
fixture and non-loopback rejection passed before the real harness ran. The
first real Linux integration run failed with
`timed out waiting for election of a new leader after leader kill`: the
harness read `status["term"]` from `/v1/status`, but native API status stores
each replica's term under `replicas[leader_id]["term"]`. Added `_leader_term`
(reading the nested leader term with top-level fallback), a unit test for it,
and integration assertions that the initial term is >= 1 and the new term is
strictly higher; the harness then passed.

### 🧪 Verification

Real Linux localhost harness (5 replicas + 3 HTTPS APIs, native runtime):

```bash
/tmp/opencode/sdcal-venv/bin/python -B deploy/validate_local.py \
  --workdir /tmp/opencode/t18-linux/run \
  --output /tmp/opencode/t18-linux/results.json
```

Result: **PASSED: Linux local validation** in 4.0 s, `result: passed`,
`os: Linux`, `python: 3.13.3`. Recorded checks:

| Check | Result |
| --- | --- |
| `cluster.yaml` topology | 5 replicas + 3 APIs, all `host: localhost`, `127.0.0.1` binds, loopback `advertise_url` |
| `sdcalctl validate` | exit 0; warning that one `localhost` host holds 5 replicas (expected for local mode) |
| 5 replicas healthy | true (mTLS `/health` on all 5) |
| Second writer refused | exit 2; `raft: database is already locked: .../n0.db.lock` |
| 5 replicas elect one leader | leader `n1`, term 1, 5/5 alive, quorum available |
| 3 HTTPS APIs ready | true (`api-1`, `api-2`, `api-3` with `--config`) |
| Leader kill and election | killed `n1` pid; new leader `n0`, term 2, 4/5 alive, quorum available |
| Replica restart recovery | restarted `n1` as follower of `n0`, term 2, `last_applied=2 >= target_commit=2`, `PRAGMA integrity_check=ok`; both events visible through all APIs |
| Loopback-only bind | checked from non-loopback `10.84.4.5`; all 8 connections refused (`ConnectionRefusedError`) |
| `sdcalctl status` | exit 0, `alive=5/5`, `quorum=yes` |
| `verify_cluster.py --config` | exit 0; verified 5 mTLS replicas, leader `n0` term 2, 3 APIs and leader agreement |
| Cleanup | `sdcalctl down` exit 0; no replica or API ports open |

Unit/integration tests:

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest \
  server/tests/test_local_validation.py server/tests/test_mtls.py \
  server/tests/test_sdcalctl.py server/tests/test_deploy_native.py \
  server/tests/test_cluster_config.py -q
```

Result: **74 passed**, 0 failed, 0 skipped. Full suite:
**495 passed**, 0 failed, 0 skipped (one third-party Starlette/httpx warning).

### 🧪 Acceptance column

- Linux localhost 5 replicas + 3 APIs with second-writer refusal, one leader,
  kill/restart recovery, `verify_cluster` pass and loopback-only binds:
  **verified** in the real native harness above.
- Shared `cluster.yaml` with `host: localhost`: **verified on Linux**;
  generated fixture and negative non-loopback test cover config validation.
- Windows support code (`msvcrt` lock branch, `os.chmod` TLS fallback) and
  Windows-portable tests are implemented, but **Windows actual execution is
  NOT VERIFIED here** (this environment is Linux; no Windows host / Docker
  Desktop). The fake-`msvcrt` and no-`fchmod` unit tests validate branch logic
  only, not the real Windows kernel/API behavior.
- Docker/Docker Desktop local topology: **not run here**; T18 acceptance allows
  native processes, which were used on Linux. Docker deployment scripts and
  data volumes were not touched.

### 📌 Open issues

- Run `deploy/validate_local.py` on a Windows host (native Python or Docker
  Desktop) and record the result to complete the Windows side of T18.
- T19 still needs the operations runbook and failure-model table.

### 📘 Commits

- `test: local deployment validation on windows and linux`

## 🛡️ T19 — Multi-host operations runbook and failure model

Date: 2026-12-19
Branch: `main`, after T18 (`805e52e`) and the shutdown fix (`d76379a`)

### 📘 Changes

- Added `deploy/operations-runbook.md` covering the operations required by
  T19 for the 5-replica / 3-API native deployment:
  - preflight (`gen-certs`, `validate`), per-host `up` and `status`;
  - add/replace a host: stop the old host with `sdcalctl down`, edit the
    replica's `host`/`data_dir` in `cluster.yaml` while keeping the replica ID,
    validate, start only the new host with an empty data directory and verify
    catch-up through `applied_index`;
  - backup and restore from one replica snapshot: authenticated
    `POST /snapshot` on a follower, consistent `sqlite3.Connection.backup`
    of `n4.db`, `PRAGMA integrity_check` and snapshot-row check, stop/restore
    `n4`, clear WAL/SHM, restart and verify replay of entries committed while
    it was down;
  - rolling upgrade with `sdcalctl rolling-restart` per host, including the
    quorum precheck, follower-before-leader ordering and recovery wait;
  - certificate rotation: leaf renewal under the existing CA with
    `generate_replica_certificate(..., overwrite=True)` plus a rolling
    restart, and planned-downtime full CA rotation (`gen-certs --force`,
    revalidate, restart of all replicas and APIs, client trust-store update);
  - monitoring with `GET /metrics` over mTLS plus
    `X-SDCAL-Internal-Token`, interpretation of every metrics field, T17
    quiet-window baselines and alerting suggestions;
  - a failure-model table matching the T17 scenarios and results (what
    survives/continues vs what stops/degrades, with observed leaders, terms,
    timeouts, durations and leader-per-term sweeps);
  - an explicit "Commands not executed in T19" section marking Docker/deploy
    scripts, Windows, SSH/systemd, network fault injection, probe/render/load
    balancer helpers, full-cluster restore and API-leaf standalone rotation
    as blocked or not executed.
- Linked the runbook from `deploy/manual-deployment.md` in the API entrypoint
  section.
- Added `server/tests/test_operations_runbook.py` verifying the required
  procedure sections, command forms, T17 scenario names, recorded evidence
  values, absence of PEM private-key/certificate material and the link from
  the deployment guide.
- Ops-safety fixes found while executing the runbook in commit `d76379a`:
  - `server/cmd/sdcald.py` and `server/cmd/sdcal_replica.py` now pass
    `timeout_graceful_shutdown=5` to uvicorn so idle keep-alive connections
    cannot block shutdown indefinitely;
  - `server/native/ctl.py` `SystemRunner.terminate` sends SIGTERM and waits
    until the process has exited (15 s timeout, polling with Linux `/proc`
    state check treating zombies as exited and Windows
    `OpenProcess`/`GetExitCodeProcess`), so a following `up` or
    `rolling-restart` cannot race the old SQLite lock holder;
  - added regression tests in `test_sdcalctl.py`, `test_sdcald.py` and
    `test_native_replica.py`.

### 🧪 Test-first sequence

- `server/tests/test_operations_runbook.py` failed with a missing
  `deploy/operations-runbook.md` before the runbook existed; after writing
  the runbook and link it passed (2 passed).
- During the real operations fixture, `rolling-restart` and starting a
  replica after `down` exposed `database is already locked` and unbounded
  shutdown on idle keep-alive connections. Regression tests for bounded
  graceful shutdown, waiting for graceful exit and refusing to return from
  `terminate` while the process is stuck were added in `d76379a` before
  re-running the fixture successfully.

### 🧪 Verification

Operations fixture (`/tmp/opencode/t19_ops.py`, work directory
`/tmp/opencode/t19-ops`):

- Ran initial `gen-certs`, `validate` and `up` for each logical host
  (`host-a`..`host-e`), `status` and an HTTPS `/v1/commands` write through
  the API (index 1).
- Called authenticated `GET /metrics` on `n0` with its client certificate and
  `X-SDCAL-Internal-Token`; response contained tick/tick_lock_wait/
  tick_lock_held/rpc_lock_wait/heartbeat_gap histograms plus `term_changes`,
  `leader_changes`, `term`, `leader_id`, `role`, `transport_errors` and
  `replica_id`.
- On follower `n4`: `POST /snapshot` returned `taken: true` with
  `snapshot_index: 1`; online `sqlite3.Connection.backup` produced
  `backup/n4-snapshot.db`; verification reported `PRAGMA integrity_check=ok`
  and snapshot row `(1, 1, 556)`. Wrote two events while `n4` was down
  (`applied_index` 2 and 3), stopped `n4` with `sdcalctl down`, replaced
  `n4.db` with the backup, cleared stale WAL/SHM, restarted and verified
  `n4` reached `applied_index=3 commit_index=3`.
- Wrote `ops-before-host-move` (index 4), stopped `host-b` (`n1`), edited
  `n1` to `host-f` with new empty data directory
  `.../data/n1-new-host`, validated, started only `host-f` and verified
  `n1` reached `applied_index=4` with `alive=5/5`, `quorum=yes`.
- Ran `rolling-restart` for all five active hosts (`host-a`, `host-c`,
  `host-d`, `host-e`, `host-f`), each exit 0 and cluster healthy afterwards.
- Reissued `n0` leaf certificate under the same CA (CA serial unchanged,
  leaf serial changed), rolling-restarted `host-a`, verified cluster healthy.
- Full CA rotation: stopped the three API processes and all five replicas,
  ran `gen-certs --force`, retained `validate` exit 0, restarted all five
  hosts and three APIs, wrote `ops-after-ca-rotation` (API response
  `applied_index: 5`), and verified all five replicas at
  `applied_index=6 commit_index=6`, `leader=n4 term=5 alive=5/5 quorum=yes`.
- Evidence log: `/tmp/opencode/t19-ops/evidence.log` ends cleanup `down`
  commands for all five hosts with exit 0 after printing
  `ALL T19 OPERATIONS COMMANDS EXECUTED`. That temporary log is not in the
  repository and is no longer present in the current environment; only the
  recorded summary in this log and in `deploy/operations-runbook.md` remains.

T17 failure-model evidence included in the runbook (recorded from
`/tmp/opencode/t17-official/summary.json`; that raw file is not in the
repository and is no longer present in the current environment):

- Four full matrix cells passed: `2-2-1` LAN (`343.9 s`), `2-2-1` WAN
  (`715.9 s`), `1-1-1-1-1` LAN (`350.7 s`), `1-1-1-1-1` WAN (`717.5 s`);
  `high-latency` skipped in LAN with `high-latency requires profile wan`.
- One-leader-per-term monitor sweeps/violations: `1232 / 0`, `1821 / 0`,
  `1258 / 0`, `1805 / 0`.
- Timeout probes bounded at `0.551 s` of `0.55 s` LAN and `1.251 s` of
  `1.25 s` WAN (`TimeoutError`).
- Packet-loss/high-latency quiet windows recorded zero term changes; one
  transient local `leader_changes=2`, `term_changes=0` without a second
  leader. Metrics baselines and scenario outcomes included in the runbook
  table match the official summary JSON.

Tests:

```bash
/tmp/opencode/sdcal-venv/bin/python -B -m pytest -o addopts="" -q \
  server/tests/test_operations_runbook.py server/tests/test_sdcalctl.py \
  server/tests/test_sdcald.py server/tests/test_native_replica.py \
  server/tests/test_local_validation.py
```

Result: **44 passed**, 0 failed, 0 skipped. Full suite:
**500 passed**, 0 failed, 0 skipped, 1 warning (third-party
Starlette/httpx deprecation).

### 🧪 Acceptance column

- Operations runbook covers add/replace host, backup/restore from one
  replica's snapshot, rolling upgrade, certificate rotation, `/metrics`
  monitoring and failure model matching T17: **verified** in
  `deploy/operations-runbook.md` and its documentation tests.
- Every documented safe command was executed once in the real Linux
  localhost native fixture (`/tmp/opencode/t19-ops/evidence.log`, no longer
  present; only this recorded summary remains); unsafe or unavailable commands
  are explicitly listed as not executed/blocked.
- T17 failure-model table matches the recorded T17 results: **verified**
  against the T17 summary recorded in this log (the raw
  `/tmp/opencode/t17-official/summary.json` is no longer present).
- **Not verified here / blocked:** Windows execution, Docker/Docker Desktop
  and compose/deploy scripts (`up.sh`, `down.sh`, `stop.sh`, `up-native.sh`,
  `test-cluster.sh`, Docker-mode `verify_cluster.py`, `--runtime docker`),
  real multi-machine SSH provisioning, installed systemd units, live
  `tc netem`/`iptables` fault injection (reused T17 records), full-cluster
  restore from one backup into all five replicas, standalone API-leaf
  rotation CLI, `POST /metrics/reset`, and `sdcalctl probe`/`load-balancer`/
  `render` live output.
- Data volumes and deployment scripts were not mutated; all fixture
  processes were cleaned up with `sdcalctl down`.

### 📌 Open issues

- Run the operations fixture/runbook on a Windows host and a Docker
  deployment when available to close those verification gaps.
- Full-cluster restore from a backup and CA rotation with live clients should
  be rehearsed in a staging environment before an emergency; the runbook
  documents them but T19 only executed the single-replica restore and local
  full CA rotation.
- There is no standalone CLI helper for rotating a single API leaf
  certificate; full CA rotation reissues API leaves.

### 📘 Commits

- `fix: bound graceful shutdown for safe rolling operations` (`d76379a`)
- `docs: multi-host operations runbook and failure model`

## 🔐 T20 — Security hardening and encryption at rest

Date: 2026-12-20
Branch: `main` at `4e9a040` plus uncommitted security changes

### 📘 Scope

- **Encryption at rest.** Added `pkg/security.py` with AES-256-GCM
  (`SDCE1` binary prefix, `enc:v1:` text prefix), random 96-bit nonces,
  per-context AAD, strict 32-byte key validation and atomic owner-only
  (`0600`) key-file creation. Raft SQLite storage encrypts log commands and
  snapshot blobs, enables `secure_delete`, rejects tampered ciphertext and
  still reads legacy plaintext rows/snapshots (rewritten encrypted on the
  next write). The Python `client/outbox.py` encrypts pending command
  payloads, stored errors, remote events and attendance with the same
  helper and migrates legacy plaintext rows on read.
- **Key configuration.** Keys are resolved from `SDCAL_DATA_ENCRYPTION_KEY`
  or `SDCAL_DATA_ENCRYPTION_KEY_FILE`; otherwise a `<db>.key` file is
  auto-provisioned beside the database. `deploy/up-native.sh` generates a
  shared key at `deploy/.secrets/data-encryption.key` (gitignored, mode
  `0600`) and mounts it read-only into every replica via
  `SDCAL_DATA_ENCRYPTION_KEY_FILE`. Documentation covers backing up the key
  with the database and the absence of automatic key rotation.
- **Ed25519 device keys and signatures.** `REGISTER_DEVICE_KEY` is a
  deterministic replicated FSM command (validated `did:<user>:<pubkey12>`
  binding, key-id collision checks, idempotent repeats), exposed as
  authenticated `POST /v1/keys`, replicated through the replica `/keys`
  endpoint and included in FSM snapshots/restore. The API verifies command
  signatures once a user has a registered key, rejects unregistered `did:`
  keys and supports `SDCAL_REQUIRE_SIGNATURES=1` for strict mode. The UI
  registers its local device key before draining the outbox.
- **Transport and API hardening.** `sdcald` now defaults to `127.0.0.1` and
  refuses plain HTTP on non-loopback binds unless TLS is configured or
  `SDCAL_ALLOW_INSECURE_HTTP=1` is explicitly set (the Docker reference
  deployment opts in on its private network). Replica `/status` now requires
  the internal token; only `/health` is public. `deploy/verify_cluster.py`
  and `deploy/validate_local.py` send the token. API/replica responses add
  security headers (nosniff, frame deny, no-referrer, no-store, permissions
  policy, HSTS over HTTPS), interactive docs/OpenAPI are disabled, request
  bodies are bounded (`SDCAL_MAX_REQUEST_BYTES=65536`,
  `SDCAL_REPLICA_MAX_REQUEST_BYTES=8 MiB`) and oversized requests return 413.
  `cluster.yaml` secrets are installed into API process memory instead of
  `os.environ`. `sdcalctl validate` no longer requires the CA private key at
  runtime. The auth rate limiter now evicts the oldest bucket instead of
  clearing all counters at the 10,000-key cap.
- **Password KDF.** New passwords use scrypt (N=2^14, r=8, p=1) with a
  `password_kdf` marker; legacy PBKDF2-SHA256 accounts still verify and the
  missing-account timing equalization uses the same scrypt work.
- **Documentation.** Updated `deploy/manual-deployment.md` and
  `deploy/operations-runbook.md` for endpoint authentication, hardening
  defaults, encryption keys, backup/restore key handling and CA-key
  distribution.

### 🧪 Test-first sequence

- Added `server/tests/test_encryption.py` covering authenticated encryption,
  key permissions, Raft log/snapshot at-rest encryption, legacy plaintext
  migration, tamper rejection and outbox encryption/migration.
- Added `server/tests/test_security_hardening.py` covering bounded rate
  limiter eviction, security headers and disabled docs, 413 payload limits,
  scrypt/legacy password verification, plain-HTTP validation and defaults,
  device-key registration/signature enforcement/strict mode and snapshot
  round-trip.
- Updated authentication, replica-auth, native-replica, `sdcald`,
  API/cluster and deployment tests for the new defaults, `/status` token,
  `/keys` surface, device-key UI docs and Docker data-key wiring.
- Full suite passed after the final documentation and build updates:
  **520 passed**, 0 failed, 0 skipped (1 third-party Starlette/httpx
  deprecation warning). `cd ui && npm run build` succeeded and `ui/dist/` was
  rebuilt. That 520-test count is the historical T20 baseline; the current
  T21 delivery suite is **541 passed** (519 non-integration + 22 integration)
  after `b0ee798` added the calendar share invitation tests.

### 📌 Not executed here

- Docker build/run and `deploy/up-native.sh` against real containers were not
  run; only the script behaviour was exercised with the fake Docker/curl
  fixture. The multi-host local validation fixture (`validate_local.py` /
  `validate_multihost.py`) and chaos scripts were not re-run. Data volumes
  and real data were not touched.

## 🧩 T21 — Architecture report, strict placement, quorum-confirmed reads and two-host-loss

Date: 2026-12-27 (evidence 2026-12-28 UTC)
Branch: `main` fast-forwarded to `b0ee798` plus uncommitted delivery changes

### 📘 Changes

- **Architecture report without Ray** (`docs/ARCHITECTURE_REPORT.md`, Spanish):
  five required sections — service and guarantees, architecture without Ray,
  per-component sheet, end-to-end operation, and two failures/recovery — with
  the Ray/native decision table, Python-vs-Go justification, library
  restrictions, 10-field experimental record and explicit limits (single
  physical host).
- **Quorum-confirmed reads.** `NativeRaftCluster.call_leader()` now requires
  a two-sweep stable leader with `quorum_available` and a recent
  `quorum_confirmed` from the leader; otherwise it raises
  `NoLeaderError("raft: leader has no confirmed quorum")` and the API returns
  HTTP 503. Covered by
  `test_native_cluster_rejects_leader_reads_without_quorum_confirmation`
  and the unconfirmed-quorum write/readiness tests.
- **Strict placement.** `ClusterConfig.placement_violations()` enforces one
  replica per logical host (`n0..n4`) and three APIs on three distinct logical
  hosts for `lan`/`wan`; `profile: local` keeps development co-location.
  `validate_cluster()` raises `CtlError` on violations. Tests in
  `test_cluster_config.py` and `test_sdcalctl.py`.
- **Harness.** `deploy/validate_multihost.py` now builds only `1-1-1-1-1`
  (rejects `2-2-1`), places APIs on `api-node-1..3`, and adds the
  `two-host-loss` scenario (link down + forced stop on the leader's host and
  one other host, write during the outage, recovery of both, state and unique
  `/sync` verification, continuous one-leader-per-term monitor).
- **Evidence (emulated LAN/WAN profiles).** `two-host-loss` executed with
  five network namespaces under `unshare -Urnm` and `tc netem` emulating the
  `lan`/`wan` profiles (not a physical LAN/WAN or multi-machine test):
  - LAN: lost `host-d`/`n3` (leader) + `host-a`/`n0`; new leader `n4` term 2;
    remaining `n1,n2,n4`; writes before/during 1/2; 9 monitor sweeps, 0
    violations; scenario 9.108 s, total 11.52 s; `passed`.
  - WAN: lost `host-b`/`n1` (leader) + `host-a`/`n0`; new leader `n3` term 2;
    remaining `n2,n3,n4`; writes before/during 1/2; 21 sweeps, 0 violations;
    scenario 17.984 s, total 23.397 s; `passed`.
  - Sanitized JSON: `docs/evidence/two-host-loss-lan.json` and
    `docs/evidence/two-host-loss-wan.json`; verified to contain no tokens,
    secrets, private keys or certificates.
- **Documentation.** `deploy/operations-runbook.md` and
  `deploy/manual-deployment.md` now state strict placement, quorum-confirmed
  reads (503 without quorum), the `two-host-loss` evidence and its
  single-physical-host limit; T17 `2-2-1` entries are marked historical.
- **Documentation audit (2026-12-28).** After the `b0ee798` fast-forward,
  claims were checked against the code and corrected: `lan`/`wan` are
  explicitly emulated profiles on one host (not physical LAN/WAN or separate
  machines); `/status` is token-protected and only `/health` is public;
  `validate` requires generated secrets/certificates per `gen-certs` and
  `up` waits for neither health nor lock; `propose` fails immediately without
  a leader and retries transport/non-success replies only; quorum-confirmed
  read endpoints and the `POST /v1/keys` route are listed; `PyYAML` is a
  declared dependency; metrics sample lists are unbounded in memory; raw
  T17/T19 artifacts are absent and only the recorded results remain.

### 🧪 Verification

- `/tmp/opencode/sdcal-venv/bin/python -m pytest -m "not integration"`:
  **519 passed**, 22 deselected (1 third-party Starlette/httpx warning).
- `/tmp/opencode/sdcal-venv/bin/python -m pytest -m integration`: **22
  passed**, 519 deselected (~3 min 58 s); total **541 passed, 0 failed**.
  `test_calendar_api_options_survive_two_replica_failures` was updated to
  accept the new pending calendar-share invitation from `b0ee798` before
  issuing `BUSY_UPDATE`.
- Scenario commands and results are recorded in the runbook and architecture
  report; raw run directories are under
  `/tmp/opencode/evidence-two-host-loss/`.
- Not executed: the full T17/T19 campaigns again; T17/T19/T20 results remain
  historical records.

### 📌 Open issues

- The five logical nodes and three API labels still run on one Linux physical
  host; physical-host failure tolerance is not claimed. No physical LAN/WAN
  or multi-machine deployment was tested: `lan`/`wan` are emulated profiles
  applied with `tc netem` on local namespaces.
- The broad statistical campaign, Ray/native comparison (`be70bbd`
  prototype), Phase 1 archive and AI disclosure remain for the final
  evaluation and oral defense.
