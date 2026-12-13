# Migration log

## T0 — Baseline

Date: 2026-12-13
Branch: `main` at `be70bbd` (T0 commit `5f1a9ce`)

### Environment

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

### Test baseline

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

### Deployment baseline

Deferred to **T0b** below: at T0 the Docker client was installed but the current
user could not access the Docker daemon:

```text
permission denied while trying to connect to the Docker API at unix:///var/run/docker.sock
```

The user was not in the `docker` group, so `./deploy/up.sh`,
`./deploy/verify_cluster.py`, `./deploy/caos-nivel2.sh` and
`./deploy/caos-any-two.sh` were **not run** at T0.

### Changes

- Added `docs/MIGRATION_LOG.md`.
- Added `/RAY_REMOVAL_HANDOFF.md` to `.gitignore` (local planning document).

No source code was changed in T0.

---

## T0b — Deployment baseline (Docker)

Date: 2026-12-13
Branch: `main`, after the T0 commit.

T0's acceptance is "baseline numbers recorded; no code changes". T0b is a
**separate** commit for the deployment baseline, because the reference
deployment turned out to be broken and needed a fix before it could be
measured.

### Access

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

### Bug found: Ray 2.61 enables token authentication by default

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

### Port exposure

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

### Verification results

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

### Incident after the chaos run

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

### Not run

- `./deploy/caos-any-two.sh` (36 pairs / 9 containers): not part of T0 and not
  requested; it is the T9 comparison point.
- UI (`npm run dev` / `npm run build`): unchanged in T0b.

### Changes

Deployment and documentation only; no `server/`, `pkg/`, `client/` or `ui/`
code was touched:

- `deploy/ray-head.sh`, `deploy/ray-worker.sh`, `deploy/up.sh`,
  `deploy/verify_cluster.py`: `RAY_AUTH_MODE=disabled`.
- `deploy/up.sh`: head ports bound to `127.0.0.1`.
- `pyproject.toml` and the three Dockerfiles: Ray pinned to `2.61.0`.
- `README.md`: Ray requirement now `2.61.0` and the reason it is pinned.
- `RAY_REMOVAL_HANDOFF.md` (gitignored): §10 and §14 record the auth default,
  the ghcr base-image workaround and the loopback binding.

### Open issues

- The Ray head is still a single point of failure, and the deployment assumes
  the host can hold six Ray processes.
- Native runtime does not exist yet; T1 starts with transport injection.
