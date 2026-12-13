# Migration log

## T0 — Baseline

Date: 2026-12-13
Branch: `main` at `be70bbd`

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

Not verified: the Docker client is installed, but the current user cannot access the Docker daemon:

```text
permission denied while trying to connect to the Docker API at unix:///var/run/docker.sock
```

The user is not in the `docker` group. Therefore these were **not run**:

```bash
./deploy/up.sh
./deploy/verify_cluster.py
./deploy/caos-nivel2.sh
./deploy/caos-any-two.sh
```

They remain unverified until a host with Docker is available.

### Changes

- Added `docs/MIGRATION_LOG.md`.
- Added `/RAY_REMOVAL_HANDOFF.md` to `.gitignore` (local planning document).

No source code was changed in T0.

### Open issues

- Docker-based deployment and chaos verification are pending until the user gets access to the Docker socket.
- Native runtime does not exist yet; T1 starts with transport injection.
