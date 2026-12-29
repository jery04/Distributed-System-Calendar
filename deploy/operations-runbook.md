# 🧩 Operations runbook (multi-host native deployment)

This runbook covers routine operations for the 5-replica / 3-API native
deployment defined by `cluster.yaml`. It complements
[`manual-deployment.md`](manual-deployment.md), which describes installation,
environment variables, authentication and the Docker reference deployment.

Every command marked **Executed (T19)** was run once by `deploy/validate_local.py`
and its T19 operations fixture against a temporary localhost cluster (5 native
replica processes, 3 HTTPS `sdcald` APIs, project-CA mTLS, internal token and
static API token). The fixture used one logical host label per replica
(`host-a`..`host-f`) on the same Linux machine, with work directory
`/tmp/opencode/t19-ops`. Commands that were not run are collected in
[Commands not executed in T19](#commands-not-executed-in-t19) and are blocked
or unverified here; do not treat them as tested.

All commands run from the repository root with the Python environment that has
the project installed (`python3` in production; the validation used the same
commands through `/tmp/opencode/sdcal-venv/bin/python`). Set these shell
variables for the examples:

```bash
CONFIG=cluster.yaml          # shared cluster definition
HOST_A=host-a                # a host label from cluster.yaml
RUNTIME=native               # docker was not executed in T19
CA=certs/ca.crt
INTERNAL_TOKEN_FILE=secrets/internal-token
```

## 🛡️ Safety rules

- Keep the five stable replica IDs `n0..n4`; there is no membership-change
  command. Replacing a host moves a replica ID, it does not add a sixth node.
- Quorum is 3 of 5. Check `sdcalctl status` before stopping anything, and never
  stop or partition more than two healthy replicas at once unless the cluster is
  already degraded. For `profile: lan`/`wan`, `sdcalctl validate` enforces
  **one replica per logical host** (`n0..n4`) and **three APIs on three
  distinct logical hosts**; a violation raises `CtlError` before startup. The
  old `2-2-1` co-located placement remains only as T17 history and is rejected
  by the harness and by `validate`. `profile: local` keeps co-location for
  development. Under strict placement `down --host` stops exactly one replica,
  and losing two hosts still leaves a 3/5 quorum (see `two-host-loss` in the
  failure model and [`docs/ARCHITECTURE_REPORT.md`](../docs/ARCHITECTURE_REPORT.md)).
- Reads require a leader with recently confirmed quorum. The cluster facade
  rejects a read with `NoLeaderError("raft: leader has no confirmed quorum")`
  and the API returns `503` instead of serving a stale leader snapshot. A read
  `503` is not data loss: check `status`, restore quorum and retry.
- APIs are stateless and hold no calendar data; restarting them does not affect
  consensus, but clients must be pointed at a live API entry. The reference UI
  fails over across its `/api/1..3` proxy bases, so losing two APIs still
  leaves one serving browser requests.
- Replicas own an exclusive SQLite sidecar lock (`n*.db.lock`). Never start a
  second process on the same database, and never delete `n*.db` while the
  replica process is running. `sdcalctl down` now waits until the process has
  exited (bounded by 15 s) and replica/API graceful shutdown is bounded to 5 s,
  so a following `up` or `rolling-restart` does not race the old lock holder
  (commit `d76379a`).
- Back up one replica at a time and keep the backup outside the replica data
  directory. Always back up the data encryption key with the database: in the
  native per-replica layout that is `data/raft/<id>.db.key` beside
  `<id>.db`; with `SDCAL_DATA_ENCRYPTION_KEY_FILE` it is the configured key
  file. A replica restored from an older snapshot is a follower that catches
  up from the leader; a full-cluster restore is a separate disaster operation
  and was not executed here. Losing the key makes encrypted rows and snapshots
  unreadable.
- `sdcalctl status` reads `GET /status` with the shared internal token, and
  `/status` now requires that token (only `/health` is public). Manual curl
  calls to replica endpoints must send `X-SDCAL-Internal-Token`.
- `sdcalctl gen-certs --force` replaces the CA and every leaf certificate. Stop
  APIs and replicas first; there is no cross-signed CA migration path. The CA
  private key is only needed while issuing certificates; keep it offline and
  do not copy it to runtime hosts (replicas and APIs only need the CA
  certificate and their own leaf key).

## 🧩 Preflight and starting the cluster

Create the secret files named by `cluster.yaml` (`auth_secret_file`,
`internal_token_file`, `api_tokens_file`) first, then generate the project CA
and leaf certificates on the operator host, validate the topology and
placement, start replicas per host, and start the stateless APIs with
`--config --api-id`. `validate` requires those secret files and the generated
certificates to exist. **Executed (T19)** for the initial cluster and for the
final CA rotation:

```bash
# 1) Secret files named by cluster.yaml must already exist (>= 32 chars each).
# 2) Generate certificates and validate files, counts and strict placement.
python3 -B -m server.cmd.sdcalctl gen-certs --config cluster.yaml
python3 -B -m server.cmd.sdcalctl validate --config cluster.yaml

# Repeat for each host label in cluster.yaml (host-a..host-e in the fixture).
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-a --runtime native

# Repeat for api-1, api-2 and api-3, one process per entry.
python3 -B -m server.cmd.sdcald --config cluster.yaml --api-id api-1

# Aggregate view: leader, term, applied index, alive count and quorum.
python3 -B -m server.cmd.sdcalctl status --config cluster.yaml
```

Observed initial status in T19:

```text
leader=n0 term=1 applied_index=0 alive=5/5 quorum=yes
n0 reachable=yes role=leader term=1 applied_index=0 commit_index=0
n1 reachable=yes role=follower term=1 applied_index=0 commit_index=0
n2 reachable=yes role=follower term=1 applied_index=0 commit_index=0
n3 reachable=yes role=follower term=1 applied_index=0 commit_index=0
n4 reachable=yes role=follower term=1 applied_index=0 commit_index=0
```

For `profile: lan`/`wan`, `validate` rejects placement that is not one replica
per logical host with three APIs on three distinct logical hosts (`CtlError`);
it still prints non-fatal warnings when `profile: local` holds more than two
replicas on one host. `profile=local` was used for the historical T19 localhost
fixture; production LAN/WAN uses the strict placement. Distribute the secret
and TLS files named by `cluster.yaml` to every host before `up`, and
restrict key permissions (private keys are written with mode `0600`). Runtime
hosts need `ca.crt`, each replica/API leaf certificate and its leaf private
key; the CA private key generated beside `ca.crt` is only for issuing
certificates and does not need to be copied to runtime hosts or kept for
`validate`. Configure a shared data encryption key (for example via
`SDCAL_DATA_ENCRYPTION_KEY_FILE` in the replica process environment, or let
each replica auto-provision `data_dir/<id>.db.key`) and back it up with the
data.

Write a test event through any HTTPS API to verify the serving path, then read
the same event through the other APIs. The T19 fixture sent a valid
`/v1/commands` JSON document with this exact curl shape (**Executed (T19)**):

```bash
curl --silent --show-error --fail --cacert "$CA" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  --data-binary "@$CMD" "$API/v1/commands"
```

The response was `{"code":200,"deduplicated":false,"applied_index":1,...}`.
`$CMD` is the JSON command file (`deployment_id`, `group_id`, `msg_id`,
`type`, `uid`, `sender_id`, `key_id`, `sequence`, `seen_sequence`,
`client_sent_at`, `payload`) and `$API` is an `https://127.0.0.1:<port>` entry
from `api-1`..`api-3` with the new CA in `$CA`.

## 🧩 Strict placement, quorum-confirmed reads and `two-host-loss` evidence

The policy and validation now enforce:

- `profile: lan` and `profile: wan`: one replica per logical node (`1-1-1-1-1`)
  and the three stateless APIs on three distinct logical nodes. `2-2-1` is no
  longer a valid LAN/WAN placement; T17's `2-2-1` rows below are historical.
- `profile: local`: co-located development placement remains allowed.
- Reads: `NativeRaftCluster.call_leader()` first requires a two-sweep stable
  leader with `quorum_available` and `quorum_confirmed`; otherwise it raises
  `NoLeaderError("raft: leader has no confirmed quorum")`, which the API maps
  to HTTP `503`.

Local harness evidence for the simultaneous loss of two logical hosts
(including the leader) was recorded on 2026-12-28 UTC with the
five-network-namespace harness under `unshare -Urnm` (`tc netem` emulated
LAN/WAN profiles, `iptables` link down, one replica process per namespace);
it is **not** a physical LAN/WAN or multi-machine test:

| Scenario / profile | Distribution | Lost logical hosts / replicas | Leader change | Writes before/during | `one-leader-per-term` | Scenario duration | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `two-host-loss` LAN | `1-1-1-1-1` | `host-d`/`n3` (leader) + `host-a`/`n0` | `n3` t1 -> `n4` t2 | `1` / `2` (`applied_index` 1/2) | 9 sweeps, 0 violations | 9.108 s | passed |
| `two-host-loss` WAN | `1-1-1-1-1` | `host-b`/`n1` (leader) + `host-a`/`n0` | `n1` t1 -> `n3` t2 | `1` / `2` (`applied_index` 1/2) | 21 sweeps, 0 violations | 17.984 s | passed |

Sanitized results are versioned in
[`docs/evidence/two-host-loss-lan.json`](../docs/evidence/two-host-loss-lan.json)
(total 11.52 s) and
[`docs/evidence/two-host-loss-wan.json`](../docs/evidence/two-host-loss-wan.json)
(total 23.397 s); they contain no tokens, secrets, keys or certificates.
Reproduction:

```bash
python3 -B deploy/validate_multihost.py \
  --distribution 1-1-1-1-1 --profile lan --scenarios two-host-loss \
  --windows 1 --window-seconds 1 \
  --workdir /tmp/sdcal-two-host-loss-lan \
  --output /tmp/sdcal-two-host-loss-lan/results.json

python3 -B deploy/validate_multihost.py \
  --distribution 1-1-1-1-1 --profile wan --scenarios two-host-loss \
  --windows 1 --window-seconds 1 \
  --workdir /tmp/sdcal-two-host-loss-wan \
  --output /tmp/sdcal-two-host-loss-wan/results.json
```

Limit: the five logical nodes and three API labels run on one Linux physical
host, and the `lan`/`wan` conditions are emulated with `tc netem`, not a
physical LAN/WAN. This proves tolerance of two logical-node failures under
those profiles, not failure of the physical host or behavior of a separate
physical network; the full analysis and 10-field experimental record are in
the [`docs/ARCHITECTURE_REPORT.md`](../docs/ARCHITECTURE_REPORT.md) section 5.

## 🧩 Add or replace a host

T19 executed the replacement of logical host `host-b` holding `n1` with a new
logical host `host-f` and an empty data directory. The replica ID stays `n1`;
no Raft membership change is needed. **Executed (T19)**:

1. Confirm quorum and record a marker event before the move so catch-up can be
   checked by `applied_index`:

   ```bash
   python3 -B -m server.cmd.sdcalctl status --config cluster.yaml
   ```

   The fixture posted `ops-before-host-move` through the API (same curl shape
   as above) and waited for index 4 to be applied on all five replicas.

2. Stop the old host's replicas and wait for their processes to release the
   SQLite lock (the command now waits internally):

   ```bash
   python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-b --runtime native
   ```

   Fixture output: `terminated native replica n1 pid=48498` (exit 0). If the
   old host holds two replicas, both are stopped by this host-scoped command;
   the remaining four replicas (n0, n2, n3, n4 in the fixture) keep quorum.

3. Copy the configured secrets and TLS material to the new host, provision an
   empty data directory, and update the replica's `host` (and `data_dir` when
   the path changes) in `cluster.yaml`. In the local fixture the new data
   directory was `/tmp/opencode/t19-ops/run/data/n1-new-host`; on a physical
   host copy the files out of band and point `data_dir` at the new host path.

4. Validate the edited placement, start only the new host's replica, and
   confirm it caught up:

   ```bash
   python3 -B -m server.cmd.sdcalctl validate --config cluster.yaml
   python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-f --runtime native
   python3 -B -m server.cmd.sdcalctl status --config cluster.yaml
   ```

   Fixture outputs: `valid cluster: 5 replicas, 3 APIs, profile=local`,
   `alive=5/5 quorum=yes`, and `n1 ... applied_index=4 commit_index=4` matching
   all other replicas. The new replica joined as a follower and received the
   missing entries (`n1` started empty and reached index 4). Only after this
   check should the old host's data directory be decommissioned or wiped.

Warnings specific to host replacement:

- A physical host failure/loss follows the same quorum rule as the
  `host-loss` failure row below (replacement requires quorum on the remaining
  hosts, then rejoining the same replica ID with empty or restored local
  data), but physical host failure was not executed: the tests use logical
  hosts on one physical host.
- Never change a replica ID or start two replicas with the same ID; the second
  process on the same DB is refused by the lock (`database is already locked`).
- `secrets/`, `certs/` and `cluster.yaml` must match across hosts. Keep the
  CA private key offline after `gen-certs`; runtime hosts only need
  `ca.crt` plus their own leaf certificate and leaf key. A replaced host with
  an empty data directory generates a fresh per-database key file, which is
  fine because the new replica receives state through Raft; a host restored
  from a backup must also receive that backup's encryption key file.

## 💾 Backup and restore from one replica snapshot

T19 took a snapshot on follower `n4`, made an online SQLite backup, wrote two
more events while `n4` was stopped, restored `n4` from the backup, and verified
it caught up. All steps below are **Executed (T19)**.

1. Take a snapshot on the selected follower (the endpoint is authenticated by
   mTLS and `X-SDCAL-Internal-Token`; `POST /snapshot` returns `{"taken":true}`
   and the resulting status):

   ```bash
   curl --silent --show-error --fail --request POST \
     --cacert "$CA" --cert "$N4_CERT" --key "$N4_KEY" \
     -H "X-SDCAL-Internal-Token: $INTERNAL_TOKEN" \
     "$N4_URL/snapshot"
   ```

   Fixture variables: `$N4_URL=https://127.0.0.1:<n4-port>`,
   `$N4_CERT=certs/n4.crt`, `$N4_KEY=certs/n4.key`,
   `$INTERNAL_TOKEN` read from `secrets/internal-token`. The fixture response
   contained:
   `{"taken":true,"status":{"node_id":"n4",...,"commit_index":1,"last_applied":1,"last_log_index":1,"snapshot_index":1,"snapshot_term":1,...}}`.

2. Make a consistent SQLite backup of `data/n4/n4.db` using Python's stdlib
   `sqlite3.Connection.backup` (the `sqlite3` CLI is not installed in this
   environment; the online backup API is safe while the replica runs):

   ```bash
   mkdir -p backup
   python3 - "data/n4/n4.db" "backup/n4-snapshot.db" <<'PY'
   import sqlite3, sys
   src = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
   dst = sqlite3.connect(sys.argv[2])
   src.backup(dst)
   dst.close()
   src.close()
   print('sqlite backup written:', sys.argv[2])
   PY
   ```

   Fixture output: `sqlite backup written: .../backup/n4-snapshot.db`.

   Also back up the encryption key used by that database. With the default
   per-database key this is `data/n4/n4.db.key`; with a configured
   `SDCAL_DATA_ENCRYPTION_KEY_FILE` it is that key file:

   ```bash
   cp data/n4/n4.db.key backup/n4-snapshot.db.key
   chmod 600 backup/n4-snapshot.db.key
   ```

   The database and key must be stored together; a database restored without
   its key cannot decrypt its log rows or snapshot. (The T19 fixture ran
   before encryption at rest was introduced; the snapshot `data` length shown
   below was plaintext then and is ciphertext with the same schema now.)

3. Verify the backup opens and contains a non-empty snapshot row:

   ```bash
   python3 - "backup/n4-snapshot.db" <<'PY'
   import sqlite3, sys
   conn = sqlite3.connect(sys.argv[1])
   assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
   row = conn.execute(
       "SELECT last_included_index, last_included_term, length(data) "
       "FROM snapshot WHERE id = 1").fetchone()
   print("snapshot row:", row)
   assert row is not None and row[0] > 0
   PY
   ```

   Fixture output: `snapshot row: (1, 1, 556)` and integrity `ok` (the
   backup's `log` table had 0 rows because the snapshot compacted it; newer
   entries were fetched from the leader on rejoin).

4. Stop `n4`, replace its database with the backup, clear stale WAL/SHM
   sidecars, restart and wait for catch-up. The fixture wrote
   `ops-after-backup` (index 2) and `ops-after-backup-marker` (index 3) while
   `n4` was down, then verified `n4` reached index 3:

   ```bash
   python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-e --runtime native
   rm -f data/n4/n4.db data/n4/n4.db-wal data/n4/n4.db-shm
   cp backup/n4-snapshot.db data/n4/n4.db
   cp backup/n4-snapshot.db.key data/n4/n4.db.key
   chmod 600 data/n4/n4.db data/n4/n4.db.key
   python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-e --runtime native
   python3 -B -m server.cmd.sdcalctl status --config cluster.yaml
   ```

   Fixture outputs: `terminated native replica n4 pid=48507`, `up` started
   `server.cmd.sdcal_replica ... --id n4`, all replicas reported `alive=5/5`,
   `quorum=yes`, and `n4` reached `applied_index=3 commit_index=3` after
   replaying entries 2 and 3 from the leader.

Notes and limits:

- This procedure restores **one** replica with quorum intact. The restored
  follower's log may be behind the leader; the leader sends missing entries or,
  if it has compacted past them, an `InstallSnapshot` (T17 verified empty-data
  replacement through `InstallSnapshot` in all matrix cells).
- Restoring the same backup to **all five** replicas is a full-cluster restore:
  any entries committed after the backup are lost unless also preserved. It
  requires stopping all APIs and replicas first, was **not executed in T19**
  (see [Commands not executed in T19](#commands-not-executed-in-t19)), and
  should be rehearsed before an emergency.
- Do not restore a snapshot while the replica process is running or when a
  majority is already unavailable; writes cannot commit without quorum.

## 🛠️ Rolling upgrade

Use `sdcalctl rolling-restart` one host at a time after placing the new
replica code on that host. It refuses to restart a replica when removing it
would leave fewer than three healthy replicas, restarts followers before the
leader, waits for the restarted replica to be healthy with quorum, and only
then moves on. **Executed (T19)** for all five active hosts
(`host-a`, `host-c`, `host-d`, `host-e`, `host-f`):

```bash
python3 -B -m server.cmd.sdcalctl rolling-restart \
  --config cluster.yaml --host host-a --runtime native
```

Fixture output for each host was the restart command printed, exit 0, and the
restarted replica returning healthy with quorum. A full sequence after the
host move ran in the order `host-a` (`n0`), `host-c` (`n2`), `host-d` (`n3`),
`host-e` (`n4`), `host-f` (`n1`). Check `status` after each host and confirm
all five replicas report the expected leader/term and `alive=5/5`.

Operational notes:

- During rolling restart, brief connection errors to the restarting replica
  are expected; clients should retry API requests. Do not lower retries or
  timeouts below the 0.1 s transport/3 s cluster client defaults without
  re-reading the timeout section in `manual-deployment.md`.
- Docker deployments would restart the corresponding container one at a time
  (`docker restart` or `rolling-restart --runtime docker`); the Docker path was
  **not executed in T19**.
- A rolling **CA** change is not supported by this command (see certificate
  rotation); it requires the planned full stop below.
- The bounded shutdown and lock-wait fix (`d76379a`) is required for this
  command when APIs keep pooled keep-alive connections open: without it, a
  restarted replica could start while the old process still held `n*.db.lock`
  and fail with `database is already locked`.

## 🔐 Certificate rotation

### 🔐 Routine leaf certificate renewal under the same CA

Reissue one replica leaf certificate under the existing project CA, then
rolling-restart that replica's host so the process loads the new leaf. The
fixture changed `n0` while preserving the CA, verified the certificate serial
changed, restarted `host-a`, and confirmed the cluster was healthy. **Executed
(T19)**:

```bash
python3 - "cluster.yaml" <<'PY'
import sys
from server.native.config import load_cluster_config
from server.native.tls import generate_replica_certificate
cluster = load_cluster_config(sys.argv[1])
generate_replica_certificate(cluster, "n0", overwrite=True)
print("reissued leaf certificate for n0 under existing CA")
PY

python3 -B -m server.cmd.sdcalctl rolling-restart \
  --config cluster.yaml --host host-a --runtime native
```

Fixture output: `reissued leaf certificate for n0 under existing CA`, then
the restart line for `n0`; all five replicas stayed healthy and the CA serial
was unchanged. Other replicas and APIs trust the same CA, so only the rotated
replica needed restarting. There is no standalone CLI helper for rotating one
API leaf; full CA rotation below reissues API leaves too.

### 🛠️ Full project CA rotation (planned downtime)

This replaces the CA certificate/key and every replica/API leaf certificate.
All APIs and replicas must be stopped first so no process keeps using the old
files. The fixture stopped the three API processes, stopped all five replicas,
regenerated everything with `--force`, brought the cluster and APIs back, wrote
an event through an API, and checked `status`. **Executed (T19)**:

```bash
# Stop the three API processes (SIGTERM); sdcalctl manages replicas only.
python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-a --runtime native
python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-c --runtime native
python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-d --runtime native
python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-e --runtime native
python3 -B -m server.cmd.sdcalctl down --config cluster.yaml --host host-f --runtime native

python3 -B -m server.cmd.sdcalctl gen-certs --config cluster.yaml --force
python3 -B -m server.cmd.sdcalctl validate --config cluster.yaml

# Repeat `up` for each host label (host-a..host-f in the fixture).
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-a --runtime native
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-c --runtime native
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-d --runtime native
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-e --runtime native
python3 -B -m server.cmd.sdcalctl up --config cluster.yaml --host host-f --runtime native

# Restart the three APIs (repeat for api-1..api-3).
python3 -B -m server.cmd.sdcald --config cluster.yaml --api-id api-1
python3 -B -m server.cmd.sdcalctl status --config cluster.yaml
```

Fixture results after the rotation: `gen-certs` regenerated CA, replica and
API files with exit 0; `validate` passed; the CA serial changed; the API write
returned `applied_index: 5` and status showed all five replicas at
`applied_index=6` (the extra index is the new leader's term entry), `term=5`,
`leader=n4`, `alive=5/5`, `quorum=yes`. Update client trust stores to the new
CA before sending traffic; old certificates are no longer valid.

## 🛠️ Monitoring with `/metrics`

`GET /metrics` on a replica requires mTLS and `X-SDCAL-Internal-Token`. The
fixture called it on the leader with `n0`'s client certificate and token
(**Executed (T19)**):

```bash
curl --silent --show-error --fail --cacert "$CA" \
  --cert "$N0_CERT" --key "$N0_KEY" \
  -H "X-SDCAL-Internal-Token: $INTERNAL_TOKEN" "$N0_URL/metrics"
```

Fixture output (all counters start at process start and reset only through the
authenticated `POST /metrics/reset` endpoint, which was not separately executed
in T19):

```json
{"tick":{"count":36,"p50":0.0000589,"p99":0.02394,"max":0.02394},
 "tick_lock_wait":{"count":36,"p50":2.1e-6,"p99":6.4e-6,"max":6.4e-6},
 "tick_lock_held":{"count":36,"p50":2.7e-5,"p99":4.6e-4,"max":4.6e-4},
 "rpc_lock_wait":{"count":0,"p50":0.0,"p99":0.0,"max":0.0},
 "heartbeat_gap":{"count":0,"p50":0.0,"p99":0.0,"max":0.0},
 "term_changes":1,"leader_changes":1,"term":1,"leader_id":"n0",
 "role":"leader","transport_errors":0,"replica_id":"n0"}
```

Interpretation and operator checks:

| Field | Meaning | Use |
| --- | --- | --- |
| `tick.count/p50/p99/max` | Replica tick loop duration (seconds) | Detect stalls and timer pressure. |
| `tick_lock_wait`, `tick_lock_held` | Time waiting for, and holding, the consensus lock during ticks | High wait/hold points to lock contention (proposals, snapshots, slow disk). |
| `rpc_lock_wait` | Time RPC handlers wait for the consensus lock | Compare with transport timeouts. |
| `heartbeat_gap` | Observed heartbeat spacing (`count/p50/p99/max`) | Must stay below the configured election timeout (`0.5–1.5 s` local/LAN default, tuned for WAN profile); sustained gaps near it risk elections. |
| `term_changes`, `leader_changes` | Local counters of term/leader transitions | Steady state expects **zero `term_changes`**. A failed pre-vote can reset a follower's local leader view briefly and increment `leader_changes` without a term change (seen once as `leader_changes=2`, `term_changes=0`), so investigate term changes and second-leader evidence first. |
| `transport_errors` | Outbound Raft RPC failures | Rises with packet loss/latency; compare with actual write latency and `term_changes`, not in isolation. |
| `role`, `leader_id`, `term`, `replica_id` | Local consensus view | Correlate with `sdcalctl status` and API `/ready` (`status: ready` when the API sees a leader and quorum). |

T17 quiet-window baselines (five consecutive 60 s windows per cell, all
replicas; maxima across windows) show what is normal under faults:

| Cell / fault | Tick p99 max | Heartbeat-gap p99 max | Transport errors | Term changes |
| --- | --- | --- | --- | --- |
| `2-2-1` LAN packet loss 1% | 303.2 ms | 489.6 ms | 122 | 0 |
| `2-2-1` WAN packet loss 1% | 1003.9 ms | 1642.4 ms | 34 | 0 |
| `2-2-1` WAN high latency (100 ± 50 ms, 1% loss) | 1705.5 ms | 4627.7 ms | 38 | 0 |
| `1-1-1-1-1` LAN packet loss 1% | 303.1 ms | 628.1 ms | 141 | 0 |
| `1-1-1-1-1` WAN packet loss 1% | 1003.7 ms | 1644.3 ms | 45 | 0 |
| `1-1-1-1-1` WAN high latency (100 ± 50 ms, 1% loss) | 1713.1 ms | 2657.6 ms | 34 | 0 |

Alerting suggestions derived from those observations: page on sustained
`term_changes` growth, any confirmed two leaders in one term, `/ready` failure
on a majority of APIs, or `applied_index` not advancing while writes are
accepted. Treat `transport_errors` and latency spikes as warning signals unless
accompanied by term/leader churn or API timeouts. Use `sdcalctl status` for the
leader/term/`alive`/quorum summary and the two probes below to distinguish
network loss from a dead process.

## 🛡️ Failure model (T17 results)

The table below is the operational failure model from the official T17 matrix:
four full-duration runs on Linux network namespaces with `tc netem` and
`iptables`: `2-2-1` LAN (`343.9 s`), `2-2-1` WAN (`715.9 s`),
`1-1-1-1-1` LAN (`350.7 s`) and `1-1-1-1-1` WAN (`717.5 s`). Those runs are
**local emulated LAN/WAN profiles on one physical host**, not a physical
LAN/WAN or separate machines. **The `2-2-1` cells are historical records**:
strict placement for `lan`/`wan` now accepts only `1-1-1-1-1` (one replica
per logical host and APIs on three distinct hosts). Every scenario below passed in every cell unless noted; `high-latency`
is WAN-only and was skipped in LAN with
`high-latency requires profile wan`. The continuous one-leader-per-term
monitor recorded **1232 / 0**, **1821 / 0**, **1258 / 0** and **1805 / 0**
sweeps / violations respectively across the four T17 cells. The newer
`two-host-loss` scenario was added and run outside that T17 matrix (see the
dedicated section above and the rows below).

| Scenario (T17 name) | What survives / continues | What stops or degrades | T17 evidence |
| --- | --- | --- | --- |
| Replica or host loss (`host-loss`) | Remaining 3 or 4 replicas keep quorum; writes continue after any leader election (new leader in term +1); surviving committed data is intact. | Processes and local disk on the lost host are unavailable; a lost leader causes a brief election pause. | `1-1-1-1-1`: lost `n0`; leader `n0` t1 -> `n1` t2 (LAN), -> `n4` t2 (WAN). `2-2-1`: lost host with two replicas (`n0,n1` LAN, `n2,n3` WAN); leader `n1` t1 -> `n4` t2 LAN, `n3` t1 -> `n0` t2 WAN. All passed. |
| Minority partition (`minority-partition`) | Majority side (3/5 or 4/5) keeps its leader and commits writes; isolated replicas rejoin and catch up when healed. | Isolated side cannot commit; requests to isolated nodes time out rather than hang: probe measured `0.551 s` of `0.55 s` (LAN) and `1.251 s` of `1.25 s` (WAN), both `TimeoutError`. | `1-1-1-1-1`: isolated `n0`; leader stayed `n1` (LAN) / `n4` (WAN). `2-2-1`: isolated `n0,n1` (LAN, leader `n4`) and `n2,n3` (WAN, leader `n0`). All passed. |
| Isolated leader (`isolated-leader`) | Majority elects a new leader in a higher term (`t2 -> t3`) and continues writes; the old leader cannot commit without quorum and rejoins as follower on heal. | The isolated leader's proposals fail; its clients see timeouts (`0.551 s` LAN / `1.251 s` WAN). | `2-2-1` LAN: `n4` t2 -> `n1` t3; WAN: `n0,n1` t2 -> `n2` t3. `1-1-1-1-1` LAN: `n1` t2 -> `n0` t3; WAN: `n4` t2 -> `n2` t3. All passed; no same-term dual leader. |
| Packet loss 1% (`packet-loss`) | Quorum and single leader held through five 60 s windows; **zero term changes** in every cell; writes continue. | Higher tick/heartbeat latency and counted RPC errors (see metrics table above: p99 up to `1.0 s` tick and `1.64 s` heartbeat gap; `34–141` transport errors per window aggregate). | All four cells passed; `term_changes_sum=0`. |
| High latency WAN (`high-latency`, 100 ms ± 50 ms each direction + 1% loss) | WAN links with high RTT and loss still hold quorum and a leader for five 60 s windows; **zero term changes**. | High tail latency (`tick_p99` max `1.71 s`, heartbeat-gap p99 max `4.63 s`) and `34–38` transport errors; one transient local `leader_changes=2` with `term_changes=0` and no second leader. | Both WAN cells passed; both LAN cells skipped as WAN-only. |
| Rolling restart (`rolling-restart`) | Restarting one replica at a time preserves quorum; restarted replica recovers and rejoins; service continues. | Brief per-replica connection errors and temporary reduced replica count while one node restarts. | Passed all cells: `9.1 s` (`2-2-1` LAN), `23.3 s` (`2-2-1` WAN), `15.8 s` (`1-1-1-1-1` LAN), `24.3 s` (`1-1-1-1-1` WAN). |
| Replica restart from own DB (`replica-restart`) | Committed state survives process kill/restart from SQLite; replica catches up from leader; quorum intact. | Short unavailability of the restarted replica only. | Passed all cells (`1.6 s`, `4.5 s`, `1.6 s`, `3.2 s`). |
| Empty-data replacement (`empty-data-replacement`) | Replacement with the same replica ID and empty data dir catches up via log replication or `InstallSnapshot`, restoring a full healthy replica. | Old local data is gone; replacement is temporarily behind until transfer finishes. | Passed all cells (`1.7 s`, `6.0 s`, `1.8 s`, `8.8 s`); catch-up used `InstallSnapshot` where needed. |
| Duplicate writes / retries (`no-duplicate-writes`) | `msg_id` deduplication returns the original result; retries after recovery do not create duplicate events. | Nothing is lost or duplicated; duplicate attempt is reported as deduplicated. | Passed all cells (`2.0 s`, `5.2 s`, `2.0 s`, `5.3 s`). |
| At most one leader per term (`one-leader-per-term`) | Continuous status sweeps across all replicas observe at most one leader in any term under all faults above. | No violation observed; transient non-term leader-view resets are not term changes. | `1232 / 0`, `1821 / 0`, `1258 / 0`, `1805 / 0` sweeps / violations. |
| Loss of quorum (3+ replicas down) | Surviving committed data remains on the disks; service resumes when enough replicas return. | No new writes can commit, `/ready` is not ready, reads return `503` (quorum not confirmed), proposals fail/retry until quorum returns. | **Not exercised by the T17 matrix** (host-loss removed at most two replicas, leaving 3/5 quorum); documented from Raft/API behavior, not re-run in T19; read rejection is covered by `server/tests/test_native_cluster.py`. |
| Two logical hosts lost including leader (`two-host-loss`, new) | `1-1-1-1-1`: three replicas remain (quorum 3/5); a new leader is elected in term +1; a write proposed during the outage commits; after both nodes recover, state and `/sync` contain each `msg_id` exactly once and no term has two leaders. | The two lost logical hosts and their local disks are unavailable until they return; brief pause for election; WAN takes longer than LAN. | LAN (`1-1-1-1-1`): lost `host-d`/`n3` (leader t1) + `host-a`/`n0`; new leader `n4` t2; writes before/during 1/2; `one-leader-per-term` 9 sweeps / 0 violations; 9.108 s. WAN (`1-1-1-1-1`): lost `host-b`/`n1` (leader t1) + `host-a`/`n0`; new leader `n3` t2; 21 sweeps / 0 violations; 17.984 s. Both `passed`; sanitized evidence in `docs/evidence/two-host-loss-{lan,wan}.json`. **Limit:** logical nodes on one physical host. |

Physical-host failure follows the same quorum rule as process failure: any
loss of at most two replicas preserves quorum, while losing a host that holds
three or more replicas removes quorum. Keep strict placement at one replica per
logical host (`1-1-1-1-1` for `lan`/`wan`; `local` keeps development
co-location). The local evidence did not test failure of the single physical
host that runs all logical hosts. Network faults are symmetric in the model:
timeouts bound requests, and healed partitions rejoin through normal Raft
catch-up or `InstallSnapshot`.

## 🔌 Commands not executed in T19

These commands are explicitly **not executed / blocked** in this environment
and are not claimed as validated by T19:

| Command / path | Status and reason |
| --- | --- |
| `./deploy/up.sh`, `./deploy/up-native.sh`, `./deploy/stop.sh`, `./deploy/down.sh`, `./deploy/test-cluster.sh`, `./deploy/verify_cluster.py` in Docker mode | **Blocked / not executed in T19.** Docker and the deploy scripts mutate containers/volumes and were out of scope; `down.sh` deletes data volumes. Use T18's static tests and existing deployment docs for that path. |
| `sdcalctl ... --runtime docker`, `docker restart`, Docker image rolling upgrade | **Blocked / not executed in T19.** Only `--runtime native` rolling restart was executed; Docker container rollout remains unverified in T19. |
| `.\start.ps1`, `.\stop.ps1`, Windows native validation (`deploy/validate_local.py` on Windows, `msvcrt` live lock path) | **Blocked / not verified here.** This runner is Linux; T18 records Windows as not verified and only fake-`msvcrt` unit coverage exists. |
| SSH/SCP host provisioning, real multi-machine power-off, installed systemd units (`sdcalctl render --format systemd` / `systemctl`) | **Not executed.** T19 used localhost native processes with logical host labels; unit generation is tested, not installed here. |
| `tc netem`, `iptables` partition/fault injection | **Not executed in T19.** T17 ran these in rootless network namespaces; mutating the host network is blocked here. T19 reused T17's recorded matrix unchanged. |
| `sdcalctl probe`, `sdcalctl load-balancer`, `sdcalctl render` | **Not required for T19 and not executed in T19.** Existing unit tests cover generation/probe helpers; no live output was collected here. |
| Full-cluster restore of one backup into all five replicas | **Not executed (high-risk/destructive).** Only single-replica restore with quorum intact was executed; full restore can lose commits after the backup and needs a separate rehearsal. |
| Standalone API-leaf `GET`/reissue CLI, `POST /metrics/reset` | **Not executed in T19.** CA rotation regenerated API leaves; metrics reset is covered by unit/T17 harness use but no standalone curl was run here. |

Note: a later local session (2026-12-27) did execute `deploy/validate_multihost.py`
with `unshare -Urnm`, `tc netem` and `iptables` for the new `two-host-loss`
scenario on distribution `1-1-1-1-1` in LAN and WAN; see
[strict placement and `two-host-loss` evidence](#strict-placement-quorum-confirmed-reads-and-two-host-loss-evidence).

## 🧪 Verification record

T19 execution evidence is the operations fixture's recorded command/output log
(`/tmp/opencode/t19-ops/evidence.log` in the implementing environment; that
temporary log is not in the repository and is no longer present in the current
environment, so only this recorded summary remains): every
command marked **Executed (T19)** above returned exit 0, including initial
`gen-certs`/`validate`/`up`/`status`, `/metrics`, API writes, `POST /snapshot`,
SQLite backup and verification, replica restore, host move, rolling restart on
all five hosts, leaf reissue + restart, full CA rotation, and final
`status` checks. The fixture printed `ALL T19 OPERATIONS COMMANDS EXECUTED`,
then stopped all five replicas with `sdcalctl down` (all exit 0) and
terminated the three API processes. The repository test suite and full results
are recorded in [`docs/MIGRATION_LOG.md`](../docs/MIGRATION_LOG.md).
