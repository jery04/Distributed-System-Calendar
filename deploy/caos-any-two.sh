#!/usr/bin/env bash
# Verifica todos los pares de fallo del despliegue nativo de referencia
# (8 contenedores: 5 réplicas Raft y 3 APIs).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPLICAS="${SDCAL_REPLICAS:-5}"
APIS="${SDCAL_APIS:-3}"

log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
# Describe what log does.
# 0. Execute the function flow
fail() { printf '\033[31mFALLO: %s\033[0m\n' "$*" >&2; exit 1; }
# Describe what fail does.
# 0. Execute the function flow

[ "$REPLICAS" = "5" ] || fail "la prueba requiere exactamente 5 réplicas"
[ "$APIS" = "3" ] || fail "la prueba requiere exactamente 3 APIs"
[ -n "${SDCAL_API_TOKENS:-}" ] || fail "configura SDCAL_API_TOKENS"

ALICE_TOKEN="$(python3 -c 'import json,os; value=json.loads(os.environ["SDCAL_API_TOKENS"])["alice"]; print(value[0] if isinstance(value,list) else value)')"
[ -n "$ALICE_TOKEN" ] || fail "no se encontró un token para alice"
AUTH_HEADER="Authorization: Bearer $ALICE_TOKEN"
RUN_ID="pair-$(date +%s)-$$"

CONTAINERS=()
for index in $(seq 1 "$REPLICAS"); do
  CONTAINERS+=("sdcal-replica-$index")
done
for index in $(seq 1 "$APIS"); do
  CONTAINERS+=("sdcal-api-$index")
done

restore_all() {
# Describe what restore_all does.
# 0. Execute the function flow
  for container in "${CONTAINERS[@]}"; do
    docker start "$container" >/dev/null 2>&1 || true
  done
}
trap restore_all EXIT

status_json() {
# Describe what status_json does.
# 0. Execute the function flow
  curl -fsS -H "$AUTH_HEADER" "$API_URL/v1/status"
}
replica_count() {
# Describe what replica_count does.
# 0. Execute the function flow
  status_json | python3 -c 'import json,sys; print(json.load(sys.stdin).get("alive_replicas", 0))' 2>/dev/null
}
leader_count() {
# Describe what leader_count does.
# 0. Execute the function flow
  status_json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(sum(r.get("role") == "leader" for r in d.get("replicas", {}).values()))' 2>/dev/null
}
have_replicas() { [ "$(replica_count)" = "$1" ]; }
# Describe what have_replicas does.
# 0. Execute the function flow
have_single_leader() { [ "$(leader_count)" = "1" ]; }
# Describe what have_single_leader does.
# 0. Execute the function flow
ready() {
# Describe what ready does.
# 0. Execute the function flow
  curl -fsS "$API_URL/ready" >/dev/null
}
wait_for() {
# Describe what wait_for does.
# 0. Execute the function flow
  local timeout="$1"
  shift
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}
choose_api() {
# Describe what choose_api does.
# 0. Execute the function flow
  local first="$1"
  local second="$2"
  for index in $(seq 1 "$APIS"); do
    local candidate="sdcal-api-$index"
    if [ "$candidate" != "$first" ] && [ "$candidate" != "$second" ]; then
      API_URL="http://localhost:$((8080 + index))"
      return 0
    fi
  done
  return 1
}
expected_replicas() {
# Describe what expected_replicas does.
# 0. Execute the function flow
  local first="$1"
  local second="$2"
  local down=0
  [[ "$first" == sdcal-replica-* ]] && down=$((down + 1))
  [[ "$second" == sdcal-replica-* ]] && down=$((down + 1))
  echo $((REPLICAS - down))
}
verify_event_sync() {
# Describe what verify_event_sync does.
# 0. Execute the function flow
  local uid="$1"
  local response
  response="$(curl -fsS -H "$AUTH_HEADER" \
    "$API_URL/v1/sync?since=0&limit=1000")" || return 1
  printf '%s' "$response" | python3 -c \
    'import json,sys; d=json.load(sys.stdin); uid=sys.argv[1]; assert uid in d.get("snapshot", {}).get("events", {}), "event missing from authorized sync snapshot"' \
    "$uid"
}
send_command() {
# Describe what send_command does.
# 0. Execute the function flow
  local pair_number="$1"
  local suffix="$2"
  local type="$3"
  local uid="$4"
  local sequence="$5"
  local payload="$6"
  local expected_dedup="${7:-}"
  local body
  local response
  body="$(python3 - "$RUN_ID" "$pair_number" "$suffix" "$type" "$uid" "$sequence" "$payload" <<'PY'
import json
import sys

run_id, pair, suffix, kind, uid, sequence, payload = sys.argv[1:8]
print(json.dumps({
    "deployment_id": "dep1",
    "group_id": "team",
    "msg_id": f"{run_id}-p{pair}-{suffix}",
    "type": kind,
    "uid": uid,
    "sender_id": "alice",
    "key_id": "key1",
    "sequence": int(sequence),
    "seen_sequence": 0,
    "client_sent_at": "2026-11-22T00:00:00Z",
    "payload": json.loads(payload),
}))
PY
)" || return 1
  response="$(curl -fsS -X POST "$API_URL/v1/commands" \
    -H "$AUTH_HEADER" \
    -H 'Content-Type: application/json' \
    -d "$body")" || return 1
  printf '%s' "$response" | python3 -c \
    'import json,sys
d=json.load(sys.stdin)
assert d.get("code") == 200, d
if sys.argv[1] == "deduplicated":
    assert d.get("deduplicated") is True, d' "$expected_dedup"
}
write_and_check() {
# Describe what write_and_check does.
# 0. Execute the function flow
  local pair_number="$1"
  local uid="alice:${RUN_ID}-${pair_number}"
  local group_uid="${uid}-group"
  local base_epoch offset
  local start end group_start group_end counter_start counter_end
  local busy_start busy_end busy_query_start busy_query_end
  base_epoch="$(date -u -d '2030-01-01T00:00:00Z' +%s)"
  # Every pair needs its own windows: the events stay in the state machine, and
  # reusing one window would make every event after the first collide with the
  # organizer's own calendar (409 organizer_schedule_conflict).
  offset=$((base_epoch + pair_number * 86400))
  start="$(date -u -d "@$offset" '+%Y-%m-%dT%H:%M:%SZ')"
  end="$(date -u -d "@$((offset + 3600))" '+%Y-%m-%dT%H:%M:%SZ')"
  group_start="$(date -u -d "@$((offset + 7200))" '+%Y-%m-%dT%H:%M:%SZ')"
  group_end="$(date -u -d "@$((offset + 10800))" '+%Y-%m-%dT%H:%M:%SZ')"
  counter_start="$(date -u -d "@$((offset + 14400))" '+%Y-%m-%dT%H:%M:%SZ')"
  counter_end="$(date -u -d "@$((offset + 18000))" '+%Y-%m-%dT%H:%M:%SZ')"
  busy_start="$(date -u -d "@$((offset + 21600))" '+%Y-%m-%dT%H:%M:%SZ')"
  busy_end="$(date -u -d "@$((offset + 25200))" '+%Y-%m-%dT%H:%M:%SZ')"
  busy_query_start="$(date -u -d "@$((offset + 22500))" '+%Y-%m-%dT%H:%M:%SZ')"
  busy_query_end="$(date -u -d "@$((offset + 24300))" '+%Y-%m-%dT%H:%M:%SZ')"

  # A personal event created, edited, and used to verify the outbox/sync path.
  send_command "$pair_number" personal-create REQUEST "$uid" 1 \
    "{\"kind\":\"personal\",\"title\":\"Prueba de resiliencia\",\"description\":\"Origen\",\"start\":\"$start\",\"end\":\"$end\",\"visibility\":\"private\"}" \
    || return 1
  send_command "$pair_number" personal-create REQUEST "$uid" 1 \
    "{\"kind\":\"personal\",\"title\":\"Prueba de resiliencia\",\"description\":\"Origen\",\"start\":\"$start\",\"end\":\"$end\",\"visibility\":\"private\"}" \
    deduplicated || return 1
  send_command "$pair_number" personal-edit REQUEST "$uid" 2 \
    "{\"kind\":\"personal\",\"title\":\"Prueba editada\",\"description\":\"Editada\",\"start\":\"$start\",\"end\":\"$end\",\"visibility\":\"private\"}" \
    || return 1

  # Exercise every event lifecycle command against the surviving quorum.
  send_command "$pair_number" group-create REQUEST "$group_uid" 1 \
    "{\"kind\":\"group\",\"title\":\"Reunion de resiliencia\",\"start\":\"$group_start\",\"end\":\"$group_end\",\"participants\":[\"alice\"],\"confirmation_rule\":\"ORGANIZER\",\"visibility\":\"private\"}" \
    || return 1
  send_command "$pair_number" group-counter1 COUNTER "$group_uid" 2 \
    "{\"proposed_start\":\"$counter_start\",\"proposed_end\":\"$counter_end\"}" \
    || return 1
  send_command "$pair_number" group-decline DECLINECOUNTER "$group_uid" 3 \
    '{"counter_user":"alice"}' || return 1
  send_command "$pair_number" group-counter2 COUNTER "$group_uid" 4 \
    "{\"proposed_start\":\"$counter_start\",\"proposed_end\":\"$counter_end\"}" \
    || return 1
  send_command "$pair_number" group-reanchor REANCHOR "$group_uid" 5 \
    '{"counter_user":"alice"}' || return 1
  send_command "$pair_number" group-reply REPLY "$group_uid" 5 \
    '{"partstat":"ACCEPTED"}' || return 1
  send_command "$pair_number" group-close CLOSE_POLL "$group_uid" 6 \
    '{}' || return 1
  send_command "$pair_number" group-reopen REOPEN "$group_uid" 7 \
    '{"reask":true}' || return 1
  send_command "$pair_number" group-cancel CANCEL "$group_uid" 8 \
    '{}' || return 1

  # Busy updates and availability/conflicts reads.
  send_command "$pair_number" busy BUSY_UPDATE "${uid}-busy" 1 \
    "{\"pub_seq\":$pair_number,\"windows\":[{\"start\":\"$busy_start\",\"end\":\"$busy_end\",\"availability\":\"busy\"}]}" \
    || return 1

  curl -fsS -H "$AUTH_HEADER" "$API_URL/v1/auth/me" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get("user_id") == "alice", d' \
    || return 1
  curl -fsS -X POST "$API_URL/v1/users/validate" \
    -H "$AUTH_HEADER" -H 'Content-Type: application/json' \
    -d '{"user_id":"alice"}' \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get("exists") is True, d' \
    || return 1
  curl -fsS -H "$AUTH_HEADER" "$API_URL/v1/kv/$uid" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get("found") is True, d' \
    || return 1
  curl -fsS -H "$AUTH_HEADER" \
    "$API_URL/v1/availability?users=alice&start=$busy_query_start&end=$busy_query_end" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get("users", {}).get("alice") == "busy", d' \
    || return 1
  curl -fsS -H "$AUTH_HEADER" \
    "$API_URL/v1/conflicts?user=alice&start=$busy_query_start&end=$busy_query_end" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); assert any(item.get("availability") == "busy" for item in d.get("conflicts", [])), d' \
    || return 1
  verify_event_sync "$uid"
}

log "levantando el despliegue nativo de referencia (5 réplicas, 3 APIs)"
"$ROOT/deploy/up-native.sh"

API_URL="http://localhost:8081"
wait_for 120 ready || fail "la API inicial no está lista"
wait_for 120 have_replicas 5 || fail "no se levantaron las 5 réplicas"
wait_for 120 have_single_leader || fail "no se eligió un único líder"

pair_number=0
for ((first_index = 0; first_index < ${#CONTAINERS[@]}; first_index++)); do
  for ((second_index = first_index + 1; second_index < ${#CONTAINERS[@]}; second_index++)); do
    first="${CONTAINERS[$first_index]}"
    second="${CONTAINERS[$second_index]}"
    pair_number=$((pair_number + 1))
    log "par $pair_number/28: caída de $first y $second"

    choose_api "$first" "$second" || fail "no queda una API disponible"

    for container in "$first" "$second"; do
      docker stop "$container" >/dev/null
    done

    expected="$(expected_replicas "$first" "$second")"
    wait_for 120 ready || fail "el servicio no recuperó readiness para $first + $second"
    wait_for 120 have_replicas "$expected" \
      || fail "cantidad inesperada de réplicas para $first + $second"
    wait_for 120 have_single_leader \
      || fail "no hay exactamente un líder para $first + $second"
    write_and_check "$pair_number" \
      || fail "la escritura o sincronización falló para $first + $second"

    for container in "$first" "$second"; do
      if [ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" != "true" ]; then
        docker start "$container" >/dev/null
      fi
    done
    API_URL="http://localhost:8081"
    wait_for 180 ready || fail "readiness no volvió después de recuperar $first + $second"
    wait_for 180 have_replicas "$REPLICAS" \
      || fail "no se recuperaron las 5 réplicas después de $first + $second"
    wait_for 180 have_single_leader \
      || fail "se perdió el líder después de recuperar $first + $second"
  done
done

log "completadas las 28 combinaciones; el despliegue queda ejecutándose"
