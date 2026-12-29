#!/usr/bin/env bash
# Levanta el despliegue nativo: 5 réplicas Raft y 3 APIs sin estado, sin usar Ray
#
# Variables de entorno:
#   SDCAL_NETWORK          nombre de la red Docker (sdcal)
#   SDCAL_NATIVE_IMAGE     prefijo de las imágenes (sdcal-native:local)
#   SDCAL_REPLICAS         número de réplicas Raft (5, mínimo 3)
#   SDCAL_APIS             número de APIs (3)
#   SDCAL_API_TOKENS       JSON de usuario a token Bearer
#   SDCAL_AUTH_SECRET      clave compartida para las sesiones de usuario
#   SDCAL_INTERNAL_TOKEN   secreto compartido de los endpoints internos
#                          (si falta se genera uno por ejecución)
#   SDCAL_AUTH_RATE_LIMIT  intentos de registro/login por IP y ventana (30)
#   SDCAL_AUTH_RATE_WINDOW_S ventana del límite de autenticación en segundos (60)
#   SDCAL_SECRETS_DIR      directorio local para secretos generados
#                          (por defecto deploy/.secrets; debe persistir y
#                          respaldarse junto con los volúmenes)
#   SDCAL_SKIP_BUILD=1     reutiliza las imágenes ya construidas
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NETWORK="${SDCAL_NETWORK:-sdcal}"
IMAGE="${SDCAL_NATIVE_IMAGE:-sdcal-native:local}"
REPLICAS="${SDCAL_REPLICAS:-5}"
APIS="${SDCAL_APIS:-3}"

for pair in "SDCAL_REPLICAS:$REPLICAS" "SDCAL_APIS:$APIS"; do
  name="${pair%%:*}"
  value="${pair#*:}"
  case "$value" in
    ''|*[!0-9]*)
      printf 'FALLO: %s debe ser un entero positivo\n' "$name" >&2
      exit 1
      ;;
  esac
done
if [ "$REPLICAS" -lt 3 ]; then
  printf 'FALLO: SDCAL_REPLICAS debe ser al menos 3 (quórum de Raft)\n' >&2
  exit 1
fi
if [ "$APIS" -lt 1 ]; then
  printf 'FALLO: SDCAL_APIS debe ser al menos 1\n' >&2
  exit 1
fi

log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
# Describe what log does.
# 0. Execute the function flow

if [ -z "${SDCAL_AUTH_SECRET:-}" ] || [ "${#SDCAL_AUTH_SECRET}" -lt 32 ]; then
  printf 'FALLO: configura SDCAL_AUTH_SECRET con al menos 32 caracteres\n' >&2
  exit 1
fi
if [ -z "${SDCAL_INTERNAL_TOKEN:-}" ]; then
  SDCAL_INTERNAL_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
fi

SECRETS_DIR="${SDCAL_SECRETS_DIR:-$ROOT/deploy/.secrets}"
DATA_KEY_FILE="$SECRETS_DIR/data-encryption.key"
mkdir -p "$SECRETS_DIR"
chmod 700 "$SECRETS_DIR"
if [ ! -f "$DATA_KEY_FILE" ]; then
  python3 - "$DATA_KEY_FILE" <<'PY'
import base64
import os
import sys

path = sys.argv[1]
key = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode("ascii")
descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(descriptor, "w", encoding="ascii") as handle:
    handle.write(key + "\n")
PY
fi
chmod 600 "$DATA_KEY_FILE"

PEERS="$(python3 - "$REPLICAS" <<'PY'
import json
import sys

count = int(sys.argv[1])
print(
    json.dumps(
        {f"n{index}": f"http://sdcal-replica-{index + 1}:8090" for index in range(count)},
        sort_keys=True,
    )
)
PY
)"

UP_SUCCEEDED=0
cleanup_partial() {
# Describe what cleanup_partial does.
# 0. Execute the function flow
  if [ "$UP_SUCCEEDED" = "1" ]; then
    return
  fi
  printf '\nFALLO: limpiando despliegue parcial...\n' >&2
  docker rm -f $(seq -f 'sdcal-api-%g' 1 "$APIS") >/dev/null 2>&1 || true
  docker rm -f $(seq -f 'sdcal-replica-%g' 1 "$REPLICAS") >/dev/null 2>&1 || true
}
trap cleanup_partial EXIT

log "creando red"
docker network create "$NETWORK" >/dev/null 2>&1 || true

# Limpia contenedores de una ejecución anterior que quedó a medias.
docker rm -f $(seq -f 'sdcal-api-%g' 1 "$APIS") >/dev/null 2>&1 || true
docker rm -f $(seq -f 'sdcal-replica-%g' 1 "$REPLICAS") >/dev/null 2>&1 || true

if [ "${SDCAL_SKIP_BUILD:-0}" != "1" ]; then
  PIP_ARGS="--timeout 60 --retries 10"
  if compgen -G "$ROOT/deploy/wheelhouse/*.whl" >/dev/null; then
    PIP_ARGS="--no-index"
  fi
  log "construyendo imágenes nativas sin Ray"
  docker build --build-arg PIP_ARGS="$PIP_ARGS" \
    -f "$ROOT/deploy/Dockerfile.replica" -t "$IMAGE-replica" "$ROOT"
  docker build --build-arg PIP_ARGS="$PIP_ARGS" \
    -f "$ROOT/deploy/Dockerfile.api-native" -t "$IMAGE-api" "$ROOT"
fi

log "levantando $REPLICAS réplicas Raft"
for index in $(seq 1 "$REPLICAS"); do
  node_id="n$((index - 1))"
  docker run -d --restart unless-stopped \
    --name "sdcal-replica-$index" --network "$NETWORK" \
    -e SDCAL_REPLICA_ID="$node_id" \
    -e SDCAL_REPLICA_HOST=0.0.0.0 \
    -e SDCAL_REPLICA_PORT=8090 \
    -e SDCAL_REPLICA_DATA_DIR=/app/data/raft \
    -e SDCAL_REPLICA_PEERS="$PEERS" \
    -e SDCAL_INTERNAL_TOKEN="$SDCAL_INTERNAL_TOKEN" \
    -e SDCAL_DATA_ENCRYPTION_KEY_FILE=/run/secrets/data-encryption.key \
    -v "$DATA_KEY_FILE:/run/secrets/data-encryption.key:ro" \
    -v "sdcal-data-$index:/app/data" \
    "$IMAGE-replica" >/dev/null
done

log "esperando réplicas saludables"
for index in $(seq 1 "$REPLICAS"); do
  container="sdcal-replica-$index"
  healthy=0
  for _ in $(seq 1 60); do
    state="$(docker inspect -f '{{.State.Status}}' "$container" 2>/dev/null || true)"
    if [ "$state" != "running" ]; then
      docker logs "$container" 2>&1 | tail -40 >&2
      exit 1
    fi
    health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container" 2>/dev/null || true)"
    if [ "$health" = "healthy" ]; then
      healthy=1
      break
    fi
    sleep 1
  done
  if [ "$healthy" != "1" ]; then
    docker logs "$container" 2>&1 | tail -40 >&2
    exit 1
  fi
done

log "levantando $APIS APIs sin estado"
for index in $(seq 1 "$APIS"); do
  port=$((8080 + index))
  docker run -d --restart unless-stopped \
    --name "sdcal-api-$index" --network "$NETWORK" \
    -e SDCAL_RAFT_PEERS="$PEERS" \
    -e SDCAL_INTERNAL_TOKEN="$SDCAL_INTERNAL_TOKEN" \
    -e SDCAL_API_TOKENS="${SDCAL_API_TOKENS:-}" \
    -e SDCAL_AUTH_SECRET="$SDCAL_AUTH_SECRET" \
    -e SDCAL_ALLOW_INSECURE_HTTP=1 \
    -e SDCAL_AUTH_RATE_LIMIT="${SDCAL_AUTH_RATE_LIMIT:-}" \
    -e SDCAL_AUTH_RATE_WINDOW_S="${SDCAL_AUTH_RATE_WINDOW_S:-}" \
    -p "$port:8080" "$IMAGE-api" >/dev/null
done

log "esperando APIs listas con líder y quórum"
for index in $(seq 1 "$APIS"); do
  port=$((8080 + index))
  healthy=0
  for _ in $(seq 1 90); do
    if curl -fsS "http://localhost:$port/ready" >/dev/null 2>&1; then
      healthy=1
      break
    fi
    if [ "$(docker inspect -f '{{.State.Running}}' "sdcal-api-$index" 2>/dev/null)" != "true" ]; then
      docker logs "sdcal-api-$index" 2>&1 | tail -40 >&2
      exit 1
    fi
    sleep 1
  done
  if [ "$healthy" != "1" ]; then
    docker logs "sdcal-api-$index" 2>&1 | tail -40 >&2
    exit 1
  fi
done

log "verificando estado de los contenedores"
for container in $(seq -f 'sdcal-replica-%g' 1 "$REPLICAS") \
                 $(seq -f 'sdcal-api-%g' 1 "$APIS"); do
  if [ "$(docker inspect -f '{{.State.Running}}' "$container")" != "true" ]; then
    docker logs "$container" 2>&1 | tail -40 >&2
    exit 1
  fi
done

log "despliegue nativo listo: APIs en 8081-$((8080 + APIS))"
UP_SUCCEEDED=1
