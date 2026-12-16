#!/usr/bin/env bash
# Elimina los contenedores del despliegue sin borrar sus datos persistidos.
set -euo pipefail

WORKERS="${SDCAL_WORKERS:-5}"
APIS="${SDCAL_APIS:-3}"
REPLICAS="${SDCAL_REPLICAS:-5}"

for count in "$WORKERS" "$APIS" "$REPLICAS"; do
  case "$count" in
    ''|*[!0-9]*)
      printf 'FALLO: SDCAL_WORKERS, SDCAL_APIS y SDCAL_REPLICAS deben ser enteros positivos\n' >&2
      exit 1
      ;;
  esac
  if [ "$count" -lt 1 ]; then
    printf 'FALLO: SDCAL_WORKERS, SDCAL_APIS y SDCAL_REPLICAS deben ser enteros positivos\n' >&2
    exit 1
  fi
done

log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

containers=()
for index in $(seq 1 "$APIS"); do
  containers+=("sdcal-api-$index")
done
for index in $(seq 1 "$WORKERS"); do
  containers+=("ray-worker-$index")
done
for index in $(seq 1 "$REPLICAS"); do
  containers+=("sdcal-replica-$index")
done
containers+=(ray-head)

log "eliminando contenedores; los volúmenes y la red se conservan"
for container in "${containers[@]}"; do
  id="$(docker ps -aq --filter "name=^/${container}$")"
  if [ -n "$id" ]; then
    docker rm -f "$id" >/dev/null
  fi
done

log "contenedores detenidos"
