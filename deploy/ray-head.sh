#!/usr/bin/env bash
# Entrypoint del nodo head de Ray.
set -euo pipefail

# Evita los handlers atfork de gRPC en el proxy multihilo de Ray Client.
export GRPC_ENABLE_FORK_SUPPORT=0
export RAY_gcs_storage=rocksdb
export RAY_gcs_storage_path=/app/data/gcs
export RAY_gcs_rpc_server_reconnect_timeout_s=120
# Temporal: se elimina junto con Ray en T10.
# Ray 2.61 activa la autenticación por token por defecto y el clúster de
# referencia es local y sin autenticar, así que el cliente y el clúster deben
# coincidir en desactivarla. Sin esto `ray start --head` aborta con
# "Token authentication is enabled but no authentication token was found".
export RAY_AUTH_MODE=disabled

exec ray start --head \
  --port=6379 \
  --ray-client-server-port=10001 \
  --dashboard-host=0.0.0.0 \
  --dashboard-port=8265 \
  --resources '{"sdcal-node-head": 1}' \
  --block
