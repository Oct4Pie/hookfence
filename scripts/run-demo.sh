#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Let Docker allocate free loopback ports unless the caller supplies them.
export RELAY_API_PORT="${RELAY_API_PORT:-0}"
export RELAY_METRICS_PORT="${RELAY_METRICS_PORT:-0}"
export RELAY_WORKER_METRICS_PORT="${RELAY_WORKER_METRICS_PORT:-0}"
export RELAY_RECEIVER_PORT="${RELAY_RECEIVER_PORT:-0}"
project="relay-demo-$(python3 -c 'from uuid import uuid4; print(uuid4().hex[:12])')"
compose=(docker compose --project-name "$project")
cleanup() {
  "${compose[@]}" down --volumes
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if ! "${compose[@]}" up --build --wait; then
  "${compose[@]}" logs --tail 30 >&2 || true
  exit 1
fi
api_address=$("${compose[@]}" port api 8080)
receiver_address=$("${compose[@]}" port receiver 8090)
RELAY_API_PORT="${api_address##*:}" RELAY_RECEIVER_PORT="${receiver_address##*:}" scripts/demo.sh

trap - EXIT INT TERM
printf '\nAdmin  http://%s/admin  (admin / local-admin-key)\n' "$api_address"
printf 'OpenAPI  http://%s/v3/api-docs\n' "$api_address"
printf 'Project  %s\n' "$project"
printf 'Clean up with docker compose --project-name %s down --volumes\n' "$project"
