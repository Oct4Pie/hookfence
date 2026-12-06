#!/usr/bin/env bash
set -euo pipefail
api="http://127.0.0.1:${RELAY_API_PORT:-8080}"
receiver="http://127.0.0.1:${RELAY_RECEIVER_PORT:-8090}"
run="demo-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
auth=(-H "X-API-Key: local-tenant-key" -H "Content-Type: application/json")
curl --fail-with-body --silent --show-error "${auth[@]}" "$api/endpoints" --data \
  "{\"url\":\"http://receiver:8090/hook/$run\",\"enabled\":true,\"ratePerSecond\":10,\"subscriptions\":[\"$run\"]}" >/dev/null
accepted=$(curl --fail-with-body --silent --show-error "${auth[@]}" "$api/events" \
  -H "Idempotency-Key: $run" --data "{\"eventType\":\"$run\",\"payload\":{\"invoice\":123}}")
printf '%s\n' "$accepted"
event=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$accepted")
for attempt in {1..30}; do
  result=$(curl --fail-with-body --silent --show-error "${auth[@]}" "$api/deliveries?eventId=$event&state=SUCCEEDED")
  if [[ "$result" != "[]" ]]; then
    printf '%s\n' "$result"
    curl --fail-with-body --silent --show-error "$receiver/stats/$run"
    printf '\n'
    exit 0
  fi
  sleep 1
done
printf 'Delivery %s did not succeed before the demo timeout.\n' "$event" >&2
exit 1
