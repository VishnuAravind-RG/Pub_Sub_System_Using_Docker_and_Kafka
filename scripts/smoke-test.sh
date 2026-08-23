#!/usr/bin/env bash
# End-to-end check: subscribe a running subscriber to a topic and assert that
# real published data arrives. Used by CI and runnable locally.
set -euo pipefail

TOPIC="${TOPIC:-chicken}"
TIMEOUT="${TIMEOUT:-90}"

log() { printf '  %s\n' "$*"; }

# Subscribers are scaled replicas, so Docker allocates each an arbitrary free
# host port from the range rather than a predictable one. Discover it instead
# of assuming, unless the caller pinned BASE explicitly.
discover_base() {
  local port
  port="$(docker compose ps --format '{{.Name}} {{.Ports}}' 2>/dev/null \
    | grep subscriber \
    | sed -nE 's/.*0\.0\.0\.0:([0-9]+)->.*/\1/p' \
    | sort -n | head -1)"
  [ -n "$port" ] && echo "http://localhost:${port}"
}

BASE="${BASE:-$(discover_base)}"
if [ -z "${BASE}" ]; then
  echo "FAIL: could not find a running subscriber. Is the stack up?"
  exit 1
fi
log "Testing against ${BASE}"

log "Waiting for ${BASE}/readyz ..."
for _ in $(seq 1 "$TIMEOUT"); do
  if curl -fsS "${BASE}/readyz" >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -fsS "${BASE}/readyz" >/dev/null || { echo "FAIL: subscriber never became ready"; exit 1; }
log "Subscriber is ready"

log "Subscribing to '${TOPIC}' ..."
curl -fsS -X POST "${BASE}/api/subscribe" \
  -H 'Content-Type: application/json' \
  -d "{\"topic\":\"${TOPIC}\"}" >/dev/null

log "Waiting for data to arrive from the publisher ..."
for _ in $(seq 1 "$TIMEOUT"); do
  body="$(curl -fsS "${BASE}/api/nutrition" || echo '{}')"
  if printf '%s' "$body" | grep -q "\"${TOPIC}\""; then
    log "Received: $body"
    break
  fi
  sleep 1
done

body="$(curl -fsS "${BASE}/api/nutrition")"
printf '%s' "$body" | grep -q "\"${TOPIC}\"" || {
  echo "FAIL: no data for '${TOPIC}' within ${TIMEOUT}s"
  echo "Last response: ${body}"
  exit 1
}
printf '%s' "$body" | grep -q '"proteinG"' || {
  echo "FAIL: payload missing proteinG"; exit 1;
}

log "Verifying unsubscribe releases the consumer ..."
curl -fsS -X POST "${BASE}/api/unsubscribe" \
  -H 'Content-Type: application/json' \
  -d "{\"topic\":\"${TOPIC}\"}" >/dev/null

subs="$(curl -fsS "${BASE}/api/subscriptions")"
printf '%s' "$subs" | grep -q "\"subscriptions\":\[\]" || {
  echo "FAIL: subscription not released, got ${subs}"; exit 1;
}

echo "PASS: end-to-end publish -> Kafka -> subscribe -> unsubscribe verified"
