#!/usr/bin/env bash
# Prints the URL of every running service.
#
# Subscriber replicas are scaled from a single service definition, so Docker
# assigns each one an arbitrary free host port from the configured range —
# they are deliberately not fixed. This resolves them at runtime.
set -euo pipefail

echo "Subscribers:"
docker compose ps --format '{{.Name}} {{.Ports}}' 2>/dev/null \
  | grep subscriber \
  | sed -E 's/.*0\.0\.0\.0:([0-9]+)->.*/  http:\/\/localhost:\1/' \
  | sort -u

echo
echo "Publishers (health + metrics):"
for name in publisher-poultry publisher-seafood publisher-redmeat; do
  port="$(docker compose port "$name" 3000 2>/dev/null | cut -d: -f2 || true)"
  [ -n "$port" ] && echo "  http://localhost:${port}  (${name})"
done

echo
echo "Tooling:"
echo "  http://localhost:3300  Grafana dashboard"
echo "  http://localhost:9090  Prometheus"
echo "  http://localhost:8090  Kafka UI"
