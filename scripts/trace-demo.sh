#!/bin/sh
# Runs the trace demo end to end: builds the images, starts MySQL 8.4, the
# proxy, the coordinator, the gateway and the services on a fresh database,
# plays scenarios A-L and exits with the runner's status.
#   KEEP=1 scripts/trace-demo.sh   leaves the stack running afterwards
set -eu
cd "$(dirname "$0")/.."
dc="docker compose -f demo/docker-compose.yml"
$dc down -v --remove-orphans >/dev/null 2>&1 || true
$dc build
$dc up -d
status=0
$dc run --rm runner || status=$?
if [ "$status" -ne 0 ]; then
  $dc logs --tail 40 proxy coordinator gateway room
fi
if [ "${KEEP:-}" = "" ]; then
  $dc down -v >/dev/null 2>&1
fi
exit $status
