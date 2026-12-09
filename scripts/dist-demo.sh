#!/usr/bin/env bash
# Distributed trace demo: three MySQL servers, three proxies, a coordinator,
# three services and a gateway (dist/docker-compose.yml, stack profile).
#
#   scripts/dist-demo.sh          build, start, run every scenario, keep running
#   scripts/dist-demo.sh down     remove everything
#
# Scenarios (cmd/bmddemo runner):
#   A-E  commit, abort, conflicting workflows, ordinary request, snapshot observers
#   F    coordinator crashes right after its decision; restart + recovery
#   G    a participant proxy is down at finalization: global abort, then recovery
#   H    a participant database is down at finalization: global abort, then recovery
set -u
cd "$(dirname "$0")/.."
dc() { docker compose -f dist/docker-compose.yml --profile stack "$@"; }
run() { docker compose -f dist/docker-compose.yml --profile stack --profile tools run --rm -T -e SCENARIO="${SCENARIO:-G}" runner "$@"; }

if [ "${1:-}" = down ]; then
  dc --profile tools down -v --remove-orphans
  exit 0
fi

fail=0
step() { echo; echo "== $*"; }
check() { if ! "$@"; then fail=1; fi; }
wait_coord() {
  for _ in $(seq 1 60); do
    curl -sf http://127.0.0.1:13490/snapshot >/dev/null && return 0
    sleep 1
  done
  echo "coordinator not reachable"; return 1
}

step "build and start"
dc up -d --wait mysql-a mysql-b mysql-c mysql-coord || exit 1
# Fresh demo state on every run (the servers are shared with the tests,
# which use other databases).
for s in mysql-a mysql-b mysql-c; do
  dc exec -T $s mysql -uroot -proot -e "DROP DATABASE IF EXISTS app; CREATE DATABASE app" 2>/dev/null || exit 1
done
dc exec -T mysql-coord mysql -uroot -proot -e "DROP DATABASE IF EXISTS bmcoord" 2>/dev/null
dc up -d --build --force-recreate --wait proxy-a proxy-b proxy-c coordinator hotel pricing room gateway || exit 1
wait_coord || exit 1

step "setup";             check run setup
step "scenarios A-E";     check run basic

step "F: coordinator crash after its decision"
BM_DEBUG_CRASH_AT=coord.after-decide dc up -d --force-recreate --no-deps coordinator
wait_coord
check run crash-check
docker compose -f dist/docker-compose.yml logs coordinator 2>&1 | grep -E "crashing at|recover" | tail -3
dc up -d --force-recreate --no-deps coordinator
wait_coord

step "G: participant proxy down at finalization"
check run hold
dc stop proxy-c
check run finalize-held
dc start proxy-c
sleep 2
check run after-restart

export SCENARIO=H
step "H: participant database down at finalization"
check run hold
dc stop mysql-b
check run finalize-held
dc start mysql-b
dc up -d --wait mysql-b
sleep 3
check run after-restart

echo
if [ $fail = 0 ]; then echo "DEMO PASSED"; else echo "DEMO FAILED"; fi
exit $fail
