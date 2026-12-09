#!/bin/sh
# The distributed trace PoC's validation suite, in one command:
#
#   docker compose -f dist/docker-compose.yml up -d --wait
#   GO=scripts/go.sh scripts/dist-validate.sh
#
# 1. go vet, unit tests, and the existing suites (regression: the
#    single-server proxy and trace behaviour must be unchanged)
# 2. the explicit-state model checker of the protocol and its 15 mutants
# 3. scenario and failure/recovery tests (crash points, partitions, lost,
#    duplicated, delayed and reordered messages, stale coordinator, regressed
#    store, stale caches, conflicting traces, ordinary writes, observers)
# 4. differential testing against the independent oracle: DIST_CASES per
#    variant (default 4000 each for default, conflict, faults: 12,000 cases)
# 5. mutation testing of the implementation (MUTANTS=0 skips it)
# 6. performance (BENCH=0 skips it)
# 7. the Docker Compose demo (DEMO=1 enables it)
#
# Needs the servers of dist/docker-compose.yml (or BM_DIST_BACKENDS,
# BM_DIST_COORD, BM_DIST_ORACLE) and, for step 1, BM_TEST_BACKEND (the
# single-server suites; default: mysql-a). Reports go to OUT (default
# dist-results/).
set -eu
cd "$(dirname "$0")/.."
GO=${GO:-scripts/go.sh}
OUT=${OUT:-dist-results}
mkdir -p "$OUT"
export BM_TEST_BACKEND=${BM_TEST_BACKEND:-root:root@tcp(127.0.0.1:13411)/}
export DIST_WORKERS=${DIST_WORKERS:-6}
CASES=${DIST_CASES:-4000}
fail=0
step() {
  name=$1; shift
  printf '\n=== %s\n' "$name"
  start=$(date +%s)
  if "$@" >"$OUT/$name.log" 2>&1; then
    printf 'PASS %s (%ss)\n' "$name" $(( $(date +%s) - start ))
  else
    printf 'FAIL %s (%ss), log: %s\n' "$name" $(( $(date +%s) - start )) "$OUT/$name.log"
    tail -20 "$OUT/$name.log"
    fail=1
  fi
}
step vet         $GO vet ./...
step unit        $GO test -count=1 ./internal/... ./pkg/...
step regression  $GO test -count=1 -timeout 60m ./internal/rewrite/ ./test/integration/ ./test/trace/
step model       $GO test -count=1 -v -timeout 60m ./test/distmodel/
step failure     $GO test -count=1 -v -timeout 30m -run 'TestDist[^DB]|TestDistDuplicated' ./test/dist/
for v in default conflict faults; do
  DIST_CASES=$CASES DIST_VARIANT=$v DIST_SEED=${DIST_SEED:-1} DIST_REPORT="$OUT/differential-$v.json" \
    step "differential-$v" $GO test -count=1 -v -timeout 12h -run 'TestDistDifferential$' ./test/dist/
  grep -h 'cases from seed' "$OUT/differential-$v.log" || true
done
if [ "${MUTANTS:-1}" != 0 ]; then
  GO=$GO MUTANT_REPORT="$OUT/mutants.json" step mutants python3 -B scripts/dist-mutants.py
  grep -E '^(KILLED|SURVIVED|[0-9]+/)' "$OUT/mutants.log" || true
fi
if [ "${BENCH:-1}" != 0 ]; then
  DIST_BENCH=1 DIST_REPORT="$OUT/bench.json" step bench $GO test -count=1 -v -timeout 30m -run 'TestDistBench' ./test/dist/
fi
if [ "${DEMO:-0}" != 0 ]; then
  step demo scripts/dist-demo.sh
fi
echo
if [ $fail = 0 ]; then echo "ALL PASSED"; else echo "FAILURES (see $OUT)"; fi
exit $fail
