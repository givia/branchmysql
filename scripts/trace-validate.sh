#!/bin/sh
# The trace PoC's correctness validation suite, in one command:
#
#   BM_TEST_BACKEND='root:root@tcp(127.0.0.1:13306)/' scripts/trace-validate.sh
#
# 1. go vet and unit tests
# 2. the full integration suite: existing BranchMySQL behaviour (regression)
#    plus trace scenarios, compatibility, failure injection, concurrency
# 3. the bounded model checker (and its protocol mutants)
# 4. differential testing against the independent oracle:
#    TRACE_CASES (default 10000) random cases, plus the "compatible" variant
# 5. mutation testing (MUTANTS=0 skips it)
# 6. the Docker Compose demo, scenarios A-L (DEMO=1 enables it)
#
# Reports go to OUT (default trace-results/). GO overrides the go command
# (for example a container wrapper); TRACE_SEED and TRACE_WORKERS are passed on.
set -eu
cd "$(dirname "$0")/.."
: "${BM_TEST_BACKEND:?set BM_TEST_BACKEND to a MySQL 8.4 DSN, e.g. root:root@tcp(127.0.0.1:13306)/}"
GO=${GO:-go}
OUT=${OUT:-trace-results}
mkdir -p "$OUT"
export BM_TEST_BACKEND
export TRACE_CASES=${TRACE_CASES:-10000}
export TRACE_SEED=${TRACE_SEED:-1}
export TRACE_WORKERS=${TRACE_WORKERS:-6}
export TRACE_REPORT="$OUT/differential.json"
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
step vet          $GO vet ./...
step unit         $GO test -count=1 ./internal/... ./pkg/...
step integration  $GO test -count=1 -timeout 30m ./test/integration/
step model        $GO test -count=1 -v -run 'TestTraceModel' ./test/trace/
step differential $GO test -count=1 -v -timeout 6h -run 'TestTraceDifferential$|TestTraceDifferentialCompatible|TestTraceDifferentialWrites' ./test/trace/
grep -h 'cases in' "$OUT/differential.log" || true
if [ "${MUTANTS:-1}" != 0 ]; then
  MUTANT_REPORT="$OUT/mutants.json" step mutants python3 -B scripts/trace-mutants.py
  grep -E '^(KILLED|SURVIVED|[0-9]+/)' "$OUT/mutants.log" || true
fi
if [ "${DEMO:-0}" = 1 ]; then
  step demo scripts/trace-demo.sh
  grep -E '^(PASS|FAIL)|passed' "$OUT/demo.log" || true
fi
printf '\n%s\n' "$( [ $fail = 0 ] && echo 'ALL PASSED' || echo 'FAILURES (see above)')"
exit $fail
