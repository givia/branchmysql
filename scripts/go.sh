#!/bin/sh
# Runs the go command in the golang:1.26 image (no local Go needed), on the
# host network so tests reach the MySQL servers of dist/docker-compose.yml.
# Module and build caches live in Docker volumes.
#   scripts/go.sh test ./internal/dtrace/
set -eu
cd "$(dirname "$0")/.."
exec docker run --rm --network host \
  -v "$PWD":/src -w /src \
  -v bmysql-gomod:/go/pkg/mod -v bmysql-gocache:/root/.cache/go-build \
  -e BM_TEST_BACKEND -e BM_DIST_BACKENDS -e BM_DIST_COORD -e BM_DIST_ORACLE \
  -e DIST_CASES -e DIST_SEED -e DIST_WORKERS -e DIST_REPORT -e DIST_VARIANT -e DIST_BENCH -e DIST_MUTANT -e DIST_PREFIX \
  -e GOFLAGS -e CGO_ENABLED=0 \
  golang:1.26 go "$@"
