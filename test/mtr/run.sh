#!/usr/bin/env bash
# Runs selected files of MySQL's own regression suite (mysql-test, from the
# official mysql-community-test 8.4 package) three ways and tabulates the
# outcome:
#
#   direct   mysqltest -> MySQL 8.4                         (baseline)
#   pass     mysqltest -> BranchMySQL -> MySQL, tables NOT branched
#   branch   mysqltest -> BranchMySQL -> MySQL, every eligible table created by
#            the test is branched (-auto-manage) and the session runs on a
#            child branch "mtr" of the root
#
# A test counts as a proxy regression only if it passes "direct".
#
# Usage: test/mtr/run.sh [test ...]      (default: the core list below)
# Needs: images bm-mtr:8.4 (see docs/COMPATIBILITY.md) and mysqlcow-proxy
#        (docker compose build proxy).
set -uo pipefail
cd "$(dirname "$0")"
OUT=$PWD/results
mkdir -p "$OUT"/{direct,pass,branch}
TESTS=("$@")
if [ ${#TESTS[@]} -eq 0 ]; then
  TESTS=(join join_nested join_outer derived with_recursive with_non_recursive window_functions window_functions_bugs
    group_by distinct having union insert insert_select insert_update update delete multi_update null func_group case
    subquery_all limit count_distinct type_decimal type_datetime select_found key)
fi
NET=bm-mtr
TIMEOUT=${MTR_TIMEOUT:-600}

docker network create $NET >/dev/null 2>&1
docker rm -f bm-mtr-db bm-mtr-pass bm-mtr-branch >/dev/null 2>&1
docker run -d --name bm-mtr-db --network $NET -e MYSQL_ALLOW_EMPTY_PASSWORD=1 -e MYSQL_DATABASE=test mysql:8.4 \
  --log-bin-trust-function-creators=1 --innodb-buffer-pool-size=24M --innodb-redo-log-capacity=10M --skip-log-bin >/dev/null
until docker exec bm-mtr-db mysql -uroot -e "SELECT 1" >/dev/null 2>&1; do sleep 1; done
sleep 3 # the entrypoint restarts mysqld after initialization
until docker exec bm-mtr-db mysql -uroot -h127.0.0.1 -e "SELECT 1" >/dev/null 2>&1; do sleep 1; done
db() { docker exec bm-mtr-db mysql -uroot -h127.0.0.1 -e "$1"; }
db "CREATE DATABASE IF NOT EXISTS bm_unused"

proxy() { # name, extra env...
  local name=$1; shift
  docker rm -f "$name" >/dev/null 2>&1
  docker run -d --name "$name" --network $NET -e BM_BACKEND=bm-mtr-db:3306 -e BM_BACKEND_USER=root \
    -e BM_BACKEND_PASSWORD= -e BM_USERS=root: "$@" mysqlcow-proxy >/dev/null
}
wait_proxy() { # container, user
  for _ in $(seq 1 60); do
    docker run --rm --network container:"$1" bm-mtr:8.4 mysql --protocol=TCP -h127.0.0.1 -P3307 -u"$2" -e "SELECT 1" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "proxy $1 did not come up" >&2; docker logs "$1" | tail -5 >&2; return 1
}

proxy bm-mtr-pass -e BM_DB=bm_unused -e BM_META_DB=bm_meta_pass
wait_proxy bm-mtr-pass root

run() { # mode, container, port, test
  local mode=$1 ctr=$2 port=$3 t=$4
  docker run --rm --network container:"$ctr" -v "$OUT/$mode":/out bm-mtr:8.4 \
    timeout "$TIMEOUT" mysqltest --protocol=TCP --host=127.0.0.1 --port="$port" --user=root --database=test \
    --basedir=/usr/share/mysql-test/ --test-file=/usr/share/mysql-test/t/$t.test \
    --result-file=/usr/share/mysql-test/r/$t.result --logdir=/tmp --tmpdir=/tmp >"$OUT/$mode/$t.log" 2>&1
  case $? in
    0) echo pass ;;
    62) echo skip ;;
    124) echo timeout ;;
    *) echo FAIL ;;
  esac
}

# Remove everything a (possibly failed) test can leave behind: databases and
# accounts. Keeps the system schemas and the passthrough proxy's metadata.
reset_db() {
  local stmts
  stmts=$(docker exec bm-mtr-db mysql -uroot -h127.0.0.1 -N -e "
    SELECT CONCAT('DROP DATABASE \`', SCHEMA_NAME, '\`;') FROM information_schema.SCHEMATA
      WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys','bm_unused','bm_meta_pass');
    SELECT CONCAT('DROP USER \'', User, '\'@\'', Host, '\';') FROM mysql.user
      WHERE User NOT IN ('root','mysql.sys','mysql.session','mysql.infoschema');")
  db "$stmts CREATE DATABASE test;" >/dev/null
}

printf '| test | direct | pass | branch |\n|---|---|---|---|\n' >"$OUT/summary.md"
for t in "${TESTS[@]}"; do
  reset_db; d=$(run direct bm-mtr-db 3306 "$t")
  reset_db; p=$(run pass bm-mtr-pass 3307 "$t")
  reset_db
  proxy bm-mtr-branch -e BM_DB=test -e BM_META_DB=bm_meta_branch -e BM_AUTO_MANAGE=1 -e BM_DEFAULT_BRANCH=mtr
  wait_proxy bm-mtr-branch root+integration
  docker run --rm --network container:bm-mtr-branch bm-mtr:8.4 mysql --protocol=TCP -h127.0.0.1 -P3307 \
    -u'root+integration' -e "BRANCH CREATE mtr" >/dev/null
  b=$(run branch bm-mtr-branch 3307 "$t")
  printf '| %s | %s | %s | %s |\n' "$t" "$d" "$p" "$b" | tee -a "$OUT/summary.md"
done
docker rm -f bm-mtr-db bm-mtr-pass bm-mtr-branch >/dev/null 2>&1
