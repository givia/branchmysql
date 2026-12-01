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
# Tests run in parallel on MTR_JOBS independent stacks (default 8), each with
# its own network, MySQL server and pair of proxies; test files are taken
# from a shared queue, longest first.
#
# Usage: test/mtr/run.sh [test ...]      (default: the core list below)
# Needs: images bm-mtr:8.4 (docker build -t bm-mtr:8.4 test/mtr) and mysqlcow-proxy
#        (docker compose build proxy).
set -uo pipefail
cd "$(dirname "$0")"
OUT=$PWD/results
JOBS=${MTR_JOBS:-8}
TIMEOUT=${MTR_TIMEOUT:-600}
rm -rf "$OUT"
mkdir -p "$OUT"/{direct,pass,branch,status}
TESTS=("$@")
if [ ${#TESTS[@]} -eq 0 ]; then
  TESTS=(join join_nested join_outer derived with_recursive with_non_recursive window_functions window_functions_bugs
    group_by distinct having union insert insert_select insert_update update delete multi_update null func_group case
    subquery_all limit count_distinct type_decimal type_datetime select_found key
    func_str func_math type_varchar type_enum type_set select_all order_by_all view temp_table auto_increment)
fi
QUEUE=$OUT/queue
for t in "${TESTS[@]}"; do
  n=$(grep -E "^$t " lines.txt 2>/dev/null | cut -d' ' -f2)
  echo "${n:-0} $t"
done | sort -rn | cut -d' ' -f2 >"$QUEUE"

pop() { # next test from the shared queue, or nothing
  (
    flock 9
    t=$(head -n 1 "$QUEUE")
    [ -n "$t" ] && sed -i 1d "$QUEUE"
    echo "$t"
  ) 9>"$QUEUE.lock"
}

worker() {
  local net=bm-mtr-$1 db=bm-mtr-db-$1 pass=bm-mtr-pass-$1 branch=bm-mtr-branch-$1
  docker network create "$net" >/dev/null 2>&1
  docker rm -f "$db" "$pass" "$branch" >/dev/null 2>&1
  docker run -d --name "$db" --network "$net" -e MYSQL_ALLOW_EMPTY_PASSWORD=1 -e MYSQL_DATABASE=test mysql:8.4 \
    --log-bin-trust-function-creators=1 --innodb-buffer-pool-size=24M --innodb-redo-log-capacity=10M --skip-log-bin >/dev/null
  until docker exec "$db" mysql -uroot -e "SELECT 1" >/dev/null 2>&1; do sleep 1; done
  sleep 3 # the entrypoint restarts mysqld after initialization
  until docker exec "$db" mysql -uroot -h127.0.0.1 -e "SELECT 1" >/dev/null 2>&1; do sleep 1; done
  sql() { docker exec "$db" mysql -uroot -h127.0.0.1 -e "$1"; }
  sql "CREATE DATABASE IF NOT EXISTS bm_unused"
  # What mysql-test-run.pl's bootstrap provides and the tests call.
  sql "CREATE DATABASE IF NOT EXISTS mtr;
    CREATE TABLE IF NOT EXISTS mtr.test_suppressions (pattern VARCHAR(255));
    CREATE PROCEDURE mtr.add_suppression(pattern VARCHAR(255)) INSERT INTO mtr.test_suppressions VALUES (pattern);
    CREATE PROCEDURE mtr.check_warnings(OUT result INT) SET result = 0;"

  proxy() { # name, extra env...
    local name=$1; shift
    docker rm -f "$name" >/dev/null 2>&1
    docker run -d --name "$name" --network "$net" -e BM_BACKEND="$db:3306" -e BM_BACKEND_USER=root \
      -e BM_BACKEND_PASSWORD= -e BM_USERS=root: "$@" mysqlcow-proxy >/dev/null
  }
  wait_proxy() { # container, user
    for _ in $(seq 1 60); do
      docker run --rm --network container:"$1" bm-mtr:8.4 mysql --protocol=TCP -h127.0.0.1 -P3307 -u"$2" -e "SELECT 1" >/dev/null 2>&1 && return 0
      sleep 1
    done
    echo "proxy $1 did not come up" >&2; docker logs "$1" | tail -5 >&2; return 1
  }
  run() { # mode, container, port, test
    local mode=$1 ctr=$2 port=$3 t=$4
    docker run --rm --network container:"$ctr" bm-mtr:8.4 \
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
  # Remove everything a (possibly failed) test can leave behind: databases
  # and accounts. Keeps the system schemas and the passthrough proxy's metadata.
  reset_db() {
    local stmts
    stmts=$(docker exec "$db" mysql -uroot -h127.0.0.1 -N -e "
      SELECT CONCAT('DROP DATABASE \`', SCHEMA_NAME, '\`;') FROM information_schema.SCHEMATA
        WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys','bm_unused','bm_meta_pass','mtr');
      SELECT CONCAT('DROP USER \'', User, '\'@\'', Host, '\';') FROM mysql.user
        WHERE User NOT IN ('root','mysql.sys','mysql.session','mysql.infoschema');")
    sql "$stmts CREATE DATABASE test;" >/dev/null
  }

  proxy "$pass" -e BM_DB=bm_unused -e BM_META_DB=bm_meta_pass
  wait_proxy "$pass" root
  local t d p b
  while t=$(pop) && [ -n "$t" ]; do
    reset_db; d=$(run direct "$db" 3306 "$t")
    reset_db; p=$(run pass "$pass" 3307 "$t")
    reset_db
    proxy "$branch" -e BM_DB=test -e BM_META_DB=bm_meta_branch -e BM_AUTO_MANAGE=1 -e BM_DEFAULT_BRANCH=mtr
    wait_proxy "$branch" root+integration
    docker run --rm --network container:"$branch" bm-mtr:8.4 mysql --protocol=TCP -h127.0.0.1 -P3307 \
      -u'root+integration' -e "BRANCH CREATE mtr" >/dev/null
    b=$(run branch "$branch" 3307 "$t")
    printf '| %s | %s | %s | %s |\n' "$t" "$d" "$p" "$b" | tee "$OUT/status/$t"
  done
  docker rm -f "$db" "$pass" "$branch" >/dev/null 2>&1
  docker network rm "$net" >/dev/null 2>&1
}

docker rm -f bm-mtr-db bm-mtr-pass bm-mtr-branch >/dev/null 2>&1 # serial runner leftovers
for k in $(seq 1 "$JOBS"); do worker "$k" & done
wait
printf '| test | direct | pass | branch |\n|---|---|---|---|\n' >"$OUT/summary.md"
for t in "${TESTS[@]}"; do cat "$OUT/status/$t" 2>/dev/null >>"$OUT/summary.md"; done
