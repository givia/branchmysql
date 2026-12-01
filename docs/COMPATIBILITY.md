# Compatibility results

How BranchMySQL was checked against MySQL, and what the checks found. Every
suite below runs against MySQL 8.4 in Docker; the proxy is the build of the
commit that adds or updates this file.

| Suite | What it checks | Result |
|---|---|---|
| Integration tests (`test/integration`) | every scenario of the specification, plus each feature in [ARCHITECTURE.md](ARCHITECTURE.md), through go-sql-driver/mysql | all pass |
| TPC-H differential (`test/tpch`) | 22 TPC-H queries on several branches after random write histories, compared row for row with plain MySQL | 0 mismatches |
| go-sql-driver/mysql's own test suite | a complete driver's expectations of a MySQL server | 166 of 167, same as direct |
| `mysql` 8.4 CLI (`scripts/cli-acceptance.sh`) | the specification's examples with the stock client | all steps pass |
| Driver smoke tests (`test/drivers`) | PyMySQL; MySQL Connector/Python (text and prepared); Connector/J 9.1 (client- and server-side prepared statements, batches, generated keys, `DatabaseMetaData`); Node.js `mysql2` (query and prepared `execute`, JSON) | all pass |
| MySQL's `mysql-test` files (`test/mtr`) | MySQL's own regression tests, three ways | see below |

## TPC-H differential test

`go test ./test/tpch` generates TPC-H-like data (not the official `dbgen`),
loads it into a branched database and into plain reference databases, then
applies the same random inserts, updates, deletes and rolled-back
transactions to a branch and to its reference (affected-row counts must
match) and compares the results of all 22 queries exactly, for every read
plan. Settings: `BM_TPCH_SF` (scale), `BM_TPCH_SEED`, `BM_TPCH_STEPS`,
`BM_TPCH_STRATEGIES`.

Last full run (with `superseded_at`): scale 0.01, seeds 1–3, 330 query
results compared, 0 mismatches (an earlier build: 660 results, 0 mismatches). A deliberately planted visibility bug failed 20 comparisons, so
the test does catch wrong rows. Every commit also runs it at scale 0.002.

## go-sql-driver/mysql test suite

The driver's tests (`go test github.com/go-sql-driver/mysql` with
`MYSQL_TEST_ADDR` pointing at the proxy) exercise the protocol broadly:
prepared statements, long data, multi-statements, multi-result sets from
stored procedures, TLS, time zones, collations, connection attributes,
`CLIENT_FOUND_ROWS`, timeouts and dead connections.

Through the proxy: **166 of 167**; directly against MySQL: 166 of 167. The
failing test in both cases is `TestLoadData` (`LOAD DATA LOCAL`, disabled on
the server).

## Driver smoke tests

`test/drivers/smoke.py` (PyMySQL and Connector/Python) and
`test/drivers/run-jdbc.sh` (Connector/J) and `test/drivers/smoke.mjs`
(Node.js `mysql2`) run a short application-like
session through a branch: parameters, `executemany` / JDBC batches,
generated keys, DECIMAL / DATETIME / UTF-8 values, result metadata,
transactions with rollback (drivers turn autocommit off), `DatabaseMetaData`
`getColumns` / `getPrimaryKeys`, and a check that the root branch is
untouched. They found two bugs (see below).

## MySQL's own regression suite

`test/mtr/run.sh` runs `.test` files from the official
`mysql-community-test` 8.4 package with `mysqltest`, three ways, on
`MTR_JOBS` parallel stacks:

* **direct**: `mysqltest` → MySQL (the baseline);
* **pass**: `mysqltest` → BranchMySQL → MySQL, tables not branched (protocol
  and passthrough fidelity);
* **branch**: every table the test creates is branched (`-auto-manage`) and
  the session runs on a child branch.

`mysqltest` stops at the first unexpected error or output difference, so a
failure names only the *first* divergence. `test/mtr/triage.py` classifies
it. Our harness is not `mysql-test-run.pl`: there is no server restart per
test, no Unix socket, no shared files between client and server
(`secure-file-priv`), and no test users created by the framework, so some
files fail **directly** too; those failures are the environment, not the
proxy.

Run on the build of this commit's parent (38 files, longest first, 16 parallel stacks):

* **direct**: 22 pass; the others fail in our harness for environment reasons (no `mysql-test-run.pl`, see above).
* **pass** (proxy, no branching): the outcome equals direct for 38 of 38 files.
* **branch** (every table branched, session on a child branch): 8 pass; 9 diverge exactly like direct; 13 run to the end, where the differences were reviewed line by line: `EXPLAIN` output and status counters (the rewritten queries have other plans), `LIMIT` without `ORDER BY` choosing other rows, and the items noted in the table; 8 stop early, at refused or unimplemented features.

| test file | lines | direct | pass | branch |
|---|---|---|---|---|
| join | 2156 | pass | pass | runs to the end: `EXPLAIN` (incl. JSON) and status counters differ; one lost warning of an `INSERT … SELECT` source (fixed after this run) |
| join_nested | 1682 | pass | pass | runs to the end: `EXPLAIN` only |
| join_outer | 2787 | pass | pass | runs to the end: `EXPLAIN` only |
| derived | 3483 | FAIL | FAIL | stops where direct stops (a view definer account the harness doesn't create) |
| with_recursive | 7 | pass | pass | runs to the end: an error names row 2 instead of row 1; status counters |
| with_non_recursive | 7 | FAIL | FAIL | runs to the end: `SHOW CREATE VIEW` shows `DEFINER=root@%` (the proxy's backend account) where direct shows `root@localhost` |
| window_functions | 4450 | FAIL | FAIL | runs to the end: `SHOW CREATE VIEW` definer as above; `EXPLAIN` |
| window_functions_bugs | 1325 | pass | pass | **passes** |
| group_by | 3686 | FAIL | FAIL | stops at line 2990: `CREATE FUNCTION` (stored programs: parser gap, refused when they name branched tables) |
| distinct | 990 | FAIL | FAIL | same divergence as direct |
| having | 1022 | pass | pass | runs to the end: `EXPLAIN` only |
| union | 2859 | FAIL | FAIL | same divergence as direct |
| insert | 1077 | FAIL | FAIL | stops at line 539: `INSERT` through a join view (MySQL allows inserting into one table of a join view; not implemented) |
| insert_select | 351 | pass | pass | runs to the end: status counters only |
| insert_update | 987 | pass | pass | stops at line 639: a row alias with ON DUPLICATE KEY UPDATE (supported after this run) |
| update | 780 | pass | pass | stops at line 405: multi-table UPDATE changing a primary key and assigning another table (refused) |
| delete | 1026 | pass | pass | stops at line 642: a table without a primary key that a foreign key links to a branched one (refused: branched tables need a primary key) |
| multi_update | 842 | skip | skip | same divergence as direct |
| null | 324 | pass | pass | runs to the end: `EXPLAIN` only |
| func_group | 1540 | pass | pass | runs to the end: `EXPLAIN`; column names of SQL `EXECUTE` and the schema in a 1055 message (both fixed after this run) |
| case | 396 | pass | pass | **passes** |
| subquery_all | 11 | FAIL | FAIL | same divergence as direct |
| limit | 448 | pass | pass | **passes** |
| count_distinct | 269 | pass | pass | **passes** |
| type_decimal | 617 | pass | pass | **passes** |
| type_datetime | 882 | FAIL | FAIL | same divergence as direct |
| select_found | 239 | pass | pass | runs to the end: `EXPLAIN`; `LIMIT` without `ORDER BY` returns a different (equally valid) subset |
| key | 747 | pass | pass | stops at line 314: primary key change on a branched table (refused) |
| func_str | 2677 | FAIL | FAIL | same divergence as direct |
| func_math | 1271 | FAIL | FAIL | same divergence as direct |
| type_varchar | 180 | pass | pass | **passes** |
| type_enum | 392 | pass | pass | **passes** |
| type_set | 134 | pass | pass | **passes** |
| select_all | 4000 | FAIL | FAIL | runs to the end: `EXPLAIN`; `LIMIT` without `ORDER BY`; the 1176 message named the internal alias (fixed after this run) |
| order_by_all | 3000 | pass | pass | runs to the end: `EXPLAIN`; a stored procedure reads physical rows (stored programs aren't branch-aware) |
| view | 6439 | FAIL | FAIL | stops at line 291: multi-table UPDATE through a view with computed columns (not implemented) |
| temp_table | 451 | FAIL | FAIL | same divergence as direct |
| auto_increment | 404 | FAIL | FAIL | same divergence as direct |

## Bugs these suites found (all fixed)

In the proxy:

* warnings of a statement were lost when the proxy ran statements of its own
  afterwards; OK-packet info strings were dropped;
* `NO_BACKSLASH_ESCAPES` flag, `CLIENT_FOUND_ROWS`, long-data parameters,
  stale-connection handling, client collation and attributes, empty queries,
  TLS to the backend;
* `SQL PREPARE`/`EXECUTE` returned binary rows to a text query;
* `ONLY_FULL_GROUP_BY`: genuinely invalid queries on branched tables were
  accepted (also for self-joins);
* `UPDATE`/`DELETE` reading their own target in a subquery didn't give 1093;
* a primary key column without a default, hex literals as keys, prefix
  indexes on key columns, literal column names (`'0'` → `0`);
* primary-key updates were applied as a set; MySQL applies them row by row
  (a swap fails with 1062);
* string keys equal under the column's collation (`'abc'` / `'ABC'`) were
  different rows to the proxy: inserting one shadowed the other instead of
  failing with 1062;
* a native multi-statement query left a packet unread and dropped the
  connection; a prepared `CALL` with several result sets broke the protocol;
* the handshake reported autocommit off, so PyMySQL's `rollback()` undid
  nothing; `BRANCH CREATE` under `autocommit = 0` was never committed.

In the go-mysql library (vendored, patches in
[third_party/go-mysql/BRANCHMYSQL_PATCHES.md](../third_party/go-mysql/BRANCHMYSQL_PATCHES.md)):
`CLIENT_FOUND_ROWS`, long data, resultset warnings with `DEPRECATE_EOF`, OK
info strings (server and client side), multi-statements and multi-results.

## Running the suites

```sh
docker compose up -d mysql
export BM_TEST_BACKEND='root:root@tcp(127.0.0.1:13306)/'
go test ./internal/... ./test/...                       # integration + TPC-H (small)
BM_TPCH_SF=0.01 go test ./test/tpch -timeout 60m        # TPC-H, full
docker compose up -d --build proxy                      # driver suite against the proxy:
MYSQL_TEST_USER=app MYSQL_TEST_PASS=app MYSQL_TEST_ADDR=127.0.0.1:3307 MYSQL_TEST_DBNAME=gotest \
  go test github.com/go-sql-driver/mysql                # (create database gotest first)
docker compose build proxy && MTR_JOBS=16 test/mtr/run.sh && test/mtr/triage.py
```

The TPC-H test uses fixed database names: run one instance at a time.
`test/mtr/run.sh` needs the image `bm-mtr:8.4` (`docker build -t bm-mtr:8.4
test/mtr`: `mysql:8.4` plus the `mysql-community-test` RPM).
