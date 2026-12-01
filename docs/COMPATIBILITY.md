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

Run 13, on the build of this file's commit (38 files, longest first, 16 parallel stacks). In branch mode **every** table a test creates is branched, including tables without a primary key, which get an invisible row id. Earlier runs left those tables unbranched, which made branch mode look closer to direct than it was.

* **direct**: 22 pass. The others fail in our harness for environment reasons (see above).
* **pass** (proxy, no branching): the outcome equals direct for 38 of 38 files.
* **branch**: 2 pass and 2 diverge exactly like direct. **8 run to the end**; their remaining differences were reviewed and are listed in the table (mostly `EXPLAIN` output, because the rewritten queries have other plans). **26 stop early**. Of those, 15 stop at a feature the proxy refuses with error 1235 (stored programs naming branched tables, primary-key changes on branched tables, syntax the parser lacks). The rest stop at a wrong error code or a statement accepted that MySQL rejects; each is listed.

What "same divergence as direct" means: the direct run fails too, and the branch run's output differs from the expected result in exactly the same lines. The proxy changed nothing there. Because `mysqltest` stops at the first difference, the file is only covered up to that point in every mode.

| test file | lines | direct | pass | branch |
|---|---|---|---|---|
| join | 2156 | pass | pass | runs to the end; differences: `EXPLAIN` output and status counters only |
| join_nested | 1682 | pass | pass | runs to the end; differences: `EXPLAIN` output only |
| join_outer | 2787 | pass | pass | runs to the end; differences: `EXPLAIN` output only |
| derived | 3483 | FAIL | FAIL | stops where direct stops (line 120: a definer account the harness does not create) |
| with_recursive | 7 | pass | pass | line 484: `WITH … DELETE` on a branched table (refused) |
| with_non_recursive | 7 | FAIL | FAIL | line 187: a CTE named like a view hides the view (MySQL: 1356) — CTE scoping is approximate |
| window_functions | 4450 | FAIL | FAIL | line 340: `EXECUTE … USING` with a negative window-frame parameter gives 1064 instead of 3586 |
| window_functions_bugs | 1325 | pass | pass | line 637: the TiDB parser reads `a + INTERVAL(x) SECOND` differently (1064) |
| group_by | 3686 | FAIL | FAIL | line 853: a query MySQL rejects with 1054 (outer reference in HAVING subquery) is accepted |
| distinct | 990 | FAIL | FAIL | line 495: `SELECT … INTO @v1, @v2` (parser gap, refused) |
| having | 1022 | pass | pass | line 736: `CREATE FUNCTION` naming a branched table (stored programs: refused) |
| union | 2859 | FAIL | FAIL | line 197: a parenthesized query expression form the parser lacks (refused) |
| insert | 1077 | FAIL | FAIL | line 273: upsert through a join view — 1288 instead of MySQL's 1393 |
| insert_select | 351 | pass | pass | line 113: assigning a column of the SELECT's table in `ON DUPLICATE KEY UPDATE` — 1052 instead of 1054 |
| insert_update | 987 | pass | pass | line 665: a row-alias column list naming a column twice — accepted (MySQL: 1060) |
| update | 780 | pass | pass | line 193: an `ALTER TABLE` operation not supported on branched tables (refused) |
| delete | 1026 | pass | pass | line 197: `CHECK TABLE` (parser gap, refused) |
| multi_update | 842 | skip | skip | same divergence as direct |
| null | 324 | pass | pass | runs to the end; differences: `EXPLAIN` output only |
| func_group | 1540 | pass | pass | line 1443: `CREATE FUNCTION` naming a branched table (refused) |
| case | 396 | pass | pass | runs to the end; `EXPLAIN`, and an error message naming the internal alias `_bm_t` (fixed after this run) |
| subquery_all | 11 | FAIL | FAIL | line 445: 1241 instead of 1242 (error order) |
| limit | 448 | pass | pass | runs to the end; differences: `EXPLAIN` output and notes only |
| count_distinct | 269 | pass | pass | **passes** |
| type_decimal | 617 | pass | pass | **passes** |
| type_datetime | 882 | FAIL | FAIL | line 14: `CHECK TABLE` (parser gap, refused) |
| select_found | 239 | pass | pass | runs to the end; `EXPLAIN`, and `LIMIT` without `ORDER BY` returning a different (equally valid) set of rows |
| key | 747 | pass | pass | line 314: changing a branched table's primary key (refused) |
| func_str | 2677 | FAIL | FAIL | line 752: a character set introducer the parser lacks (refused) |
| func_math | 1271 | FAIL | FAIL | line 898: `CREATE TRIGGER` on a branched table (refused) |
| type_varchar | 180 | pass | pass | line 24: adding a primary key to a branched table (refused; MySQL: 1062) |
| type_enum | 392 | pass | pass | line 257: adding a primary key to a branched table (refused) |
| type_set | 134 | pass | pass | runs to the end; one warning names row 2 instead of row 1 |
| select_all | 4000 | FAIL | FAIL | line 1428: adding a primary key / AUTO_INCREMENT column to a branched table (refused) |
| order_by_all | 3000 | pass | pass | line 1916: a parenthesized query expression the parser lacks (refused) |
| view | 6439 | FAIL | FAIL | line 159: `DROP TABLE` of a view — 1235 instead of MySQL's 1051 |
| temp_table | 451 | FAIL | FAIL | line 193: `DROP TABLE IF EXISTS` under `LOCK TABLES` naming an unlocked table — 1100 (not reproduced yet) |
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
* with every table branched: temporary tables named like branched tables
  were refused (they now shadow them, as in MySQL), and branching a table
  next to a same-named temporary table altered the temporary one; upserts
  with rows colliding inside one statement failed with 1062;
  `information_schema.STATISTICS` produced invalid SQL for tables without
  indexes; several error codes (1052, 1066, 1093, 1110, 1175, 1347).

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
