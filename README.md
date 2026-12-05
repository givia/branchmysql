# BranchMySQL

A transparent MySQL proxy that gives every connection a **Git-like branch** of
the database. Branches are created instantly without copying data. A branch
inherits its parent's state as of the moment it was forked and stores only its
own changes. The application keeps its driver, its ORM and its SQL; only the
connection user name changes.

```text
integration                     (root: the shared integration database)
├── A        app+A@proxy        (sees integration as of A's fork + A's changes)
│   └── C    app+C@proxy        (sees A as of C's fork + C's changes)
└── B        app+B@proxy
```

This is a proof of concept. The [architecture document](docs/ARCHITECTURE.md)
lists exactly what is implemented, what is tested, and what is refused or
still open. Benchmarks are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Quick start

```sh
docker compose up -d --build           # MySQL 8.4 on :13306, proxy on :3307

# convert a table (one ALTER TABLE; existing rows become the root branch)
mysql -h127.0.0.1 -P3307 -uapp -papp app -e "BRANCH MANAGE customer"
mysql -h127.0.0.1 -P3307 -uapp -papp app -e "BRANCH CREATE feature FROM integration"

# the application only changes its user name
mysql -h127.0.0.1 -P3307 -u'app+feature' -papp app -e "UPDATE customer SET city = 'Rotterdam' WHERE id = 42"
```

`scripts/cli-acceptance.sh` walks through the spec's examples with the stock
`mysql` 8.4 client.

## Selecting a branch

* **Login name** `user+branch` (the transparent way: only connection config
  changes). A plain `user` gets the default branch (`-default-branch`, the
  root by default).
* **Proxy commands** (start with the word `BRANCH`, which is not valid MySQL,
  so they can't collide with application SQL):

| command | effect |
|---|---|
| `BRANCH CREATE <name> [FROM <parent>]` | fork at the parent's current committed revision (default parent: current branch) |
| `BRANCH USE <name> [AT <revision>]` | switch the session's branch; `AT` gives a read-only historical view |
| `BRANCH CURRENT` / `BRANCH LIST` | show the session's branch and chain / all branches |
| `BRANCH DELETE <name>` (or `DROP`) | delete a branch and all of its rows; refused for the root and default branches, a branch with children, and a branch in use by a session of this proxy |
| `BRANCH MANAGE <table> [<table> …]` | turn tables into branched tables (tables linked by foreign keys together) |
| `BRANCH TABLES` | list managed tables |
| `BRANCH STRATEGY <latest\|notexists\|window> [POINT ON\|OFF]` | per-session read plan (for benchmarking) |

## Running

```sh
branchmysql -listen :3307 -backend 127.0.0.1:3306 -backend-user root -backend-password … \
            -db app -users app:app -root-branch integration
```

Every flag also has an environment variable (`BM_LISTEN`, `BM_BACKEND`, …; see
`cmd/branchmysql/main.go`). The proxy creates its metadata tables
(`_bm_branches`, `_bm_tables`, `_bm_locks`, `_bm_views`, `_bm_catalog`) in
the `-db` database (or `-meta-db`) on start.

Other useful flags: `-meta-db <schema>` keeps the `_bm_*` metadata tables out
of the application schema, `-tls-cert/-tls-key` (or `-no-tls`) configure client
TLS, `-v` logs the SQL the proxy generates.

## Tests and benchmarks

```sh
docker compose up -d mysql
export BM_TEST_BACKEND='root:root@tcp(127.0.0.1:13306)/'
go test ./internal/... ./test/integration/ -v  # proxy in-process, go-sql-driver/mysql
go test ./test/tpch -v -timeout 60m            # TPC-H differential test (see below)
go run ./bench -out bench/results/results.md   # benchmarks
scripts/cli-acceptance.sh                      # stock mysql CLI (needs the compose proxy)
test/mtr/run.sh && test/mtr/triage.py          # MySQL's own regression suite
```

No local Go? Run the same commands in `golang:1.26` with `--network host`.
[docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) has the results of the
compatibility suites: TPC-H differential, the go-sql-driver/mysql test suite,
and MySQL's own `mysql-test` files.

## What works, in one paragraph

SELECT (JOINs, subqueries, CTEs, aggregation, set operations, every EXPLAIN
form); INSERT, INSERT IGNORE, `ON DUPLICATE KEY UPDATE`, REPLACE and
INSERT … SELECT; single- and multi-table UPDATE and DELETE; TRUNCATE (per
branch); schema changes (`ALTER TABLE`, `CREATE/DROP INDEX`, `RENAME TABLE`;
the schema is shared, data stays per branch); logical UNIQUE keys and foreign
keys (RESTRICT, CASCADE, SET NULL), enforced on the rows each branch can see;
primary-key updates; BEGIN/COMMIT/ROLLBACK, savepoints and autocommit with
atomic revision publication; READ COMMITTED, MySQL's default REPEATABLE READ
and SERIALIZABLE; logical row locks for every write path and
`SELECT … FOR UPDATE` (exclusive) / `FOR SHARE` (shared), with range
(predicate) locks against phantoms in REPEATABLE READ and SERIALIZABLE; multi-statement
queries; historical reads; prepared statements with binary-protocol results;
TLS; introspection (`SHOW CREATE TABLE`, `information_schema`) that shows the
application's schema; LAST_INSERT_ID, affected rows, warnings and MySQL error
codes; views over branched tables (read through each branch, updatable merge
views); SQL `PREPARE`/`EXECUTE`; `LOCK TABLES`; `LOAD DATA INFILE`; `CALL`
with several result sets (procedure bodies run inside MySQL and are not
branch-aware). Reads skip superseded versions using `superseded_at`, so long
row histories stay cheap. What isn't provided is **refused with error 1235**,
never silently approximated.
See [docs/ARCHITECTURE.md §7–8](docs/ARCHITECTURE.md#7-compatibility-status).
