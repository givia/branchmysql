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
| `BRANCH MANAGE <table>` | turn a table into a branched table |
| `BRANCH TABLES` | list managed tables |
| `BRANCH STRATEGY <latest\|notexists\|window> [POINT ON\|OFF]` | per-session read plan (for benchmarking) |

## Running

```sh
branchmysql -listen :3307 -backend 127.0.0.1:3306 -backend-user root -backend-password … \
            -db app -users app:app -root-branch integration
```

Every flag also has an environment variable (`BM_LISTEN`, `BM_BACKEND`, …; see
`cmd/branchmysql/main.go`). The proxy creates its metadata tables
(`_bm_branches`, `_bm_tables`, `_bm_locks`) in the `-db` database on start.

## Tests and benchmarks

```sh
docker compose up -d mysql
export BM_TEST_BACKEND='root:root@tcp(127.0.0.1:13306)/'
go test ./test/integration/ -v        # starts the proxy in-process, uses go-sql-driver/mysql
go run ./bench -out bench/results/results.md
scripts/cli-acceptance.sh             # needs the compose proxy too
```

No local Go? Run the same commands in `golang:1.26` with `--network host`.

## What works, in one paragraph

SELECT (with JOINs, subqueries, CTEs, aggregation, set operations, ORDER BY,
LIMIT); single-table INSERT, UPDATE and DELETE (including ORDER BY/LIMIT and
subqueries); INSERT IGNORE; INSERT … SELECT with AUTO_INCREMENT keys;
BEGIN/COMMIT/ROLLBACK, savepoints and autocommit on/off with atomic revision
publication; logical primary-key row locks for every write path and
`SELECT … FOR UPDATE/SHARE`; historical reads; prepared statements with
binary-protocol results; LAST_INSERT_ID, affected rows and MySQL error codes.
Isolation is **READ COMMITTED**. Range/gap locking, logical UNIQUE and foreign
keys, REPLACE/ON DUPLICATE KEY UPDATE, multi-table DML and DDL on branched
tables are **refused with error 1235**, never silently approximated. See
[docs/ARCHITECTURE.md §7–8](docs/ARCHITECTURE.md#7-compatibility-status).
