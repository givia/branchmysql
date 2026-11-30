# BranchMySQL architecture

BranchMySQL is a MySQL wire-protocol proxy that gives each client connection a
*branch* of the database. A branch inherits its parent's data as of the moment
it was created and stores only its own changes. The application talks to the
proxy with its normal driver. Only the connection user name (or a proxy
command) selects the branch.

```text
application ──MySQL protocol──▶ BranchMySQL ──MySQL protocol──▶ MySQL 8.4 / InnoDB
                                  │  go-mysql server: handshake, COM_QUERY, COM_STMT_*
                                  │  TiDB parser: SQL → AST
                                  │  rewriter: table references → visible-row views
                                  │  write paths: lock, copy-up, native DML
                                  │  transaction manager: temp revisions, publication
                                  └  one pinned backend connection per client
```

## 1. Library evaluation

| Concern | Candidates | Choice and why |
|---|---|---|
| Wire protocol (server side) | **go-mysql-org/go-mysql** `server`; vitess `go/mysql`; dolthub/vitess; ProxySQL / MySQL Router (external C++ processes) | **go-mysql v1.16.0.** A small embeddable server with a pluggable `Handler` (COM_QUERY, COM_STMT_PREPARE/EXECUTE/CLOSE, COM_FIELD_LIST, COM_INIT_DB). It supports native and sha2 auth. It writes backend result packets through *byte for byte* (`Field.Data` and raw `RowDatas`), so column metadata and the text and binary row encodings stay exactly as MySQL produced them. Vitess's server is more complete but pulls in a very large module. ProxySQL and Router can't run AST rewrites (ProxySQL only has regex rules, which the spec rules out). |
| Wire protocol (backend) | go-mysql `client`; go-sql-driver/mysql | **go-mysql `client`.** It returns raw packets we can forward unchanged, including binary rows of server-side prepared statements. `database/sql` would decode them. |
| SQL parser | **pingcap/tidb `pkg/parser`**; vitess `sqlparser`; xwb1989/sqlparser (unmaintained) | **TiDB parser** (the version go-mysql pins). MySQL dialect: CTEs, window functions, LATERAL, locking clauses, `?` markers. It has full AST visitors and `Restore()` back to SQL. It is already a dependency of go-mysql. Caveat: it is TiDB's grammar, so a few MySQL 8.4 constructs may not parse. Those statements are refused when they mention a branched table, and passed through untouched otherwise (§7). |
| Test client | go-sql-driver/mysql v1.10.1; `mysql` 8.4 CLI | Both are standard clients and both are used in the tests (`test/integration`, `scripts/cli-acceptance.sh`). |

## 2. Data model

Every managed table keeps its columns and gains three:

```sql
branch_id  BIGINT  NOT NULL,
revision   BIGINT  NOT NULL,
is_deleted BOOLEAN NOT NULL,
PRIMARY KEY (branch_id, <logical pk...>, revision DESC),
KEY <each secondary index> (branch_id, <index cols...>, <pk...>, revision DESC),  -- UNIQUE ones become plain
KEY _bm_rev (branch_id, revision)           -- publication and per-branch history
[KEY _bm_autoinc (<auto_increment col>)]    -- InnoDB needs an index led by it
```

`BRANCH MANAGE <table>` performs this conversion in place (one `ALTER TABLE`).
Existing rows become revision 0 of the root branch. All branches share these
physical tables; no per-branch tables exist.

`revision DESC` is deliberate. Every visibility probe asks for the newest
version of a key, and with ascending order MySQL's antijoin read versions
oldest first, which made `NOT EXISTS` quadratic in a key's history. This was
measured (see BENCHMARKS.md), not assumed.

Global metadata tables:

| table | content |
|---|---|
| `_bm_branches` | id, name, parent_id, fork_revision (parent's head when forked), head_revision (last committed revision) |
| `_bm_tables` | managed tables and their logical primary keys |
| `_bm_locks` | logical lock records `(table_id, branch_id, lock_key)` |

**Revisions are per branch.** Each committed write transaction in a branch
publishes exactly one new revision, `head_revision + 1`. Creating a branch
inserts one row into `_bm_branches` and copies nothing (the tests check the
physical row count).

## 3. Visibility

A session on branch C has a *chain* of levels, nearest first:

```text
C  revision <= ∞ (live)   or <= n with BRANCH USE C AT n (read-only)
A  revision <= C.fork_revision
I  revision <= A.fork_revision
```

The visible version of a logical key is the newest version at the nearest level
that has one. A tombstone (`is_deleted = 1`) wins like any other version and
hides the key. Branches outside the chain are never read. Because ancestor
levels are capped at fixed fork revisions, later changes to a parent never
reach an existing child.

### Rewriting principle

Every managed table in a read position (FROM, JOIN, subquery, CTE body, both
sides of a set operation, INSERT ... SELECT source, UPDATE/DELETE subqueries) is
replaced by a derived table with the same alias. That derived table yields
exactly the visible rows, and only the application columns:

```sql
SELECT c.name, SUM(o.amount) FROM customer c JOIN orders o ON o.customer_id = c.id GROUP BY c.name
-- becomes
SELECT c.name, SUM(o.amount)
FROM (<visible rows of customer>) AS c JOIN (<visible rows of orders>) AS o ON o.customer_id = c.id
GROUP BY c.name
```

JOINs, subqueries, CTEs, aggregation, GROUP BY, ORDER BY, LIMIT and UNION
therefore need no special code: MySQL evaluates them over the visible rows.
`SELECT *` cannot see the metadata columns, and referring to them fails with
error 1054, as for any unknown column.

### View strategies (`BRANCH STRATEGY`, `-strategy`)

All strategies are tested to give identical results (the semantic test suite
runs against each one, and the benchmark aborts if they ever disagree).

1. **`latest`** (default). A candidate row `t` at level *i* is kept if (a) it is
   the newest eligible version of its key in its own branch, checked with
   `t.revision = (SELECT revision ... ORDER BY branch_id, pk, revision DESC LIMIT 1)`
   (one index read), and (b) no nearer level *j < i* has any eligible version
   (`NOT EXISTS`, one index read each). It has no window function or aggregate,
   so MySQL *merges* it into the outer query. The application's predicate is
   then evaluated against the metadata-prefixed indexes, e.g. `city = 'X'` uses
   `(branch_id, city, …)` once per level. Cost: (versions matching the
   predicate) × (1 + depth) index reads.
2. **Point lookup** (on by default). When the enclosing query fixes every PK
   column to a literal (`WHERE c.id = 42 AND …`, top-level conjuncts only;
   equality is null-rejecting, so this is safe under outer joins), the view
   becomes a `UNION ALL` of one `ORDER BY … LIMIT 1` per level plus "nearest
   level wins". Cost: about *depth* index reads, **independent of history
   length**. 3 layers × 1M updates of one record → 10 rows read.
3. **`notexists`**: the classic anti-join, "no better version exists". It is
   usually linear in matching versions thanks to the DESC index, but depending
   on statistics MySQL sometimes picks a quadratic plan (measured). It is kept
   for comparison only.
4. **`window`**: `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY level, revision DESC)`.
   It is the reference implementation and cheapest for full scans, but MySQL
   can only push PK predicates into it. Any other predicate scans the whole
   chain.

## 4. Writes

All writes go to the session's branch as new rows. Historical rows are never
updated or deleted (one exception: our own *uncommitted* rows, see §5).

| Statement | Execution |
|---|---|
| `INSERT … VALUES` | PK values must be literals (or omitted/NULL/DEFAULT/0 for AUTO_INCREMENT). Steps: lock each key; reject keys that are visible anywhere in the chain (1062, same message format as MySQL); drop our own uncommitted tombstones of those keys; insert with `branch_id, revision = temp, is_deleted = 0` appended. The original INSERT runs natively, so defaults, type conversion, AUTO_INCREMENT, `LAST_INSERT_ID()` and the OK packet are MySQL's own. `INSERT IGNORE` skips duplicates. |
| `INSERT … SELECT` | Supported when the PK is an omitted AUTO_INCREMENT column (every row is new). The source SELECT is rewritten like any read. |
| `UPDATE` (single table) | 1. Find the keys of visible rows matching WHERE/ORDER BY/LIMIT. 2. Lock them. 3. **Copy-up**: insert the now-visible version of each key into the branch as an uncommitted row (unless it already is one). 4. Run the application's UPDATE *natively*, restricted to those rows and re-checking WHERE. MySQL's own semantics therefore apply: left-to-right assignments, type conversion, matched vs changed counts, `CLIENT_FOUND_ROWS`, errors. |
| `DELETE` (single table) | Same as UPDATE, with `SET is_deleted = 1` as the native step: the tombstone. |
| `SELECT … FOR UPDATE / FOR SHARE` | Lock the keys of matching visible rows, plus the key from a full-PK equality even if no row exists yet. Then run a plain read. |
| Logical UNIQUE | After INSERT, or an UPDATE that assigns a unique column, has written its rows: lock each value the transaction now holds (lock key = the value's collation weight, `WEIGHT_STRING`, so `Ann`/`ann` collide under a `_ci` collation), then look for another **visible** row with the same value and a different primary key. A conflict returns MySQL's message (`Duplicate entry 'x' for key 't.idx'`) and the savepoint rolls the statement back. `NULL`s never conflict. Unlike InnoDB, which checks row by row, the check runs once per statement, so swapping two values in one UPDATE succeeds. `INSERT IGNORE`/`UPDATE IGNORE` hitting a conflict is refused (1235). |
| Logical foreign keys | `BRANCH MANAGE a b …` branches FK-linked tables together (refusing, with the list of missing tables, if a partner would stay unbranched), drops the physical constraints and keeps them as logical ones. **Child side** (INSERT, UPDATE of FK columns): lock the referenced parent key in the branch, with the same lock a parent DELETE takes, then require a visible parent, else MySQL's 1452 message. **Parent side** (DELETE): after tombstoning, a visible child still referencing the row gives 1451; `TRUNCATE` of a referenced table gives 1701. `SET foreign_key_checks = 0` disables both, as in MySQL. Only `RESTRICT`/`NO ACTION` rules and references to a primary or UNIQUE key are supported; `CASCADE`/`SET NULL`/`SET DEFAULT` tables are refused, as is updating a referenced UNIQUE column. |

A no-op UPDATE still copies the row up, so it creates a version identical to
its parent. This is harmless: the version is already snapshot-isolated.

## 5. Transactions

* Each client connection owns **one backend connection** for its whole
  lifetime, so transactions, session variables, temporary tables,
  `LAST_INSERT_ID()` and prepared state are pinned to it.
* Rows written in a transaction get a **temporary revision**
  `2^62 + (backend connection id << 24) + n`. It is unique among concurrently
  open transactions and larger than any committed revision, so a transaction
  reads its own writes (the newest version wins), and repeated updates of one
  row in one transaction update the same uncommitted row.
* **COMMIT** (explicit, autocommit, or before an implicitly committing
  statement such as DDL, `BEGIN` or `SET autocommit = 1`):
  `UPDATE _bm_branches SET head_revision = head_revision + 1` (X-locks the
  branch row), read the new head *R*, renumber the transaction's rows
  `temp → R` (via `_bm_rev`), then COMMIT. Holding the branch-row lock from
  allocation to commit means revisions are published in commit order and
  atomically. A concurrent `BRANCH CREATE` reads the last *committed* head, so
  it sees all or none of a transaction (tested).
* **ROLLBACK** is InnoDB's rollback. Uncommitted rows never had a real revision
  and simply disappear, and `head_revision` is unchanged (tested).
* Autocommit statements run in a proxy-managed `BEGIN … COMMIT`. Inside an
  explicit transaction each multi-step write runs under
  `SAVEPOINT _bm_stmt`, so a failing statement leaves nothing behind
  (statement atomicity). `autocommit = 0` is tracked. Deadlock (1213) aborts the
  transaction as in MySQL, and the proxy resets its state.
* The server status flags sent to the client (`IN_TRANS`, `AUTOCOMMIT`) come
  from the proxy's own transaction state, not from its internal statements.

### Isolation semantics (explicit)

The backend sessions run at **READ COMMITTED**, and the proxy provides
READ COMMITTED semantics:

| Property | Provided |
|---|---|
| Dirty reads | never: other transactions' rows are invisible (InnoDB) and their temp revisions never become visible |
| Read-your-own-writes | yes |
| Each statement sees | latest committed state of its own branch + own writes; ancestors frozen at fork revisions |
| Lost updates (`UPDATE … SET v = v + 1`, read-lock-modify with FOR UPDATE) | prevented: writers of a logical row in a branch serialize on its lock record and re-read the committed winner (tested with 8 concurrent writers) |
| Non-repeatable reads / phantoms between statements of one transaction | **possible** (as in InnoDB READ COMMITTED) |
| REPEATABLE READ / SERIALIZABLE | **not provided**. `SET [SESSION] TRANSACTION ISOLATION LEVEL …` or `transaction_isolation` to anything but READ COMMITTED fails with 1235. `@@transaction_isolation` honestly reports `READ-COMMITTED`. |
| Atomic, ordered revision publication | yes (§5) |

> **Unresolved:** MySQL's *default* is REPEATABLE READ. An application that
> silently relies on RR snapshots (re-reading inside a transaction and
> expecting the same answer) gets READ COMMITTED behavior. Implementing RR
> needs a transaction-wide snapshot of the own branch (pin the branch head at
> the first read and filter `revision <= pinned` plus own temp rows). That
> works for reads, but writes must then detect conflicting newer commits
> (first-committer-wins), which InnoDB RR itself does not do. It is a design
> decision still to be made.

## 6. Locking

| Kind | Status |
|---|---|
| **Primary-key row locks** | Implemented with logical lock records `_bm_locks(table_id, branch_id, lock_key)`, X-locked through `INSERT … ON DUPLICATE KEY UPDATE`. Every write path (INSERT, UPDATE, DELETE, SELECT FOR UPDATE/SHARE) takes them before reading the row it will write. They live in the *writer's branch*, so the same inherited row written in sibling branches never blocks (tested). Ancestor rows are never locked. Keys are locked in sorted order within a statement. |
| Lock on a missing key | Full-PK equality `FOR UPDATE` and every INSERT lock the key whether or not it exists, so concurrent inserts of the same key serialize (tested: exactly one of 6 succeeds). |
| Unique-value locks | Same lock table, keyed by (table, branch, index, value weight): concurrent writers of one value in one branch serialize, and the later one sees the earlier commit (tested: exactly one of 6 concurrent inserts of the same email succeeds). |
| FOR SHARE | Treated as exclusive (correct but less concurrent). |
| **Range locks / gap locks / next-key locks** | **Not implemented.** `FOR UPDATE` with a range predicate locks the rows it returns and nothing else. A concurrent insert into the range is not blocked. |
| Phantom prevention | Only for full-PK equality. Not for ranges. |
| NOWAIT / SKIP LOCKED / WAIT n, FOR UPDATE over joins | Refused (1235). |
| Deadlocks | Lock records are InnoDB rows, so InnoDB detects cycles and returns 1213. The proxy resets its transaction state. The commit-phase branch-row lock is always taken last and its holder never waits on key locks, so it cannot be part of a cycle. |

The lock table grows by one row per key ever written per branch. Purging rows
not locked by anyone is safe but not implemented.

## 7. Compatibility status

| Area | Status |
|---|---|
| Handshake/auth | `mysql_native_password` (default) or `caching_sha2_password`. Users are proxy users; the backend uses its own credentials. The branch is chosen by logging in as `user+branch`. The client's handshake collation, `CLIENT_FOUND_ROWS`, connection attributes and (for interactive clients) `interactive_timeout` are applied to the backend session. |
| TLS | client TLS with a configured certificate (`-tls-cert/-tls-key`) or a self-signed one generated at start-up. A TLS client gets a TLS backend leg too (backend certificate not verified). `SHOW STATUS LIKE 'Ssl%'` describes the backend leg. |
| COM_QUERY | yes. Multi-statement queries work when the client enables them (handshake flag or `COM_SET_OPTION`): each statement runs through the normal path, results are returned in order, and execution stops at the first error. Without the flag the answer is MySQL's own syntax error, with nothing executed. |
| Prepared statements | yes. COM_STMT_PREPARE counts `?` with the parser. Execute binds the values as literals into the AST, rewrites, and runs through a backend server-side prepare, so rows come back in the **binary protocol** with MySQL's own metadata. Prepare reports 0 result columns (drivers that need result metadata at prepare time, e.g. some JDBC paths, are untested). Binary DATE/TIME parameters are decoded (implemented but untested: go-sql-driver sends times as strings). |
| Result metadata | forwarded unchanged from MySQL. Columns of rewritten queries would report the internal derived table as `org_table` and no schema. The proxy restores `schema`, `org_table` and `PRI_KEY` for columns of managed tables (checked with `mysql --column-type-info`). `NO_DEFAULT_VALUE` and secondary-index `PART_KEY` flags are still missing. Unaliased expression columns keep MySQL's names (the original text, e.g. `a+1`), not the rewritten text. |
| Error codes | backend errors forwarded unchanged. Proxy errors use MySQL codes: 1062 duplicate, 1054 unknown column, 1235 not supported, 1792 read-only historical session. |
| Affected rows, LAST_INSERT_ID, AUTO_INCREMENT | MySQL's own, because the final step is native. `CLIENT_FOUND_ROWS` is propagated to the backend connection. AUTO_INCREMENT counters are shared by all branches (globally unique ids, gaps per branch). |
| OK-packet info string ("Rows matched: …", "Records: …") | forwarded (two go-mysql patches) |
| Warnings | warning counts forwarded for OK packets and result sets. When the proxy runs statements of its own after the user's (COMMIT, unique checks, auto-manage), it captures the user statement's warnings first and answers `SHOW WARNINGS` / `SHOW COUNT(*) WARNINGS` itself. Rows skipped by `INSERT IGNORE` in the proxy produce no warning. |
| Session variables, `USE`, `SHOW` | passed through |
| Connection pooling | none in the proxy (1:1). Client-side pools work normally. COM_RESET_CONNECTION rolls back. The proxy enforces the session's `wait_timeout` on idle clients and closes the client when its backend connection dies, so drivers discard dead connections as they would with MySQL. |
| DDL and utility statements | allowed on unmanaged tables (proxy commits its transaction first). On branched tables: `TRUNCATE` empties the table **in the session's branch** (tombstones; AUTO_INCREMENT is not reset); `CREATE TABLE … AS SELECT` copies the branch's visible rows; `ANALYZE TABLE` is passed through; every `EXPLAIN` form (including `FORMAT=TREE` and `ANALYZE`, which the TiDB parser doesn't know) shows the plan of the rewritten query. Any other DDL naming a managed table (`ALTER`, `CREATE INDEX`, views, `CREATE TABLE … LIKE`) is refused. |
| Schema introspection | `SHOW CREATE TABLE`, `SHOW COLUMNS` and `information_schema` **expose the metadata columns** (COM_FIELD_LIST filters them). ORMs that introspect will see them. The `_bm_*` metadata tables can be moved out of the application schema with `-meta-db`. |
| Views, stored routines, triggers | **unsafe**: their bodies run inside MySQL and read physical rows. Creating views over managed tables is refused. Existing views and `CALL` are not analyzed. Managing a table with triggers is refused. |
| Logical UNIQUE | implemented (see §4). UNIQUE indexes on a column prefix are refused. |
| Foreign keys | implemented for `RESTRICT`/`NO ACTION` (see §4). `CASCADE`, `SET NULL` and `SET DEFAULT` rules are refused when branching the table. |
| `ONLY_FULL_GROUP_BY` | MySQL accepts `SELECT name … GROUP BY id` when `id` is the primary key. After rewriting, the physical key includes `branch_id` and `revision`, so MySQL rejects it (1055). The proxy then retries that rewritten query once without `ONLY_FULL_GROUP_BY`, so such queries work; a query that is genuinely invalid under the mode, on branched tables, is accepted too. |
| REPLACE, ON DUPLICATE KEY UPDATE, PK updates, multi-table UPDATE/DELETE, INSERT … SELECT with explicit PKs, non-literal PK values, LOAD DATA, PARTITION selection | refused with 1235 |
| Statements the parser cannot parse | passed through if their text names no managed table, otherwise refused |

## 8. Open correctness issues

1. **Isolation is READ COMMITTED** (see §5), not MySQL's default REPEATABLE READ.
2. **No range, gap or next-key locking.** Range `FOR UPDATE` and range
   UPDATE/DELETE do not prevent phantoms. An UPDATE's candidate set is
   computed before its locks are granted. Rows that start matching because
   another transaction commits while we wait are missed, like InnoDB's RC
   semi-consistent read. Rows that stop matching are filtered by the re-check.
3. **Cascading foreign keys** (`ON DELETE CASCADE`, `SET NULL`, `SET DEFAULT`
   and `ON UPDATE` actions) are not implemented: tables using them can't be
   branched yet. They would be proxy-driven writes on the child tables.
   `RESTRICT`/`NO ACTION` foreign keys and logical UNIQUE keys are enforced
   (§4). Both are checked once per statement, not row by row. Branching
   FK-linked tables is several DDL statements and is not atomic.
4. **String primary keys under case-insensitive collations.** PK lock keys use the
   value's bytes, so `'a'` and `'A'` take different locks while MySQL treats
   them as equal. Concurrent inserts differing only in case can both pass the
   duplicate check. Integer keys are exact.
5. **Metadata in introspection** (§7). ORMs reading `information_schema`
   see `branch_id/revision/is_deleted`.
6. **Views, stored routines and existing triggers** bypass rewriting.
7. **Stored routines** (`CREATE PROCEDURE … BEGIN … END`) can't be parsed
   by the TiDB parser, so multi-statement scripts containing them fail with a
   syntax error. Out of scope for now; their bodies would bypass rewriting
   anyway (item 6).
8. **The catalog is per proxy process.** Managing a table through one proxy
   is not seen by another running proxy until it restarts. Branch rows are
   immutable apart from `head_revision` and are reloaded on a miss.
9. **CTE name shadowing** is approximate. A CTE named like a managed table
   hides the managed table in the whole statement, not only in its scope.
10. **Expression PKs**: a PK value given as a non-literal expression, or an
    omitted PK column (other than AUTO_INCREMENT) whose default is an
    expression, is refused rather than evaluated. Literal defaults work.
11. **Copy-up of no-op updates** creates a version (harmless semantically; it
    costs space).
12. **Full scans** with `latest`/`notexists` cost (1 + depth) index reads per
    physical version. `window` is cheaper for those. A planner choosing per
    query is future work.
13. **Visibility cost grows with history *for non-PK predicates***: every
    version matching the predicate is a candidate. A `superseded_at` column
    maintained at publication (valid-time interval) would let live own-branch
    reads skip superseded versions entirely. This is the main performance
    follow-up.
