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

Every managed table keeps its columns and gains four:

```sql
branch_id     BIGINT  NOT NULL,
revision      BIGINT  NOT NULL,
is_deleted    BOOLEAN NOT NULL,
superseded_at BIGINT  NOT NULL DEFAULT 0,   -- revision of the next version in the branch
PRIMARY KEY (branch_id, <logical pk...>, revision DESC),
KEY <each secondary index> (branch_id, <index cols...>, <pk...>, revision DESC),  -- UNIQUE ones become plain
KEY _bm_rev (branch_id, revision)           -- publication and per-branch history
[KEY _bm_autoinc (<auto_increment col>)]    -- InnoDB needs an index led by it
```

A table without a primary key first gets an invisible
`_bm_rowid BIGINT UNSIGNED AUTO_INCREMENT` column as its logical key (like
MySQL's generated invisible primary keys): `SELECT *`, `INSERT` without a
column list and introspection don't see it, and duplicate rows stay
separate rows.

`BRANCH MANAGE <table>` performs this conversion in place (one `ALTER TABLE`).
Existing rows become revision 0 of the root branch. All branches share these
physical tables; no per-branch tables exist.

`revision DESC` is deliberate. Every visibility probe asks for the newest
version of a key, and with ascending order MySQL's antijoin read versions
oldest first, which made `NOT EXISTS` quadratic in a key's history. This was
measured (see BENCHMARKS.md), not assumed.

`superseded_at` is set when a commit publishes revision *R*: the versions of
the written keys in the same branch get `superseded_at = R`. A version whose
`superseded_at` lies within what a reader may see of that branch (any
non-zero value for the branch head, `≤ bound` for an ancestor or a snapshot)
can't be the visible one, so every read plan filters it out before probing
for newer versions. `0` means "not known to be superseded", which is always
safe: tables branched by older versions get the column added instantly and
are marked from then on.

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
| `INSERT … VALUES` | For each row: its primary key (literals; non-literal expressions such as `UUID()` are evaluated once; DEFAULT/omitted takes the column's literal default; AUTO_INCREMENT keys are generated). Lock each key, look for conflicts among the visible rows (the key, then each logical UNIQUE key in definition order), then insert natively with `branch_id, revision = temp, is_deleted = 0` appended: defaults, type conversion, AUTO_INCREMENT, `LAST_INSERT_ID()` and the OK packet are MySQL's own. A duplicate returns MySQL's 1062 message. |
| `INSERT IGNORE` | Rows conflicting on the key or a UNIQUE key are skipped. |
| `INSERT … ON DUPLICATE KEY UPDATE` | The conflicting row (key first, then UNIQUE keys, as MySQL) is copied into the branch, and a UNIQUE-key conflict aims the row at that row's key; MySQL then runs the upsert natively, so `VALUES()`, 1/2/0 affected rows and `LAST_INSERT_ID` behave as in MySQL. An update that assigns primary-key columns runs row by row instead: insert, or an UPDATE of the first conflicting row (which may move its key, below) with `VALUES()` bound to the row. Assigning a column that a foreign key references (other than the primary key) is refused. |
| `REPLACE` | Every conflicting row (key and UNIQUE keys) is tombstoned first, with foreign keys applied as for a DELETE, then the row is inserted; affected rows = deleted + inserted, as in MySQL. |
| `INSERT … SELECT` | Omitted AUTO_INCREMENT key: one native INSERT … SELECT from the rewritten source. Otherwise the (rewritten) SELECT runs first and its rows take the per-row path above, so IGNORE / upserts / REPLACE work too. |
| `UPDATE` (single table) | 1. Find the keys of visible rows matching WHERE/ORDER BY/LIMIT. 2. Lock them. 3. **Copy-up**: insert the now-visible version of each key into the branch as an uncommitted row (unless it already is one). 4. Run the application's UPDATE *natively*, restricted to those rows and re-checking WHERE. MySQL's own semantics therefore apply: left-to-right assignments, type conversion, matched vs changed counts, `CLIENT_FOUND_ROWS`, errors. |
| `UPDATE` assigning primary-key columns | A moved row: one SELECT over the visible rows computes every matching row's new values (MySQL's left-to-right assignment order), the old versions are tombstoned, and the new versions go through the INSERT path (duplicate keys, UNIQUE, child FKs), so swapping keys works. Children referencing a moved key follow `ON UPDATE CASCADE` / `SET NULL` in the branch, or block it (`RESTRICT`, 1451). `UPDATE IGNORE` changing keys is refused. |
| `DELETE` (single table) | Same as UPDATE, with `SET is_deleted = 1` as the native step: the tombstone. |
| `UPDATE/DELETE IGNORE` | As MySQL: errors that IGNORE downgrades, such as "Subquery returns more than 1 row" in the WHERE, skip the row with a warning (the key query is re-run as `CREATE TEMPORARY TABLE … IGNORE SELECT`). |
| Multi-table `UPDATE` / `DELETE` | For each branched target: find its keys with the original joins and WHERE (read through the branch), lock and copy them up; then run the statement natively with each target restricted to the transaction's rows while the other branched tables read through the branch (materialized for self-joins, which MySQL would otherwise refuse with 1093). A multi-table DELETE writes tombstones through a multi-table UPDATE (same row count). Deleting from branched and unbranched tables in one statement is refused. |
| `LOAD DATA INFILE` | Server-side files: MySQL parses the file into a temporary table with the table's columns (so FIELDS/LINES options, column lists, user variables and SET are MySQL's own), then the rows take the INSERT path with IGNORE / REPLACE / duplicate-key error; the OK info is `Records: … Deleted: … Skipped: …`. `LOAD DATA LOCAL` into branched tables is refused. |
| `TRUNCATE` | Tombstones every visible row in the session's branch (commits first, reports 0 rows). AUTO_INCREMENT is not reset (the counter is shared by all branches). |
| `SELECT … FOR UPDATE / FOR SHARE` | Lock the keys of matching visible rows, plus the key from a full-PK equality even if no row exists yet. Then read the latest committed state. |
| Logical UNIQUE | After a write: lock each value the transaction now holds (lock key = the value's collation weight, `WEIGHT_STRING`, so `Ann`/`ann` collide under a `_ci` collation), then look for another **visible** row with the same value and a different primary key (MySQL's 1062 message; the savepoint rolls the statement back). `NULL`s never conflict. Checked once per statement, not row by row, so swapping two values in one UPDATE succeeds. |
| Logical foreign keys | `BRANCH MANAGE a b …` branches FK-linked tables together (refusing, with the list of missing tables, if a partner would stay unbranched), drops the physical constraints and keeps them as logical ones. **Child side** (INSERT, UPDATE of FK columns): lock the referenced parent key in the branch, with the same lock a parent DELETE takes, then require a visible parent (1452). **Parent side** (DELETE, REPLACE): `RESTRICT`/`NO ACTION` refuse while a visible child references the row (1451); `ON DELETE CASCADE` deletes those children in the branch, recursively up to MySQL's 15 levels; `ON DELETE SET NULL` clears their FK columns. `TRUNCATE` of a referenced table gives 1701. `SET foreign_key_checks = 0` disables all of it, as in MySQL. References must target a primary or UNIQUE key. `ON UPDATE` rules apply when a referenced primary key moves (CASCADE and SET NULL when the child's referencing columns are not part of its own primary key; otherwise refused); updating a referenced non-key UNIQUE column is refused. |

A no-op UPDATE still copies the row up, so it creates a version identical to
its parent. This is harmless: the version is already snapshot-isolated.

### Schema changes

The schema is shared by every branch (DDL changes the physical table); the
data stays per branch. On branched tables:

| Change | Handling |
|---|---|
| `ADD`/`MODIFY`/`CHANGE`/`RENAME`/`DROP COLUMN`, `ALTER COLUMN … DEFAULT`, table options, `CHECK` | passed through; metadata column names are reserved; dropping or renaming key, UNIQUE or FK columns is refused |
| `ADD INDEX`, `CREATE INDEX` | rewritten to `(branch_id, cols…, pk…, revision DESC)`; the original columns are recorded for introspection |
| `ADD UNIQUE`, `CREATE UNIQUE INDEX` | validated against the visible rows of **every** branch (1062 naming the branch on a duplicate), then a plain index plus a logical UNIQUE key |
| `DROP INDEX`, `RENAME INDEX`, `DROP FOREIGN KEY`, `RENAME TABLE` / `ALTER … RENAME` | metadata follows (foreign keys pointing at a renamed table too) |
| primary key changes, adding foreign keys, FULLTEXT/SPATIAL, partitioning, other engines | refused (1235) |

`ANALYZE TABLE` is passed through; `CREATE TABLE … AS SELECT` copies the
branch's visible rows; `CREATE TABLE … LIKE` a branched table copies its
application-level definition (without foreign keys, as MySQL); `CREATE TABLE`
with foreign keys to branched tables creates a branched table with logical
foreign keys.

**Views** over branched tables are *logical*: `CREATE [OR REPLACE] VIEW`
stores the original SELECT in the metadata (`_bm_views`) and every read of
the view is expanded into it and then read through the session's branch, so
each branch sees the view over its own data (views over views too). A
physical placeholder view keeps `SHOW TABLES`, `SHOW COLUMNS` and tools
working; `SHOW CREATE VIEW` shows the original definition. **Merge views**
(one table, no aggregation/DISTINCT/LIMIT/window, plain columns, WHERE
subqueries not reading the base table) are updatable: in an INSERT, UPDATE or
DELETE target position the view becomes its base table and its WHERE is added
to the statement, so the normal branched write path applies. Views that
rename columns (column lists, aliases) or compute some are writable too:
references are translated to the base columns; assigning a computed column
gives 1348 and INSERT without a column list into such a view 1471, as in
MySQL. Other views give MySQL's "not updatable" error.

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
  atomically. A concurrent `BRANCH CREATE` reads the parent's head with a
  shared lock on its row, so it waits for a committing transaction and sees
  all or none of it (tested).
* **BRANCH DELETE** takes the branch row's X lock, refuses if other branches
  were forked from it, and renames the row to `#deleted-<id>` in one short
  transaction. From then on nobody can log in to it, fork it or commit to it
  (the commit's `UPDATE` excludes renamed rows; a transaction open on it in
  another proxy process fails at COMMIT and rolls back). Its rows and lock
  records are then deleted in batches of 10,000, and finally the branch row.
  A deletion that stops half-way (for example, a lock wait timeout behind a
  long transaction) is finished by the maintenance task. In this proxy
  process, a branch some session is using cannot be deleted; sessions of
  other proxy processes still on it keep reading until they switch, and
  their reads miss the rows already deleted.
* **ROLLBACK** is InnoDB's rollback. Uncommitted rows never had a real revision
  and simply disappear, and `head_revision` is unchanged (tested).
* Autocommit statements run in a proxy-managed `BEGIN … COMMIT`. Inside an
  explicit transaction each multi-step write runs under
  `SAVEPOINT _bm_stmt`, so a failing statement leaves nothing behind
  (statement atomicity). `autocommit = 0` is tracked. Deadlock (1213) aborts the
  transaction as in MySQL, and the proxy resets its state.
* The server status flags sent to the client (`IN_TRANS`, `AUTOCOMMIT`,
  `NO_BACKSLASH_ESCAPES`) come from the proxy's own state, not from its
  internal statements.

### Isolation semantics (explicit)

The proxy tracks the isolation level as MySQL does: the session level (MySQL's
default REPEATABLE READ unless changed), one-shot `SET TRANSACTION ISOLATION
LEVEL`, and `@@transaction_isolation`, which reports what the application set.
Backend transactions themselves always run at READ COMMITTED, because the
proxy's own reads (key lookups, re-reads after a lock) need the latest
committed state.

| Property | Provided |
|---|---|
| Dirty reads | never on branched tables (other transactions' rows are invisible and their temp revisions are never published) |
| Read-your-own-writes | yes |
| REPEATABLE READ (default) | plain reads in a transaction see the own branch as of a **snapshot revision** pinned at the first plain read (or at `START TRANSACTION WITH CONSISTENT SNAPSHOT`), plus the transaction's own rows; ancestors are frozen at fork revisions anyway. Locking reads (`FOR UPDATE/SHARE`) and writes read the latest committed state, exactly like InnoDB's "current reads", so a transaction that updates a row then sees the row as updated from the latest version (tested against InnoDB's documented behavior) |
| READ COMMITTED | each statement sees the latest committed state + own writes |
| READ UNCOMMITTED | served as READ COMMITTED on branched tables (stricter, never dirty) |
| SERIALIZABLE | as InnoDB: inside a transaction, a plain single-table SELECT becomes `FOR SHARE` (shared key locks + range lock); joins, subqueries and aggregates take a whole-table range lock per branched table read (conservative: write skew is impossible, at some concurrency cost). Autocommit reads stay non-locking. Tested: a writer into a read range waits; two transactions that read then insert into the same range end with one deadlock victim |
| Lost updates (`UPDATE … SET v = v + 1`, read-lock-modify with FOR UPDATE) | prevented at every level: writers of a logical row in a branch serialize on its lock record and re-read the committed winner (tested with 8 concurrent writers) |
| Phantoms for writes and locking reads | prevented in REPEATABLE READ by predicate locks (§6); possible in READ COMMITTED, as in InnoDB |
| Atomic, ordered revision publication | yes |

**Limitation:** inside a transaction, *unbranched* tables read at READ
COMMITTED (the backend transaction's level), not at the session's level.
Autocommit statements on them run at the session's level natively.

## 6. Locking

| Kind | Status |
|---|---|
| **Primary-key row locks** | Implemented with logical lock records `_bm_locks(table_id, branch_id, lock_key)`, X-locked through `INSERT … ON DUPLICATE KEY UPDATE`. Every write path takes them before reading the row it will write. They live in the *writer's branch*, so the same inherited row written in sibling branches never blocks (tested). Ancestor rows are never locked. Keys are locked in sorted order within a statement. |
| Lock on a missing key | Full-PK equality `FOR UPDATE` and every INSERT lock the key whether or not it exists, so concurrent inserts of the same key serialize (tested: exactly one of 6 succeeds). |
| Unique-value locks | Same lock table, keyed by (table, branch, index, value weight): concurrent writers of one value in one branch serialize (tested). |
| Foreign-key locks | A child write locks the referenced parent key (PK or unique-value lock), the same lock a parent DELETE takes, so a child insert and a parent delete serialize in either order (tested both ways). |
| FOR SHARE | Shared: lock records are created on a side autocommit connection and read `FOR SHARE` in the transaction, so readers don't block each other; a writer of the key waits. |
| **Range / gap / next-key locks** | **Predicate locks**, the branch-scoped equivalent. In a REPEATABLE READ transaction (InnoDB takes gap locks only there), a locking read or single-table UPDATE/DELETE whose WHERE is not a full-PK equality registers the WHERE on (table, branch) until the transaction ends, after its key locks are granted. A writer whose new or moved rows match another transaction's predicate undoes its statement, waits for that transaction and runs the statement again (an insert waiting on a gap lock). The predicate holder first waits for other transactions' uncommitted rows in the branch (probed with `FOR SHARE NOWAIT`, waited for in the proxy). Other branches are never blocked. Tested: inserts and updates into a locked range wait, the range is phantom-free, READ COMMITTED takes no range locks, lock wait timeout and deadlock. A multi-table UPDATE/DELETE locks each target table as a whole in the branch (its condition spans other tables), as does SERIALIZABLE for reads it can't express as one predicate. |
| `NOWAIT` / `SKIP LOCKED` | On single-table `FOR UPDATE` / `FOR SHARE` reads of a branched table. Missing lock records are created on a side connection, then locked in the transaction with the same option, so InnoDB itself skips or refuses (3572) records other transactions hold. `SKIP LOCKED` locks candidate rows in order only until `LIMIT` (offset included) is filled, re-checks each locked row against the `WHERE` (its holder may have changed it), and reads only the rows it locked. Neither takes a predicate lock (InnoDB's options also concern row locks only). Under autocommit the rows locked by others are still skipped or refused. A lock record that another transaction is creating at that moment (a new key it is inserting) is waited for up to one second, then counted as locked. Tested: a job queue with 8 concurrent workers claims each of 40 jobs exactly once. |
| `WAIT n`, FOR UPDATE over joins | Refused (1235). (`WAIT n` is not MySQL syntax.) |
| `LOCK TABLES` | Per-branch emulation: a proxy transaction from `LOCK TABLES` to `UNLOCK TABLES` holds a table-level lock record per table (shared for READ, exclusive for WRITE: LOCK TABLES sessions exclude each other as in MySQL) and a whole-table range lock (other sessions' writes to the table in the branch wait). 1100 for unlocked branched tables and 1099 for writes to READ-locked ones; COMMIT keeps the locks; with autocommit the work commits at UNLOCK TABLES or disconnect. Not emulated: a WRITE lock does not block other sessions' plain reads (they see the last committed state). Locking branched and unbranched tables together is refused. |
| Deadlocks | Lock records are InnoDB rows, so InnoDB detects cycles among key locks and returns 1213. Waits for predicate locks happen in the proxy, which keeps a wait-for graph and returns 1213 (rolling the transaction back) when a wait would close a cycle; waits honor `innodb_lock_wait_timeout` (1205). A cycle that mixes a key-lock wait inside InnoDB with a predicate wait in the proxy is not detected and ends with the lock wait timeout. The commit-phase branch-row lock is always taken last and its holder never waits on key locks, so it cannot be part of a cycle. |

The lock table grows by one row per key written per branch; a background task
deletes records no transaction holds (`SKIP LOCKED`) every minute, one batch
per statement so that it holds them for milliseconds only (a `NOWAIT` reader
that meets it retries once).

## 7. Compatibility status

| Area | Status |
|---|---|
| Handshake/auth | `mysql_native_password` (default) or `caching_sha2_password`. Users are proxy users; the backend uses its own credentials. The branch is chosen by logging in as `user+branch`. The client's handshake collation, `CLIENT_FOUND_ROWS`, connection attributes and (for interactive clients) `interactive_timeout` are applied to the backend session. |
| TLS | client TLS with a configured certificate (`-tls-cert/-tls-key`) or a self-signed one generated at start-up. A TLS client gets a TLS backend leg too (backend certificate not verified). `SHOW STATUS LIKE 'Ssl%'` describes the backend leg. |
| COM_QUERY | yes. Multi-statement queries work when the client enables them (handshake flag or `COM_SET_OPTION`): each statement runs through the normal path, results are returned in order, and execution stops at the first error. Without the flag the answer is MySQL's own syntax error, with nothing executed. |
| Prepared statements | yes. COM_STMT_PREPARE counts `?` with the parser. Execute binds the values as literals into the AST, rewrites, and runs through a backend server-side prepare, so rows come back in the **binary protocol** with MySQL's own metadata. Prepare reports the real result columns (the rewritten statement is prepared on the backend for its metadata). SQL-level `PREPARE`/`EXECUTE`/`DEALLOCATE` work too (emulated for statements over branched tables). Long-data parameters work (go-mysql patch). |
| Result metadata | forwarded from MySQL. For columns of branched tables the proxy restores `schema`, `org_table` and `PRI_KEY` (the rewrite would report the internal derived table). Unaliased expression columns keep MySQL's names (the original text, e.g. `a+1`). `NO_DEFAULT_VALUE` and secondary-index `PART_KEY` flags are missing. |
| Error codes | backend errors forwarded unchanged. Proxy errors use MySQL's codes and messages: 1062, 1054, 1451, 1452, 1701, 1792 (read-only historical session), 3008 (cascade depth), 1235 (not supported). |
| Affected rows, LAST_INSERT_ID, AUTO_INCREMENT | MySQL's own, because the final step is native. AUTO_INCREMENT counters are shared by all branches (globally unique ids, gaps per branch). |
| OK-packet info string, warnings | forwarded. When the proxy runs statements of its own after the user's (COMMIT, constraint checks, auto-manage), it captures the user statement's warnings first and answers `SHOW WARNINGS` / `SHOW COUNT(*) WARNINGS` itself. |
| Session variables, `USE`, `SHOW` | passed through (introspection of branched tables: below) |
| Connection pooling | none in the proxy (1:1). Client-side pools work normally. COM_RESET_CONNECTION rolls back. The proxy enforces the session's `wait_timeout` on idle clients and closes the client when its backend connection dies, so drivers discard dead connections as they would with MySQL. |
| Schema introspection | `SHOW [FULL] COLUMNS`/`DESCRIBE`, `SHOW INDEX` and `SHOW CREATE TABLE` show the application's schema: no metadata columns or internal indexes, the logical primary key, the original index columns, `UNIQUE KEY`s and logical foreign keys (`SHOW CREATE TABLE` output recreates the original table; tested). `information_schema` `COLUMNS`, `STATISTICS`, `KEY_COLUMN_USAGE`, `TABLE_CONSTRAINTS` and `REFERENTIAL_CONSTRAINTS` are rewritten the same way. In `STATISTICS`, `SEQ_IN_INDEX` is renumbered and logical UNIQUE keys report `NON_UNIQUE = 0`. Use `-meta-db` to keep the `_bm_*` tables out of the application schema. |
| `ONLY_FULL_GROUP_BY` | MySQL accepts `SELECT name … GROUP BY id` when `id` is the primary key. After rewriting, the physical key includes `branch_id` and `revision`, so MySQL rejects it (1055). The proxy then prepares the original statement against temporary tables with the logical definitions: if it fails there too the error is the application's (returned as is), otherwise the rewritten query runs without `ONLY_FULL_GROUP_BY`. |
| Views | over branched tables: logical views (§4), read through the branch; merge views are updatable. Views created *before* their tables were branched are physical views and read physical rows: recreate them through the proxy. |
| Stored routines, triggers | **unsafe**: their bodies run inside MySQL and read physical rows. `CALL` is not analyzed. Branching a table with triggers is refused. |
| Refused with 1235 | FOR UPDATE over joins, `LOAD DATA LOCAL` into branched tables, PARTITION selection, `UPDATE IGNORE` changing keys, LOCK TABLES of branched and unbranched tables together, the DDL listed in §4 |
| Statements the parser cannot parse | passed through if their text names no managed table, otherwise refused |

## 8. Open issues

1. **Range locking is predicate-based and per proxy process.** Predicate
   locks live in the proxy's memory. Multi-table UPDATE/DELETE lock whole
   target tables (per branch). An UPDATE's candidate set is computed before its
   locks are granted, so rows committed while it waits for a key lock are not
   included in that statement (later inserts into the range are blocked).
   Cycles mixing InnoDB key-lock waits and proxy predicate waits end in a lock
   wait timeout instead of a deadlock error.
2. **Unbranched tables in transactions** read at READ COMMITTED (§5).
3. **Constraints are checked once per statement**, not row by row (UNIQUE,
   foreign keys). Statements that MySQL would reject half-way (a swap of
   UNIQUE values) succeed. Under concurrency an upsert can fail with 1062
   where MySQL would have updated (two sessions inserting the same new UNIQUE
   value through `ON DUPLICATE KEY UPDATE` at the same time).
4. **String primary keys** are compared and locked by their collation
   weight (`WEIGHT_STRING`, computed by MySQL in one query per statement and
   cached), so `'abc'`, `'ABC'` and `'Abç'` are one logical row under
   `utf8mb4_0900_ai_ci`, as in MySQL. Binary and numeric keys compare
   exactly.
5. **Stored routines, existing triggers and pre-existing physical views**
   bypass rewriting. The TiDB parser can't parse `CREATE PROCEDURE … BEGIN …
   END`. Logical views are expanded per read (no materialization).
6. **Branching FK-linked tables is not atomic**: it is several DDL
   statements, and a failure part-way leaves some constraints converted.
7. **Several proxy processes** share the catalog (a version row is bumped on
   every metadata change and polled every second), but not predicate locks
   (item 1).
8. **CTE name shadowing** is approximate. A CTE named like a managed table
   hides the managed table in the whole statement, not only in its scope.
9. **Copy-up of no-op updates** creates a version (harmless semantically; it
   costs space).
10. **Full scans** with `latest`/`notexists` cost (1 + depth) index reads per
    physical version. `window` is cheaper for those. A planner choosing per
    query is future work.
11. **Visibility cost with long histories.** `superseded_at` lets every plan
    skip superseded versions without probing (history-100k hot key: 502 →
    88 ms), but those versions are still read from the index; an index led
    by `superseded_at` would avoid reading them at all, at the cost of
    rewriting every secondary index.
