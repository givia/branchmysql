# Trace-scoped branching: SQL compatibility

What a participant can run inside a trace, and how each construct is
handled. The rules are in [TRACE_CORRECTNESS.md](TRACE_CORRECTNESS.md);
this document applies them construct by construct. **Accepted** means the
statement runs, and for a legacy participant also that it is validated. It
does not mean the statement always succeeds: a legacy statement whose two
executions differ aborts the trace.

The same rule holds everywhere. A statement whose effects could leave the
workspaces, or whose equivalence BranchMySQL cannot establish, is
**refused**. Refusing a statement inside a trace aborts the trace (I10).
Outside traces, ordinary BranchMySQL behaviour is unchanged
([COMPATIBILITY.md](COMPATIBILITY.md)).

Legend:
* **Aware**: the statement runs in the target workspace *T* only.
* **Legacy**: the statement runs in *L* and then *T*, and the two
  executions are compared.
* ✔ supported. Tested: covered by the randomized differential suite
  (`test/trace`), the scenario tests (`test/integration/trace_test.go`) or
  both.
* ◐ supported with a restriction, given in the notes.
* ✖ refused. The trace aborts, with the reason in the error message.

## Reads

| Construct | Aware | Legacy | Notes | Tested |
|---|---|---|---|---|
| `SELECT` with `WHERE`, joins, `GROUP BY`, aggregates, subqueries | ✔ | ✔ | Without a top-level `ORDER BY` the rows are compared as a multiset, with duplicates counted. With one, they are compared as a sequence. | differential |
| `SELECT ... ORDER BY` with ties | ✔ | ◐ | The order of tied rows is whatever MySQL produces in each workspace. Different physical layouts can order ties differently, which gives a false-positive abort. Order by a unique key. | — |
| `SELECT ... LIMIT` without a total order | ✔ | ◐ | Which rows are returned can differ between workspaces: a false-positive abort, never a wrong answer. | — |
| `UNION`, `INTERSECT`, `EXCEPT` | ✔ | ✔ | Compared as a multiset unless ordered. | — |
| CTEs, window functions | ✔ | ✔ | Through the ordinary BranchMySQL rewriter. | — |
| `SELECT ... FOR UPDATE / FOR SHARE` | ✔ | ✔ | Row locks are taken inside the workspace branch. Other traces never contend for them. | — |
| `SELECT ... INTO @var` | ✖ | ✖ | The SQL parser (TiDB grammar) does not accept it: a statement that cannot be parsed cannot be confined or compared. Use `SET @var = (SELECT ...)`, which works. | compatibility |
| `SELECT ... INTO OUTFILE/DUMPFILE` | ✖ | ✖ | The effect leaves the database. | scenario |
| `SHOW ...`, `DO` | ✔ | ✔ | `SHOW` output is metadata, not workspace data. | — |
| `EXPLAIN` | ✔ | ✖ | Plans legitimately differ between workspaces. | — |
| Column metadata (names, types, flags, decimals, charset) | n/a | ✔ | Must be equal. | differential |
| Warnings | n/a | ✔ | Level, code and message must be equal. | differential |

## Writes

| Construct | Aware | Legacy | Notes | Tested |
|---|---|---|---|---|
| `INSERT ... VALUES` (explicit keys) | ✔ | ✔ | The write sets are compared row by row on logical primary key, including before- and after-images. | differential, C, F |
| `INSERT` that generates `AUTO_INCREMENT` ids, one row | ✔ | ◐ | The id generated in *L* is supplied in *T*, and `LAST_INSERT_ID()` in *T* is set to it. | scenario |
| `INSERT` that generates ids for several rows, `INSERT ... SELECT` into an `AUTO_INCREMENT` table | ✔ | ✖ | The ids would differ between the workspaces. | — |
| `UPDATE` with a predicate (single table) | ✔ | ✔ | The rows changed (identity and values), `Rows matched`/`Changed`, and the affected count must be equal. | differential, D, E |
| `DELETE` with a predicate | ✔ | ✔ | As for `UPDATE`. FK cascades are part of the write set. | differential |
| Multi-table `UPDATE`/`DELETE` | ✔ | ✔ | Every referenced table counts as a target: all must be branched. | — |
| `INSERT ... ON DUPLICATE KEY UPDATE`, `REPLACE` | ✔ | ✔ | Affected rows (1/2 per row) and write sets are compared. | — |
| `INSERT IGNORE`, `UPDATE IGNORE` | ✔ | ✔ | Warnings are compared. | — |
| Writes to tables that are not branched | ✖ | ✖ | Their changes would not be private (I1). | — |
| Constraint errors (duplicate key, FK) | ✔ | ✔ | Both executions must fail with the same error code. One failing and the other succeeding aborts the trace. | differential, F |
| `ON DELETE CASCADE`, `ON UPDATE CASCADE` | ✔ | ✔ | The footprint includes FK child tables. | differential (`notes`) |
| Triggers | ◐ | ◐ | Not modelled. A trigger's writes to branched tables are versioned by BranchMySQL as usual and appear in a footprint table only if that table is reachable. Writes to tables that are not branched would escape the workspace. **Do not use triggers on branched tables in traces.** | — |

## Non-deterministic functions (legacy)

| Function | Legacy | Notes |
|---|---|---|
| `NOW()`, `CURRENT_TIMESTAMP`, `UNIX_TIMESTAMP()`, `CURDATE()`, `CURTIME()`, timestamp column defaults | ✔ | `TIMESTAMP` is pinned to the same value in both sessions. |
| `RAND(seed)` | ✔ | Deterministic. |
| `RAND()`, `UUID()`, `UUID_SHORT()`, `SYSDATE()`, `RANDOM_BYTES()`, `CONNECTION_ID()`, `PS_CURRENT_THREAD_ID()`, `PS_THREAD_ID()`, `ROW_COUNT()`, `FOUND_ROWS()`, `SQL_CALC_FOUND_ROWS`, `GET_LOCK()` and the other locking functions, `SLEEP()`, `BENCHMARK()`, `LOAD_FILE()`, `SOURCE_POS_WAIT()`, `MASTER_POS_WAIT()` | ✖ | The result differs between the two executions, or the function has effects outside the workspace. Aware statements may use them. |
| Schema-qualified stored functions (`db.f()`) | ✖ | Body unknown. |
| Unqualified stored functions | ◐ | **Not detected** (see TRACE_LIMITATIONS.md). |
| `LAST_INSERT_ID()` | ✔ | Equal in both sessions after a supported insert. |

## Session and transaction control

| Construct | Aware | Legacy | Notes |
|---|---|---|---|
| `BEGIN`, `START TRANSACTION`, `COMMIT`, `ROLLBACK` | ✔ | ✔ | These need no trace context. `COMMIT` first checks for an abort request and refuses to acknowledge in an aborted trace. Legacy `COMMIT` commits *L*, then *T*. |
| `SAVEPOINT`, `ROLLBACK TO`, `RELEASE SAVEPOINT` | ✔ | ✔ | Run in both sessions. |
| Autocommit writes | ✔ | ✔ | Legacy autocommit writes are wrapped in an explicit transaction in both workspaces. |
| `SET` (session variables), `SET NAMES` | ✔ | ✔ | Applied to the session. The legacy twin is synchronized before every operation. |
| `SET GLOBAL`, `SET PERSIST` | ✖ | ✖ | |
| `USE`, `BRANCH ...` admin commands | `USE` ✔, admin ✖ | `USE` ✔, admin ✖ | Workspaces cannot be selected, forked or deleted by name. |
| `LOCK TABLES`, `FLUSH`, `KILL`, `CALL`, `LOAD DATA`, `HANDLER`, `PREPARE`/`EXECUTE` (SQL-level), XA | ✖ | ✖ | Refused as "statement *T*". |
| Binary-protocol prepared statements (`COM_STMT_PREPARE/EXECUTE`) | ✔ | ✔ | The context is in the prepared text's comment. Each execution is routed and validated like a text statement. |
| DDL (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `RENAME`) | ✖ | ✖ | Schema changes are not branch-scoped. |
| A statement without context inside a traced local transaction | ✖ | ✖ | Fails closed. |
| `COM_RESET_CONNECTION`, `COM_CHANGE_USER` | ✔ | ✔ | Ends the binding. The local transaction is rolled back. |

## Concurrency

| Situation | Outcome |
|---|---|
| Two participants of one trace in local transactions at the same time | Serialized on the trace lock. A wait longer than `-trace-lock-wait` aborts the trace. |
| A participant arrives while the trace is PREPARING | Refused, and the trace aborts. The participant's work cannot be included, so the trace must not commit without it. |
| A participant arrives after the trace is COMMITTED or ABORTED | Refused ("trace is COMMITTED"). The trace is unaffected. |
| Ordinary write to the target branch during the trace | The trace aborts at publication (first committer wins, at branch granularity). |
| Ordinary write to shared integration during the trace | Not seen by the trace. Legacy reads validate against the snapshot taken when the trace started. |
| Two traces on one target | The first to publish commits and the second aborts. |
| Traces on different targets | Independent. |
