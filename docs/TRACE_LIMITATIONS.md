# Trace-scoped branching: limitations

What the proof of concept does not do, does conservatively, or has not
established. Read this together with
[TRACE_CORRECTNESS.md](TRACE_CORRECTNESS.md). The guarantees there hold
within these limits.

## Semantics chosen on purpose

* **Fixed snapshots.** Legacy reads are validated against shared integration
  as of the trace's start (*S0*), not against the live shared environment.
  A trace can therefore commit although shared integration changed
  meanwhile. That is the intended meaning: the target branch is a branch,
  and shared integration is its reference point when the trace starts.
* **First committer wins, per branch.** Any change to the target branch
  during a trace, related or not, aborts the trace at publication. Long
  traces on busy branches will abort often. Key-level conflict detection
  would need the target's write sets since *H0*, which the revision model
  can provide, but this PoC does not implement it.
* **Local transactions of one trace run one at a time.** The trace lock is
  held for each local transaction, so two services cannot have open
  transactions in the same trace at once. A wait longer than
  `-trace-lock-wait` aborts the trace. Fan-out workflows that hold
  transactions open across calls to other services in the same trace
  deadlock until that timeout. (The demo's services do not.)
* **Aware writes are not mirrored into the legacy reference workspace.** A
  legacy statement that reads rows an aware service changed in the same
  trace sees different data in *L* and *T*, and the trace aborts.
  Migration order matters: a legacy service can follow an aware one only
  if it does not touch what the aware one changed (demo scenario L).
* **Read sets are not compared beyond results.** For a write, rows matched
  but not changed by the predicate count only through `Rows matched`. For a
  read, only the returned rows count. A read whose result is the same in
  both workspaces, but would differ for other data, is accepted. That is
  correct for this execution but says nothing about others.

## Conservative behaviour (false-positive aborts)

* `ORDER BY` with ties and `LIMIT` without a total order can return
  different rows or orders in the two workspaces, because physical layouts
  differ. The result is an abort, never a wrong answer.
* A legacy statement on rows the target branch changed before the trace
  aborts, even when the business outcome would be the same (examples B, D, E
  of the spec). That is the rule, but it means legacy services are only
  usable on branches whose differences they do not touch.
* An unlocked crash guard younger than 50 ms is given the benefit of the
  doubt once. A participant stalled longer between inserting its guard and
  locking it makes a concurrent reader abort the trace.
* `-trace-required` has no partial mode: with it, every statement of a user
  with a role needs context, including health checks.

## Not supported (refused, the trace aborts)

DDL; writes to tables that are not branched; `LOAD DATA`, `CALL`,
`LOCK TABLES`, `HANDLER`, XA, SQL-level `PREPARE`/`EXECUTE`; `SELECT … INTO
OUTFILE`; and, in legacy statements: non-deterministic functions,
multi-row `AUTO_INCREMENT` inserts, `INSERT … SELECT` into
`AUTO_INCREMENT` tables, and `EXPLAIN`. The full list is in
[TRACE_COMPATIBILITY.md](TRACE_COMPATIBILITY.md).

## Known gaps (not detected)

* **Unqualified stored functions** (`f()` rather than `db.f()`) are not
  recognized, and their bodies may write anywhere or be non-deterministic.
* **Triggers** on branched tables run in both workspaces. Their writes to
  tables that are not branched escape the workspace (I1 would be violated),
  and writes to branched tables outside the statement's footprint are not
  compared. Do not use traces with such triggers.
* **User variables** must already be equal in the participant and its twin.
  The twin copies session variables, not user variables, so a legacy
  session that set `@x` outside the trace before the first traced statement
  diverges. That leads to an abort, not a wrong answer, when the variable
  matters.
* **Lost commit acknowledgements.** If the proxy dies after a participant's
  local commit and gate release, but before the client receives the OK, the
  client sees an error and the work stays in the trace. This is the ordinary
  in-doubt commit of any database. The model checker treats it explicitly as
  allowed.
* **Capability tokens are bearer tokens.** Anyone who can read a request's
  `tracestate` and connect as a user with a role can join the trace. Roles
  limit who can connect; the token limits which trace they join.

## Implementation limits of the PoC

* **Footprint snapshots are full table reads.** Each legacy write reads the
  logical content of its tables (and their FK children) before and after,
  in both workspaces. The cost grows with table size (see the report), which
  is acceptable for the demo and for tests, not for large tables. A
  production version would capture write sets from the workspace's own
  uncommitted versions (rows at the transaction's temporary revision), which
  BranchMySQL already tracks, at a cost proportional to the rows changed.
* **Single MySQL backend.** Every service's tables, the trace tables and the
  workspaces live in one InnoDB instance, so publication is one transaction.
  Several databases would need a commit protocol across them.
* **Metadata retention.** Workspaces are deleted at cleanup. Rows in
  `_bm_traces`, `_bm_trace_participants` and `_bm_trace_aborts` are kept, and
  there is no purge job yet. Published revisions are ordinary history and
  grow the target branch as any commit does.
* **AUTO_INCREMENT counters** are shared by all branches. Ids consumed in
  workspaces (twice for legacy inserts: once per workspace) and by aborted
  traces leave gaps.
* **Coordinator availability.** The coordinator is stateless, and its
  recovery finishes PREPARING traces, but a trace's ACTIVE phase ends only by
  finalization, abort or expiry (TTL). An abandoned trace holds its
  workspaces until it expires.

## Validation limits

* **Zero observed violations is an empirical result.** The randomized suite
  explores a small schema (four tables), a fixed set of statement shapes and
  up to two traces per case. The model checker explores the protocol, not the
  SQL. The mutation suite shows that the tests detect the seeded bug classes,
  not that no other bug exists.
* **The oracle shares MySQL.** It runs on the same server version, so a MySQL
  behaviour that differs between two physical layouts is something the two
  can agree on wrongly. Statement ordering in the oracle comes from the
  generator's metadata. The oracle does not model locking or timing: the
  concurrency tests and the model checker cover those.
* **The demo is synthetic.** It shows the mechanisms end to end with real
  services, not broad MySQL compatibility or production performance. No
  existing application workload was run.
