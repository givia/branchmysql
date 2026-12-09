# Trace-scoped branching: correctness contract

This document defines what the trace proof of concept promises, stated
before the implementation and checked by the validation suite
(`scripts/trace-validate.sh`). The architecture is in
[TRACE_ARCHITECTURE.md](TRACE_ARCHITECTURE.md), the supported SQL in
[TRACE_COMPATIBILITY.md](TRACE_COMPATIBILITY.md), the gaps in
[TRACE_LIMITATIONS.md](TRACE_LIMITATIONS.md), and the results in
[REPORT-trace-poc.md](../REPORT-trace-poc.md).

## 1. Model

* **Shared integration** is the root branch of the proxy (`integration`).
* A **target branch** is any other ordinary branch (for example `feature-A`).
* A **trace** is one logical request that crosses several services. It is
  created by the coordinator for one target branch and ends COMMITTED or
  ABORTED.
* A trace owns two **private workspaces**, both ordinary BranchMySQL branches
  that hold no copied data:
  * the **legacy reference workspace** *L*, forked from shared integration at
    its committed head *S0* when the trace starts;
  * the **target workspace** *T*, forked from the target branch at its
    committed head *H0* when the trace starts.
* A **participant** is a database session of a service that executes a
  statement carrying the trace's context. Each proxy user (service) has a
  trusted, configured role:
  * **aware**: statements run in *T* only;
  * **legacy**: statements run in *L* and in *T*, and succeed only if the two
    executions are equivalent (§4).
* **Application data** is the logical content (rows as the application sees
  them: application columns, logical primary keys) of branched tables in a
  branch. Not application data: branch metadata, revision numbers,
  `superseded_at`, lock records, `AUTO_INCREMENT` counters (shared by all
  branches, so ids consumed by private or aborted work are skipped), the
  trace tables, and resource consumption.

## 2. Supported semantics

* **Snapshots are fixed.** *L* sees shared integration as of *S0* plus the
  trace's legacy writes. *T* sees the target branch as of *H0* plus the
  trace's writes. Changes committed to shared integration during the trace are
  not seen, and are not revalidated at publication: a legacy read is
  validated against the shared snapshot *S0*, not against the live shared
  environment.
* **Local transactions are serialized within a trace.** All statements of a
  local transaction of one participant (or a single autocommit statement)
  hold the trace's operation lock (§5); local transactions of the same trace
  therefore run one after the other, in the same order in *L* and *T*.
  Different traces run concurrently.
* **Local commits are private.** A participant's local COMMIT makes its
  changes visible to later operations of the same trace (in the workspace it
  wrote) and to nobody else.
* **Publication** of a trace applies *T*'s final logical state to the target
  branch as one new revision, in one InnoDB transaction that also records the
  COMMITTED state. It succeeds only if the target branch's head is still *H0*
  (first-committer-wins at branch granularity: any concurrent advance of the
  target branch aborts the trace, even if unrelated).
* *L* is never published. Both workspaces are deleted once the trace is
  terminal.

Serializability of traces with respect to each other is **not** claimed
beyond what branch-granularity first-committer-wins gives: two traces on the
same target cannot both commit (the second sees an advanced head), and a
trace never commits on top of a state it did not start from. Within one
trace, the order of local transactions is the order in which they acquired the
operation lock.

## 3. Invariants

| | Invariant | Mechanism | Checked by |
|---|---|---|---|
| I1 | A trace never modifies application data of shared integration. | Workspaces are child branches; every trace write goes to *L* or *T*; writes to unbranched tables, DDL and other statements with effects outside the workspaces are refused in traces. | differential suite (shared state before/after every trace), randomized and exhaustive tests, demo |
| I2 | Unpublished trace changes are invisible to other traces and ordinary sessions. | Workspaces are private branches (reserved names; login, `BRANCH USE` and forking refused); a trace's statements are routed only by its context with a valid capability token. | concurrency tests (observers, concurrent traces) |
| I3 | A successful trace publishes all its application-data changes atomically. | One InnoDB transaction copies the latest version of every key changed in *T* into the target branch as revision *H0+1*, marks superseded versions, advances the head and sets COMMITTED. | atomic-visibility observer test, crash during publication, differential final-state comparison |
| I4 | An aborted trace contributes no published changes. | Publication requires state PREPARING and is in the same transaction as COMMITTED; ABORTED is terminal; workspace rows are never published otherwise. | failure injection, mutation tests |
| I5 | Every successful legacy operation is observationally equivalent in *L* and *T*. | Dual execution with comparison of result metadata and rows (§4). | differential suite against the independent oracle |
| I6 | Write equivalence compares write sets, not row counts. | Logical before/after images of every changed row of the statement's tables, row counts, matched/changed counts, generated ids, errors and warnings (§4). | examples C, D; mutation "compare counts only" |
| I7 | Participants read their own and earlier committed private changes. | Workspaces are branches: a local commit publishes into the workspace; a connection sees its own uncommitted rows. | cross-connection tests, scenario E |
| I8 | Concurrent traces never silently overwrite each other. | Target head check at publication under the branch-row lock; row locks inside each workspace. | concurrent-trace tests, scenario I |
| I9 | ABORTED never publishes; COMMITTED never becomes ABORTED. | State changes are conditional updates under the trace-row lock (`WHERE state IN (...)`); terminal states are never left. | model checker, concurrent commit/abort tests |
| I10 | An operation whose correctness cannot be established prevents publication. | Unsupported statements, comparison failures, divergent errors, missing or ambiguous context inside a traced transaction, gate timeouts: the trace is aborted durably before the error is returned. | compatibility tests, swallowed-error scenario |

## 4. Legacy equivalence

A legacy statement is executed in *L* (first) and in *T*, inside the same
operation lock, with the same session settings (copied from the participant's
session before each operation), the same parameters, and the same pinned
`TIMESTAMP` (so `NOW()`, `CURRENT_TIMESTAMP` and timestamp defaults agree).

**Reads** (statements returning rows) are equivalent when:
* the column metadata is equal (name, type, flags, decimals, charset);
* the rows are equal as a sequence when the statement has a top-level
  `ORDER BY`, and as a multiset (duplicates counted) otherwise;
* warnings (level, code, message) are equal;
* or both fail with the same error code.

**Writes** are equivalent when, in addition to equal responses (error code,
affected rows, `Rows matched`/`Changed` info, last insert id, warnings), the
**write sets** are equal. The write set of a statement in a workspace is the
set of logical rows (keyed by logical primary key) whose content differs
between the workspace's logical state before and after the statement, over the
statement's target tables and the tables reachable from them through foreign
keys (cascades), each with its before-image (absent for an insert) and
after-image (absent for a delete). Before-images are compared too: a write
that produces the same result from different inputs is not equivalent.

Rows that match a write's predicate but are not changed are not part of the
write set: they are covered by the `Rows matched` count, and their identity
has no observable effect. This is deliberate: it is weaker than comparing the
predicate's full read set, and stronger than comparing counts.

Generated values: `AUTO_INCREMENT` is supported for single-row
`INSERT ... VALUES` (the id generated in *L* is supplied explicitly in *T*,
and `LAST_INSERT_ID()` is set to it in *T*). Unseeded `RAND()`, `UUID()`,
`UUID_SHORT()`, `SYSDATE()` and the other functions listed in
TRACE_COMPATIBILITY.md are refused in legacy statements.

A legacy statement is **accepted** only if both executions are equivalent.
Otherwise (and for every refused statement) the trace is aborted durably, the
participant's local transactions in both workspaces are rolled back, and the
client receives an error. The result returned on success is the *T* result,
which is equal to the *L* result by the checks above.

## 5. Trace state machine and locking

```text
ACTIVE ──prepare──▶ PREPARING ──publish──▶ COMMITTED
  │                     │
  └──────abort──────────┴──────▶ ABORTED
```

* The trace row (`_bm_traces`) is the trace's lock. A participant holds an
  exclusive lock on it (`SELECT ... FOR UPDATE`, on a side connection) from
  the first traced statement of a local transaction until that transaction
  ends, and checks that the state is ACTIVE under the lock.
* Prepare takes the same lock, so it waits for running local transactions,
  and moves ACTIVE to PREPARING (committed). After that no operation can
  start.
* Publish locks the trace row and the target branch row, checks PREPARING and
  head = *H0*, copies, and sets COMMITTED, in one transaction. A failure of
  any check aborts.
* Abort is `UPDATE ... SET state = 'ABORTED' WHERE state IN ('ACTIVE',
  'PREPARING')` under the same lock; on a COMMITTED trace it changes nothing
  and reports COMMITTED.
* Every transition is idempotent: repeating a finalization returns the
  terminal state already reached.
* **Crash guards.** Before a participant waits for the trace lock, it commits
  an abort request marked `stopped`, and then deletes it inside its hold
  (uncommitted). It therefore keeps the guard row locked for as long as it
  lives. Ending the local transaction commits the deletion. If the
  participant dies, the hold rolls back and the guard is back, unlocked.
  Every reader holding the trace lock reads guards with `SKIP LOCKED` and
  treats an unlocked one as a pending abort. A participant failure that the
  application swallowed therefore still prevents publication (I10).
* **Late arrival.** An operation that arrives while the trace is PREPARING is
  refused and files an abort request: the trace must not commit without an
  operation its gateway believed was part of it. If publication won the race,
  the participant is told the trace is COMMITTED.
* **Commit acknowledgement.** Before acknowledging a local `COMMIT`, the
  participant checks, under its hold, for abort requests. A commit is not
  reported as successful in a trace that is already aborted. A local commit
  is still provisional: the coordinator's finalization result is the outcome
  of the trace.
* Recovery (on coordinator start and periodically): ACTIVE traces past their
  expiry are aborted; ACTIVE traces with an abort request or a dead guard are
  settled under the lock; PREPARING traces older than the recovery delay are
  published (or aborted if the head moved), exactly as an interrupted
  finalization would have continued; terminal traces with workspaces left
  are cleaned.

## 6. Trace context

Context is per statement: a [sqlcommenter](https://google.github.io/sqlcommenter/)
style comment carrying the W3C `traceparent` and a `tracestate` entry
`bm=<token>`, where the token is the capability returned by the coordinator
when the trace was created (only its SHA-256 is stored). Rules:

* a statement with a context whose token does not match is refused;
* a local transaction is bound to the trace of its first traced statement;
  in a bound transaction every statement other than COMMIT, ROLLBACK and
  SAVEPOINT statements must carry the same context, otherwise the statement
  is refused and the trace aborted (ambiguous context);
* a prepared statement carries the context of its text; it may only be
  executed while that trace is the statement's context (it is: the context is
  in the text);
* a statement without context runs as an ordinary statement on the session's
  own branch (non-traced requests keep their behavior); a proxy user
  configured `trace-required` refuses statements without context;
* `COM_RESET_CONNECTION` and disconnect end the binding (and roll back).

## 7. What "zero violations" means

The validation suite reports *observed* violations of I1–I10 over the
executed traces, bounded explorations and injected failures. Zero observed
violations is an empirical result for the tested operations and bounds, not a
proof.
