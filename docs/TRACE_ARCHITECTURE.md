# Trace-scoped branching: architecture

A **trace** is one logical request that crosses several services, for
example a gateway request that calls the hotel, pricing and room services.
Each service has its own database connections. Trace-scoped branching makes
all database work of the trace private while it runs, then publishes it
atomically into a target branch or discards all of it. Services that know
nothing about branches (**legacy** services) can take part: each of their
statements is executed twice, once against a reference copy of shared
integration and once against the target, and is accepted only if the two
executions are equivalent.

This document describes the mechanisms. The promises are in
[TRACE_CORRECTNESS.md](TRACE_CORRECTNESS.md), the supported SQL in
[TRACE_COMPATIBILITY.md](TRACE_COMPATIBILITY.md), the gaps in
[TRACE_LIMITATIONS.md](TRACE_LIMITATIONS.md), and the measurements in
[REPORT-trace-poc.md](../REPORT-trace-poc.md). It builds on the branch
mechanism in [ARCHITECTURE.md](ARCHITECTURE.md).

```text
           ┌──────────┐  POST /traces {target}      ┌──────────────┐
 client ──▶│ gateway  │────────────────────────────▶│ coordinator  │  (bmcoord, stateless;
           └────┬─────┘  traceparent + tracestate   │  HTTP API)   │   state is in MySQL)
                │ HTTP + W3C trace context          └──────┬───────┘
     ┌──────────┼──────────────┐                           │ transactions on
     ▼          ▼              ▼                           │ _bm_traces, branches
  hotel      pricing         room                          │
  (aware)    (aware)         (legacy)                      │
     │ SQL + /*traceparent='…',tracestate='bm%3D<token>'*/ │
     └──────────┴──────┬───────┘                           │
                       ▼                                   ▼
               ┌───────────────┐                    ┌─────────────┐
               │  BranchMySQL  │───────────────────▶│ MySQL 8.4   │
               │  proxy        │  one backend conn  │ InnoDB      │
               └───────────────┘  per client + gate └─────────────┘
```

## 1. Components

| Component | Where | Role |
|---|---|---|
| Trace coordinator library | `internal/trace` | Creates traces and their workspaces, finalizes them (prepare, publish), aborts, cleans up, recovers. Also has the participant side: the **gate**. |
| Coordinator service | `cmd/bmcoord` | HTTP API over the library: `POST /traces`, `GET /traces/{id}`, `POST /traces/{id}/finalize`, `POST /traces/{id}/abort`. Runs a recovery loop. It is stateless: any number of instances can run, and every decision is a MySQL transaction. |
| Proxy | `internal/proxy/trace.go` | Reads the trace context of each statement, binds the session's local transaction to the trace (`traceBind`), routes statements into the workspaces, runs legacy statements twice and compares them, aborts the trace on any failure. |
| Instrumentation | `pkg/bmtrace` | Generic, with no branch logic. It moves W3C `traceparent`/`tracestate` from HTTP headers into a request's context and from the context into SQL comments (sqlcommenter format). |
| Demo | `cmd/bmdemo`, `demo/` | Gateway, three services and a scenario runner (§9). |

## 2. Data model

A trace adds four tables next to BranchMySQL's metadata. `_bm_traces` is
the authoritative state.

| Table | Content |
|---|---|
| `_bm_traces` | One row per trace: `trace_id` (the W3C trace id), the SHA-256 of the capability token, target branch, the two workspace branch ids, the target's and shared's committed heads at creation (*H0*, *S0*), state, reason, commit sequence, published revision and row count, and timestamps (expiry, prepared, finished, cleaned). **This row is the trace's lock.** |
| `_bm_trace_aborts` | Abort requests: `(trace, reason, stopped)`. Inserting one needs no lock. `stopped = 1` marks a participant's **crash guard** (§5). |
| `_bm_trace_participants` | `(trace, participant, role)` plus operation counts: diagnostics. |
| `_bm_trace_seq` | The commit sequence counter: the order in which traces committed. |

The two **workspaces** are ordinary BranchMySQL branches with reserved
names: `~t<id>.L` is the legacy reference workspace, forked from shared
integration at *S0*, and `~t<id>.T` is the target workspace, forked from the
target branch at *H0*. Forking copies no data: a branch is a row in
`_bm_branches`, and visibility follows the parent chain at the fork
revision. Clients cannot select, fork or delete names that start with `~`.

## 3. Lifecycle

```text
create ─▶ ACTIVE ──prepare──▶ PREPARING ──publish──▶ COMMITTED ─▶ cleanup
            │                    │
            └──── abort ─────────┴──────────────────▶ ABORTED ───▶ cleanup
```

**Create** (one transaction): lock the root and target branch rows
`FOR SHARE`, read their committed heads, create both workspace branches,
insert the trace row (ACTIVE, expiry = now + TTL), commit. The response
carries `traceparent` and `tracestate: bm=<token>`. The token is random. Only
its hash is stored, and it is the capability that admits a statement into
the trace.

**Prepare** (one transaction): lock the trace row `FOR UPDATE`. This waits
for every running local transaction of the trace: participants hold the lock
for the length of a local transaction (§5). The wait is bounded by
`-lock-wait`; a timeout files an abort request. Under the lock, prepare
checks for abort requests and expiry, and sets PREPARING or ABORTED. From
PREPARING on no operation can start. A participant that arrives anyway is
refused and files an abort request, because the trace must not commit
without it.

**Publish** (one transaction, REPEATABLE READ):
1. Lock the trace row; require PREPARING.
2. Read the abort requests with a locking read. Under RR this also
   gap-locks them, so a concurrent request waits until publication ends.
   Crash guards of dead participants count (§5). If there is any request:
   ABORTED.
3. `UPDATE _bm_branches SET head_revision = head_revision + 1 WHERE id =
   target AND head_revision = H0`. If no row is affected the target moved:
   ABORTED (first committer wins).
4. For every branched table, `INSERT … SELECT` the latest committed version of
   every key that *T* changed into the target branch at revision *H0+1*.
   Tombstones are copied as tombstones, and the versions they replace get
   `superseded_at = H0+1`. This is BranchMySQL's ordinary revision
   publication, done for a whole branch.
5. Take the next commit sequence number and set COMMITTED.
6. COMMIT.

Readers of the target branch see revision *H0+1* only once the head row says
so, and the head moves in the same transaction as the rows. A reader
therefore sees all of the trace or none of it. *L* is never published.

**Abort**: anyone (gateway, participant, coordinator, recovery) inserts a
request without waiting for the lock. The request takes effect at once:
publication checks requests in its own transaction. The ABORTED state is
written under the lock as soon as the lock is free (by `Abort`, by the next
participant, by prepare or by recovery).

**Cleanup**: delete both workspace branches and all their rows (the ordinary
`BRANCH DELETE` path), then set `cleaned_at`. It runs asynchronously after
the outcome is durable and is safe to repeat.

**Recovery** (`Coordinator.Recover`, run periodically by `bmcoord`):
* ACTIVE traces past their expiry are aborted.
* ACTIVE traces with an abort request are settled: ABORTED under the lock.
* PREPARING traces older than `-recover-stale` are published, which
  continues an interrupted finalization.
* Terminal traces that are not yet cleaned are cleaned.

Every step is a transaction that either happened or did not, so a crashed
coordinator leaves nothing to undo.

## 4. Trace context

Each statement carries the context in a leading sqlcommenter comment:

```sql
/*traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
  tracestate='bm%3D<64 hex>'*/ UPDATE rooms SET price = 95 WHERE room_id = 10
```

The proxy reads only comments. It never trusts the statement text otherwise,
and a malformed context is an error, never silently ignored. Per session:

* A traced statement outside a local transaction binds the session's next
  local transaction to the trace (`traceBind`). Autocommit statements are
  one-statement transactions.
* Inside a bound transaction, every statement must carry the same trace's
  context. `COMMIT`, `ROLLBACK` and `SAVEPOINT` statements are exempt, since
  drivers send them without comments. A statement without context or with
  another trace's context aborts the trace (fail closed).
* A traced statement cannot join a transaction that already ran untraced
  statements.
* When the local transaction ends (commit, rollback, disconnect,
  `COM_RESET_CONNECTION`), the binding ends and the session returns to its
  own branch. The next statement of a pooled connection therefore never
  inherits a trace.
* The participant's **role** comes from the proxy's configuration of its user
  (`-trace-roles hotel=aware,room=legacy`), not from the request. A user with
  no role cannot join traces. `-trace-required` makes context mandatory for
  users that have a role.

Prepared statements carry the comment in the prepared text and are routed
on every execution.

## 5. The gate: one local transaction at a time

Every participant session has a dedicated **gate connection**. Binding a
local transaction to a trace:

1. Read the trace row without locking it. Check the token hash, and refuse an
   unknown trace or a bad token.
2. **Crash guard.** Insert an abort request with `stopped = 1` and commit it
   (autocommit).
3. Begin the gate transaction (READ COMMITTED) and `DELETE` the guard inside
   it. The deletion is uncommitted, and the participant now holds an
   exclusive lock on its guard row.
4. `SELECT … FROM _bm_traces … FOR UPDATE`: wait for the trace lock, with the
   wait bounded by `-trace-lock-wait`. A timeout fails the statement and
   leaves the guard behind, so the trace aborts.
5. Under the lock: the state must be ACTIVE (PREPARING: late arrival, abort;
   terminal: refuse and remove the guard), and there must be no pending abort
   request and no **dead** guard. Otherwise ABORTED is written durably and
   the statement fails.
6. Move the session to *T* (and, for a legacy participant, its twin session
   to *L*).

When the local transaction ends, the gate commits. That makes the guard's
deletion durable and releases the lock. If the participant dies at any point
(proxy crash, lost connection), the gate transaction rolls back and the
guard row reappears, committed and no longer locked. Every reader that holds
the trace lock (the next participant, prepare, publish, a participant's
pre-commit check, recovery) reads guards with `FOR SHARE SKIP LOCKED`. That
returns exactly the guards of participants that are gone, because live ones
keep theirs locked. A dead guard aborts the trace. This is how a failure
whose error the application swallowed still prevents publication.

A guard is briefly visible and unlocked between steps 2 and 3, which take two
round trips. A reader that sees an unlocked guard re-reads it after 50 ms
before treating it as dead. A participant stalled for longer between those
two statements causes a false-positive abort: safe, never unsafe.

Before acknowledging a `COMMIT`, the participant checks for abort requests
under its hold (`Gate.Check`). A local commit in an already aborted trace is
therefore reported as an abort. Only the coordinator's finalization result
is authoritative, though: the gateway must use it, not the services'
answers.

Holding the trace lock for a whole local transaction serializes the local
transactions of one trace. Traces never contend with each other on it.

## 6. Legacy dual execution

A legacy participant's session has a **twin**: a second, client-less proxy
session on its own backend connection, bound to *L*. For every statement:

1. **Admission**: refuse statements whose effects could leave the
   workspaces or whose result is not reproducible (TRACE_COMPATIBILITY.md).
2. **Session sync**: copy the participant's session variables to the twin
   (`SET NAMES …`, then every other differing variable from
   `performance_schema.variables_by_thread`), and pin `TIMESTAMP` to the same
   value in both sessions. User variables must already be equal.
3. **Footprint before**: the logical content of the statement's tables and
   their foreign-key children, as each session sees it.
4. Execute in *L*, then in *T*. For a single-row `AUTO_INCREMENT` insert, the
   id generated in *L* is supplied to *T*, and `LAST_INSERT_ID()` in *T* is
   set to it.
5. **Footprint after**, write sets, warnings (`SHOW WARNINGS` in each).
6. **Compare** (TRACE_CORRECTNESS.md §4): error codes, affected rows, insert
   id, the `Rows matched/Changed` info, warnings, column metadata, rows
   (ordered or as a multiset), and write sets with before- and after-images
   keyed by logical primary key.
7. Equivalent: return *T*'s result. Otherwise: abort the trace durably, roll
   back both local transactions, and return the abort error.

`COMMIT` commits *L*, then *T*, while the gate is still held. A crash between
the two leaves the guard, so the trace aborts. Autocommit writes are wrapped
in explicit transactions on both sides so that both commits go through the
same path.

Aware writes are **not** mirrored into *L*. A legacy statement that reads
data an aware service changed in this trace therefore sees different data in
the two workspaces, and the trace aborts. That is the honest answer: the
legacy service would act on the shared view, which the target no longer
matches. Scenario L of the demo shows which workflows need which services
migrated.

## 7. What changed in BranchMySQL

The changes were kept small. Existing behaviour is unchanged for sessions
that never send trace context, which the full regression suite checks.

* `internal/catalog`: `BranchByID` (a cached lookup with reload).
* `internal/proxy/session.go`: statement dispatch goes through `dispatch`
  (traced or ordinary); per-session trace state; the twin session; panic
  recovery aborts a bound trace.
* `internal/proxy/admin.go`: workspace names are reserved (login, `USE`,
  `BRANCH CREATE … FROM`, `BRANCH DELETE`) and hidden from `BRANCH LIST`.
* `internal/proxy/server.go`, `cmd/branchmysql`: `-trace-roles`,
  `-trace-required` and `-trace-lock-wait`; the trace tables are
  bootstrapped at start.
* New: `internal/trace`, `internal/proxy/trace.go`, `cmd/bmcoord`,
  `pkg/bmtrace`, `cmd/bmdemo`.

Publication reuses the revision model: a trace becomes one new revision of
the target branch, exactly like a large local commit, so history,
`AT <revision>` reads, tombstones, `superseded_at` and descendant branches
all behave as for any other commit. Descendant branches keep their fork
revision and do not see the new revision.

## 8. Validation

| Layer | Where | What |
|---|---|---|
| Scenario tests | `test/integration/trace_test.go` | Spec examples A–F and I, read-your-writes across connections, refusals. |
| Compatibility tests | `test/integration/trace_compat_test.go` | Each construct of TRACE_COMPATIBILITY.md, accepted or refused. |
| Failure injection, concurrency | `test/integration/trace_failure_test.go` | Crashes at every coordinator and participant hook point; duplicate finalize; finalize against abort; slow participant; pool reuse; stale context; swallowed abort; expiry; an atomic-visibility observer. |
| Differential testing | `test/trace` | A seeded generator of multi-trace cases; an independent oracle on plain MySQL databases (full copies, no BranchMySQL code); classification of every discrepancy; delta-debugging minimization. |
| Model checking | `test/trace/model_test.go` | Exhaustive exploration of the protocol with up to three participants, a gateway abort and an ordinary writer. Every protocol rule, removed alone, gives a counterexample. |
| Mutation testing | `scripts/trace-mutants.py` | 14 seeded bugs, each of which must be detected. |
| Demo | `demo/`, `scripts/trace-demo.sh` | Scenarios A–L over HTTP with real services. |

`scripts/trace-validate.sh` runs all of these.

## 9. Demo

`scripts/trace-demo.sh` builds one image and starts MySQL 8.4, the proxy,
the coordinator (with fault injection enabled), the gateway and six service
instances. These are the hotel, pricing and room services, each also as a
twin instance connecting as a database user with the other role. The
runner then plays scenarios A–L and exits non-zero on any failure. The
gateway creates a trace per request (`target` set) or runs the request
ordinarily (no target). It aborts the trace if a step fails, finalizes it,
and reports the coordinator's outcome.
