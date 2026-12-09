# Distributed traces: formal protocol and guarantees

This document defines the distributed trace protocol and the guarantees it
promises. It was written before the implementation; sections marked
*(revised)* were corrected during implementation or validation, and the
change is explained in place. The architecture and diagrams are in
[DIST_ARCHITECTURE.md](DIST_ARCHITECTURE.md), the failure matrix in
[DIST_FAILURES.md](DIST_FAILURES.md), and the results in
[REPORT-distributed-trace-poc.md](../REPORT-distributed-trace-poc.md).

The single-server design this generalizes is in
[TRACE_ARCHITECTURE.md](TRACE_ARCHITECTURE.md). Legacy dual execution is out
of scope: every participant here is branch-aware.

## 1. System model

**Databases.** A cluster has a fixed set `D` of databases (in the PoC `a`,
`b`, `c`), each on its own MySQL server, each holding the tables of one
service. Each database has one or more BranchMySQL proxies. Databases share
nothing: no table, no transaction, no lock spans two of them.

**Branches.** A branch is a name. Each database keeps its own branch
metadata (`_bm_branches`), so a branch `B` exists as `B@k` on every database
`k` with its own local revisions `1, 2, …`. *Shared integration* is the root
branch, `root`.

**Coordinator store.** One more MySQL server, `K`, holds the global trace
state. It is the single authority for global decisions. Coordinator
processes are stateless; any number may run; every state change is a
conditional transaction on `K`.

**Messages.** Coordinator ↔ proxy messages may be lost, duplicated, delayed
and reordered. No message carries authority: a participant learns a
decision only by reading `K` (§4.5).

**Failures.** Processes (proxies, coordinators) crash and restart. MySQL
servers crash and restart with their durable state (InnoDB, `sync_binlog`
not needed: no replication). Links fail and partition. *Not* modelled:
Byzantine behaviour, loss of a server's durable state, clock-based safety
(clocks are only used for timeouts, which can only cause aborts).

**Traces.** A trace `X` has a target branch `B ≠ root`, a capability token,
a snapshot watermark `S0(X)`, a participant set `P(X) ⊆ D`, a decision
`d(X) ∈ {⊥, C, A}` (undecided, committed, aborted) and, when `d(X) = C`, a
global commit sequence number `g(X)`.

**Snapshots.** The global commit sequence is a counter in `K`. Its current
value is the *watermark* `W`. A *global snapshot* is a watermark value `S`
obtained from `K`. "Latest" means: the decisions recorded in `K` at the
moment of the read.

## 2. Definitions

**Revision of a trace.** If `d(X) = C`, then on each `k ∈ P(X)` the trace
owns exactly one revision `R_k(X)` of `B@k`. That revision contains the final
state of every key the trace changed on `k`, and nothing else; a read-only
participant's revision is empty.

**Hole.** A revision reserved by a trace that is then aborted. It contains
no rows. A revision that is neither a hole nor a trace revision is an
*ordinary revision*: one ordinary single-database transaction.

**Visible set of a snapshot.** `V(S) = { X : d(X) = C ∧ g(X) ≤ S }`.

**Logical state of `B@k` at snapshot `S`.** Apply the revisions of `B@k` in
revision order. Stop before the first trace revision `R_k(Y)` with
`Y ∉ V(S)`. Skip holes. Each ordinary revision is applied if it precedes the
stop point. Read through the ancestor chain as BranchMySQL does
(ARCHITECTURE.md §3). This is `σ_k(B, S)`.

**Logical state at latest.** As above, with `V` = the traces committed in
`K` at the instant of the read.

**Observer.** A client that reads several databases with one global
snapshot `S` (session command `BRANCH SNAPSHOT <S>`; obtained from the
coordinator's `GET /snapshot`).

## 3. Guarantees

Each guarantee is a property of every execution allowed by the failure
model. `⊆_k` denotes "the part on database `k`".

**G1. Global atomic visibility.** For every observer read of `B@k` at
snapshot `S`, and every trace `X` targeting `B` with `k ∈ P(X)`: the read
reflects all of `X`'s changes on `k` if `X ∈ V(S)`, and none of them
otherwise. Hence an observer reading any set of databases at one snapshot
sees, for every trace, all or none of it. Reads at *latest* satisfy the same
per-database property with `V` taken at the read instant; since decisions
only move from `⊥` to `C`/`A`, a later latest read never loses a trace an
earlier one saw.

**G2. Consistent cross-database snapshots.** For every `S`, the states an
observer reads are `σ_k(B, S)` for each `k`: the same set of traces `V(S)`
on every database. Ordinary single-database revisions are included per
database up to the stop point (they have no cross-database atomicity to
preserve). A trace's own view is a snapshot too: each of its workspaces
starts from `σ_k(B, S0(X))` plus ordinary revisions up to its first
operation on `k` (§4.2).

**G3. Read-your-own-writes.** Within a trace, an operation on database `k`
sees the trace's own uncommitted changes in its local transaction and every
local transaction of the trace committed earlier on `k`, from any
connection or service.

**G4. Isolation between traces.** Changes of a trace are invisible to every
session not bound to it until `d(X) = C`, and then only to readers whose
`V` contains `X`.

**G5. Isolation between branches.** A trace changes the logical state of
its target `B` only, on databases in `P(X)` only. Every other branch,
including `B`'s descendants and siblings, is unchanged.

**G6. Shared environment protection.** No trace changes `root` on any
database; `root` cannot be a target.

**G7. Global abort before the decision.** While `d(X) = ⊥`, any party
(gateway, participant, coordinator, recovery) can make `d(X) = A`. If
`d(X) = A`, no logical state of any branch on any database ever reflects
`X`.

**G8. Irrevocable commit.** Once `d(X) = C` is durable in `K`, it never
changes; no participant can unilaterally abort a prepared sub-trace; every
`k ∈ P(X)` eventually materializes `R_k(X)` once it can reach `K`.

**G9. No silent lost updates.** A commit (ordinary or trace) to `B@k` is
accepted only if every revision of `B@k` that became visible after the
committing transaction read its first row of `B@k` is a hole. Otherwise
the commit is refused with an error.

**G10. Declared isolation contract.** Traces are serializable with respect
to each other and to ordinary transactions *at (database, branch)
granularity*, in `g` order: `X` commits only if, on every `k ∈ P(X)`
(participants that only read included), `B@k` received no commit (trace or
ordinary, holes excepted) between `X`'s first operation on `k` and `d(X)`,
and no trace with `g > S0(X)` had committed on `B@k` before that first
operation. Two traces that touch a common database of the same target
therefore never both commit if their lifetimes overlap there.

**G11. Exactly-once logical publication.** For each `X` with `d(X) = C`
and each `k ∈ P(X)`, exactly one revision of `B@k` carries `X`'s changes,
and they become part of the logical state exactly once. For `d(X) = A`,
none does.

**G12. Crash recovery.** After any crash and restart allowed by §1, every
trace is eventually decided, and every reachable participant eventually
resolves (materializes or discards) and cleans up. G1–G11 hold throughout,
including while recovery runs.

**G13. Missing or invalid trace context.** A statement without context
runs ordinarily on the session's branch. Inside a traced local transaction,
a statement without context or with another trace's context aborts the
trace. A malformed context is an error, never ignored. A statement with a
valid context for a database whose proxy cannot enlist it in the trace
fails, and the trace cannot commit without that statement.

**G14. Fail closed under failures.** When a proxy cannot determine
visibility (a pending reservation whose decision it cannot read from `K`),
it refuses the read with an error rather than guessing. Writes to a branch
with a pending reservation are refused. Consistency is never traded for
availability.

**Non-guarantees.** Liveness while `K` is unreachable (traces in the
in-doubt window stay blocked, like any 2PC). Serializability of reads that
do not use a global snapshot (two latest reads on two databases are two
points in time). Performance isolation. Ordinary revisions of different
databases are not ordered with respect to each other.

## 4. Protocol

### 4.1 State

`K` (coordinator store):

| Table | Content |
|---|---|
| `dtraces` | `gid` (W3C trace id), token hash, target name, `S0`, state `ACTIVE → PREPARING → COMMITTED / ABORTED`, `g`, reason, expiry, timestamps |
| `dparts` | `(gid, db)` → `ENLISTED`, `PREPARED`, `REFUSED`, then `APPLIED`, `CLEANED` |
| `daborts` | abort requests `(gid, reason)`, inserted without the trace lock |
| `dseq` | the watermark `W` |
| `dmeta` | `cluster_id` (random, fixed at bootstrap) |

Each database `k` (metadata schema):

| Table / column | Content |
|---|---|
| `_bm_branches.dist_pending` | the reserved, undecided revision of this branch, or 0 |
| `_bm_branches.dist_epoch` | incremented by every reservation and every resolution |
| `_bm_dsub` | local sub-trace: `gid`, token hash, target id, workspace id, fork revision, `S0`, state `ACTIVE → PREPARED → COMMITTED / ABORTED`, reserved revision, workspace head at prepare, `g`. **The row is the local trace lock.** |
| `_bm_dsub_aborts` | local abort requests and crash guards (as in TRACE_ARCHITECTURE.md §5) |
| `_bm_dmeta` | the `cluster_id` this database is bound to, and `max_g`: the largest `g` it has applied |

### 4.2 Execution phase

1. **Create.** The gateway asks a coordinator for a trace on `B`. One
   transaction on `K`: `S0 := W`, insert `dtraces` (ACTIVE). The answer is
   the trace context: `traceparent` and `tracestate: bm=<token>`.
2. **Enlist (write-ahead).** The first traced statement for `X` reaching
   a proxy of database `k` makes the proxy enlist `k` *before* anything
   runs on `k`: one transaction on `K` that locks `dtraces(X)`, requires
   ACTIVE, a valid token, no expiry and no abort request, and inserts
   `dparts(X, k) = ENLISTED`. Hence `P(X)` as recorded in `K` contains every
   database where `X` may have done work.
3. **Open.** The proxy creates the local sub-trace on `k` (idempotent on
   `gid`): in one local transaction, it resolves any pending reservation of
   `B@k` whose decision is known (§4.5), refuses if `B@k` has a trace
   revision with `g > S0` (the trace could not commit: *doomed*), and forks
   the private workspace `T_k` from `B@k` at its latest visible revision
   (below an undecided reservation). The fork revision `f_k` is recorded.
4. **Operate.** Each local transaction of `X` on `k` holds the local trace
   lock, with a crash guard, exactly as in the single-server design: the
   local transactions of `X` on `k` are serialized, and a participant that
   dies inside one leaves a guard that makes `k` vote NO. Under the lock,
   a sub-trace that is not ACTIVE refuses the statement. An ACTIVE one also
   reads `X`'s state in `K` and refuses (and aborts locally, voting NO)
   unless `X` is still ACTIVE. Without that read, a statement arriving after
   the freeze or the decision, on a database whose prepare or resolve
   message was lost, would run in a trace that can no longer commit it.
   *(Revised: found by the differential run, §5.3 of the report.)* The
   check is linearizable: the freeze takes `X`'s lock in `K`, and prepare
   takes the sub-trace lock this local transaction holds, so an `X` still
   ACTIVE at the read is prepared on `k` only after the local transaction
   ends.

### 4.3 Finalization

1. **Freeze.** One transaction on `K`: lock `dtraces(X)`; ACTIVE →
   PREPARING, or → ABORTED if there is an abort request or the trace
   expired. After it, enlistment is impossible (step 4.2.2 requires
   ACTIVE under the same lock), so `P(X)` is final.
2. **Prepare.** For each `k ∈ P(X)`, ask a proxy of `k` to prepare. Local
   prepare on `k` is one transaction:
   * Lock the sub-trace row (waits for a running local transaction of `X`,
     bounded). No sub-trace (the enlisted operation never opened it): insert
     it as ABORTED and vote NO.
   * Not ACTIVE: answer from the state (PREPARED → YES, ABORTED → NO).
   * An abort request or a dead crash guard: ABORTED, vote NO.
   * Lock `B@k`'s branch row. **Validation:** every revision of `B@k` above
     `f_k` must be a hole, and there must be no pending reservation.
     Otherwise ABORTED, vote NO (first committer wins, G10).
   * **Reserve:** `R := head + 1`; `head := R`; `dist_pending := R`;
     `dist_epoch += 1`. Record `R` and the workspace's head. State PREPARED.
     Commit. Vote YES.

   Prepared data is durable (the workspace rows are committed InnoDB rows)
   and invisible (they are in `T_k`, not in `B@k`). From PREPARED on, the
   local sub-trace can change only by applying the global decision.

   The coordinator records each vote in `dparts` (PREPARED / REFUSED). A
   lost or failed prepare is retried (prepare is idempotent); if a
   participant stays unreachable the coordinator may abort.
3. **Decide.** One transaction on `K` — **the commit point**: lock
   `dtraces(X)`; require PREPARING; read abort requests with a locking read;
   if every `k ∈ P(X)` is PREPARED and there is no request: `W := W + 1`,
   `g(X) := W`, COMMITTED. Otherwise ABORTED. Both are conditional on the
   state, so of two coordinators (or a coordinator and an abort) exactly one
   transition happens.
4. **Resolve (asynchronous).** Each participant applies the decision (§4.5).
5. **Cleanup (asynchronous).** After a participant has resolved, its
   workspace is deleted. Never before (§4.6).

Abort at any time: insert a request into `daborts` (no lock), then try to
set ABORTED under the lock. A request makes the next freeze or decision
abort; once the trace is COMMITTED a request is void and the caller is told
so.

### 4.4 Visibility (readers)

A proxy computing the visible chain of `B@k` for a read at snapshot `S`
(or latest):

* Read `B@k`'s branch row (`head`, `dist_pending`). In a REPEATABLE READ
  transaction this is a consistent read and its result is pinned for the
  transaction.
* **Pending reservation `R` of trace `X`.** Look up `d(X)` (§4.5). If
  `X ∈ V(S)` (or, at latest, `d(X) = C`): read through the **overlay**
  `[T_k ≤ wsHead, B@k ≤ R, ancestors…]`. Otherwise read
  `[B@k ≤ R − 1, ancestors…]`. If `d(X)` cannot be read: refuse (G14).
* **Snapshot reads** also stop below the lowest materialized trace revision
  of `B@k` whose `g > S`, and *(revised)* are always bounded by the `head`
  read in the lookup. The first version of this rule left a snapshot read
  without pending reservation unbounded; the model checker found that a
  trace could prepare, commit with `g > S` and materialize between the
  lookup and the data read, which then saw it on one database only
  (`snapshot → lookup → prepare → decide → resolve → read`). Latest reads
  are not affected: a trace committed by then may be seen.
* No pending reservation and latest: the ordinary chain.

The overlay gives the committed state without waiting for materialization.
It is correct whether or not materialization or cleanup happen during the
read: a key changed by `X` is either still in `T_k` (nearest level) or
already at `R` in `B@k` with the same content, and cleanup happens only
after materialization (§4.6). Bounding `B@k ≤ R` keeps later ordinary
revisions out of a read that also uses `T_k`.

### 4.5 Decisions are read, never pushed

Coordinator → participant messages (`prepare`, `resolve`, `cleanup`) carry
only a trace id. To resolve, a participant reads `d(X)`, `g(X)` and `W` from
`K` in one consistent read and then, in one local transaction under the
sub-trace lock:

* COMMITTED: copy the latest version of every key of `T_k` (≤ wsHead) into
  `B@k` at `R`, mark superseded versions, `dist_pending := 0`,
  `dist_epoch += 1`, state COMMITTED, `max_g := max(max_g, g)`.
* ABORTED: `dist_pending := 0`, `dist_epoch += 1`; `R` stays a hole;
  state ABORTED.
* Undecided: nothing.

A duplicated, delayed or reordered message therefore causes at most a
redundant read of `K`.

**Decision cache.** A proxy may cache `d(X)` once it is `C` or `A` (they
never change). An "undecided" answer read with watermark `W` may be reused
only for snapshots `S ≤ W`, never for latest reads: a trace undecided at `W`
gets `g > W` if it ever commits.

**Store identity (fencing).** Every answer from `K` carries its
`cluster_id` and `W`. A database refuses an answer whose `cluster_id` is not
the one it is bound to, or whose `W < max_g`: the store has been replaced or
has gone back in time (a restored backup) and its decisions cannot be
trusted. This turns a regressed coordinator store into unavailability
instead of a contradictory decision.

### 4.6 Ordinary transactions and cleanup

* **Ordinary writes** to `B@k` (any non-root branch) record `dist_epoch`
  at their first write. Commit is `head := head + 1 WHERE dist_pending = 0
  AND dist_epoch = <recorded>`; if no row matches, the transaction is rolled
  back with error 1213. A write statement issued while a reservation is
  pending is refused (after trying to resolve it from `K`). This gives G9.
* **Branch creation** must be global in distributed mode: the coordinator
  asks every database to fork at the same snapshot `S` (each fork revision
  is `B@k`'s visible revision at `S`, after resolving known decisions).
  Per-database `BRANCH CREATE`/`BRANCH DELETE` of a branch with a pending
  reservation is refused.
* **Cleanup** deletes a workspace only when its sub-trace is COMMITTED
  (materialized) or ABORTED.

### 4.7 Recovery

* Coordinator: ACTIVE traces past expiry → abort. PREPARING traces older
  than a threshold → repeat prepare for missing votes, then decide.
  Decided traces with unresolved participants → send resolve hints. Then
  cleanup.
* Proxy (resolver loop): every PREPARED sub-trace → read `d(X)` and apply.
  ACTIVE sub-traces whose global trace is ABORTED → apply. Terminal
  sub-traces not cleaned → clean.

## 5. Invariants

| | Invariant | Supports |
|---|---|---|
| J1 | Per `B@k`, at most one pending reservation, and it is `head`. | G1, G9, G10 |
| J2 | A trace's rows appear in `B@k` only by materialization, which requires `d(X) = C` read from `K`. | G4, G7, G11 |
| J3 | `PREPARED` changes only by applying `d(X)` read from `K`. | G8 |
| J4 | `d(X) = C` ⇒ every `k ∈ P(X)` voted YES, and `P(X)` was frozen before the votes. | G1, G11 |
| J5 | `d` changes at most once (conditional transitions on `K`). | G7, G8 |
| J6 | `g` is assigned in the decision transaction from `W`; `W` and decisions are read together. | G1, G2 |
| J7 | Per `B@k`, trace revision order = `g` order of the committed traces (J1 + decide-before-next-reserve). | G2, G10 |
| J8 | A workspace is deleted only after its sub-trace is resolved. | G1 (overlay), G11 |
| J9 | A commit to `B@k` that overlaps a reservation or resolution of `B@k` in time is refused. | G9 |
| J10 | `root` is never a target and is never reserved. | G6 |

## 6. Questions the design had to answer

| Mechanism | Needed? | Why |
|---|---|---|
| Global commit sequence | **Yes** | Without a total order of decisions there is no definition of a snapshot that includes the same traces everywhere (G2). |
| Snapshot watermarks | **Yes** | A latest read on two databases at two times can see a trace on one and not the other. One `S` for all reads is the only way to get G1 for multi-database observers. |
| Versioned branch heads | **Yes, but BranchMySQL already has them** | Revisions per branch per database; the reservation makes `head` cover an invisible revision. |
| Durable reservations | **Yes** | Without the reservation, an ordinary transaction or another trace could commit on top of a prepared trace and silently overwrite it after the decision (G9), and the trace revision order would not match `g` (J7). |
| Fencing tokens | **Not for decisions; yes for store identity** | Decisions are conditional transitions in one linearizable store and are always read from it, so a stale coordinator process cannot impose a stale decision. What fencing still guards is the store itself (a regressed or replaced `K`) and stale caches (the watermark rule). |

## 7. Comparison with XA and conventional 2PC

| | MySQL XA / 2PC | This protocol |
|---|---|---|
| Atomic outcome | Yes | Yes |
| Atomic **visibility** across databases | **No**: each resource manager makes its part visible at its own `XA COMMIT`; an observer can see one database committed and another not yet | Yes for snapshot observers (G1); a decision is visible on every database at the same instant, before materialization |
| Consistent cross-database snapshot | No (no global read point) | Yes (global commit sequence) |
| In-doubt window holds | Row locks of the prepared transaction (blocks conflicting reads with locks and writes on those rows; blocks purge) | No InnoDB locks; a branch-level reservation blocks writes to the target branch on that database; reads continue (overlay) as long as `K` is reachable |
| Coordinator failure in the window | Blocks the locked rows | Blocks writes to the reserved branches and reads of them that cannot reach `K` |
| Read path cost | None | A lookup of `B@k`'s branch row per statement, plus a decision lookup while a reservation is pending |
| Granularity of conflicts | Rows | (database, branch): coarse, simple, conservative |
| Recovery | TM log + `XA RECOVER` | Decision in `K` + per-database sub-trace state; idempotent, pull-based |
| Works on any table | Yes | Only on BranchMySQL-managed (versioned) tables |

The closest published design is Percolator's: a durable primary record
(here the `dtraces` row in `K`) decides the fate of secondary writes
(here the reservations), readers that meet an unresolved secondary consult
the primary, and a timestamp oracle (here the sequence `W`) orders commits
and defines snapshots. The difference is that BranchMySQL's versioned
branches let the secondary writes stay in a private workspace instead of
the shared table, so a reader never has to clean up after a failed writer.
