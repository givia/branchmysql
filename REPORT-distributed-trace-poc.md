# Distributed trace PoC: report

> **DRAFT.** Sections marked ⏳ wait for runs in progress (12,000-case
> differential run, implementation mutation testing, benchmark). Every
> number not marked ⏳ comes from a completed run on branch
> `distributed-trace-poc`.

Branch `distributed-trace-poc`, forked from `trace-poc` at `debd40f`.
It does not depend on `trace-poc-2` or `real-app-poc` and is not merged
into `main`.

## 1. Summary

**Research question.** Can a durable global commit decision give atomic
logical publication across independent MySQL servers?

**Answer: yes, for observers that read at a global snapshot, with a cost in
availability that has to be accepted.** BranchMySQL already separates
*physical persistence* (rows committed in a private workspace branch) from
*logical visibility* (which revisions a reader's chain includes). That makes
the decision row in one coordinator store `K` the single point at which a
multi-database trace becomes visible:

* While a trace is undecided, its data is durable on every participant and
  invisible on all of them.
* At the decision (one InnoDB transaction on `K`, assigning a global
  sequence number `g`), it becomes visible on every database at once.
  Readers that meet a pending reservation look up the decision and read
  through the workspace (an "overlay") until the data is materialized.
* Materialization and cleanup happen afterwards, asynchronously, and readers
  cannot observe their progress.

This is what XA/2PC does not give: in XA each server makes its part visible
at its own `XA COMMIT`, so an observer can see one database committed and
another not yet (§8).

**The price** is the classic one of atomic commitment. A participant that
cannot reach `K` while a decision is pending refuses reads and writes of the
reserved branch rather than guess. The design chooses consistency over
availability everywhere, and the tests check that it does.

| Area | Verdict |
|---|---|
| Global atomic visibility and consistent cross-database snapshots | **GO** (⏳ pending the 12,000-case run and implementation mutants) |
| Atomic commit, global abort, irrevocability, exactly-once publication | **GO** |
| Crash recovery and failure handling | **GO** |
| Isolation contract (first committer wins at (database, branch) granularity) | **CONDITIONAL GO**: correct but coarse |
| Availability / operability (coordinator store, in-doubt blocking) | **CONDITIONAL GO**: needs a replicated `K` and operational procedures |
| Performance | ⏳ |
| Atomicity for reads that do not use a global snapshot | **NO-GO by design** (not a guarantee; documented) |

Details and conditions: §10.

## 2. What was built

| Deliverable | Where |
|---|---|
| Formal protocol: model, definitions, guarantees G1–G14, protocol, invariants, mechanisms, XA comparison | [docs/DIST_PROTOCOL.md](docs/DIST_PROTOCOL.md) |
| Architecture and sequence diagrams | [docs/DIST_ARCHITECTURE.md](docs/DIST_ARCHITECTURE.md) |
| Failure and recovery matrix (23 failure classes, blocking table) | [docs/DIST_FAILURES.md](docs/DIST_FAILURES.md) |
| Coordinator (stateless; all state in `K`) | `internal/dtrace/coord.go`, `cmd/bmdcoord` |
| Participant (in each proxy) | `internal/dtrace/part.go` |
| Proxy integration: visibility, write fencing, snapshots | `internal/proxy/dist.go` (+ hooks in `session.go`, `trace.go`, `admin.go`) |
| HTTP transport; fault-injecting transport for tests | `internal/dtrace/http.go`, `internal/dtrace/faults.go` |
| Catalog: `dist_pending`, `dist_epoch`; pending-branch refusals | `internal/catalog/catalog.go` |
| Docker Compose: 3 participant MySQL servers, coordinator store, oracle server; `stack` profile with 3 proxies, coordinator, 3 services, gateway | `dist/docker-compose.yml`, `dist/Dockerfile` |
| Demo (services, gateway, scenario runner) | `cmd/bmddemo`, `scripts/dist-demo.sh` |
| Explicit-state model checker + 15 protocol mutants | `test/distmodel/` |
| Scenario and failure tests | `test/dist/scenario_test.go`, `test/dist/failure_test.go` |
| Differential harness: generator, independent oracle, runner | `test/dist/gen.go`, `test/dist/oracle.go`, `test/dist/diff_test.go` |
| Implementation mutation testing (17 mutants) | `scripts/dist-mutants.py` |
| Benchmark | `test/dist/bench_test.go` |
| Whole validation suite | `scripts/dist-validate.sh` |

Scope as specified: at least 3 independent MySQL instances (each database
on its own server, reached only through its own proxy), independent SQL
proxies, one logical coordinator, several services in one trace, ordinary
shared requests unchanged, branch-aware participants only. Legacy
dual execution is excluded: a legacy-role session that tries to join a
distributed trace is refused.

## 3. The protocol in one page

Full specification: [DIST_PROTOCOL.md](docs/DIST_PROTOCOL.md).

1. **Create.** On `K`: `S0 := W` (the global watermark), trace ACTIVE.
   Context: `traceparent` + `tracestate: bm=<token>`.
2. **Enlist (write-ahead).** The first statement of the trace on database
   `k` makes `k`'s proxy record `k` as a participant on `K` (requires
   ACTIVE) *before* anything runs on `k`.
3. **Open and operate.** A private workspace branch forks from the target at
   its latest visible revision. A trace that a trace with `g > S0` has
   already overtaken there is refused (*doomed*). Local transactions take the
   local trace lock with a crash guard, as in the single-server design.
4. **Freeze.** ACTIVE → PREPARING on `K`: the participant set is final.
5. **Prepare.** Each participant, in one local transaction: validate (first
   committer wins: nothing but holes above the fork, no pending
   reservation), then **reserve** `R := head + 1` with `dist_pending := R`
   and `dist_epoch += 1`, then vote YES. The data is durable in the
   workspace and invisible.
6. **Decide — the commit point.** One transaction on `K`: all votes YES and
   no abort request → `g := ++W`, COMMITTED; otherwise ABORTED. The
   transition is conditional on PREPARING, so concurrent coordinators and
   aborts produce exactly one outcome.
7. **Read.** A reader of `B@k` that meets a pending reservation reads the
   decision from `K` (pull, never push). If it is committed and inside the
   reader's snapshot, it reads `[workspace ≤ wsHead] ∪ [B ≤ R]`; otherwise
   `[B ≤ R−1]`. Snapshot reads are also bounded by the head seen at the
   lookup and below the first materialized trace with `g > S`. If the
   decision can't be read, the read fails.
8. **Materialize, clean up (asynchronous).** Copy the workspace into `B` at
   `R` in one local transaction, then clear the reservation. Delete the
   workspace only after that.

Supporting mechanisms (§6 of the spec, each answered *needed / not needed*
with a reason): a global commit sequence (yes), snapshot watermarks (yes),
versioned branch heads (already there), durable reservations (yes), and
fencing tokens (not for decisions, which are conditional transitions read
from one store; yes for the store's identity: `cluster_id` binding and
`W ≥ max_g`).

## 4. Guarantees and how each was validated

| Guarantee (DIST_PROTOCOL.md §3) | Model checker | Failure tests | Differential | Impl. mutants | Demo |
|---|---|---|---|---|---|
| G1 global atomic visibility | every state, snapshot + latest observers | `AtomicVisibilityObservers`, `SnapshotReadRace`, every crash point | `observe` steps vs. oracle | snapshot-read-unbounded-by-head, overlay-ignores-snapshot, committed-invisible-until-materialized | E, F (observers) |
| G2 consistent cross-DB snapshots | yes | `CoordinatorCrash` (state at `g` and `g−1`) | `observe W-k` steps | stale-decision-cache | A |
| G3 read-your-own-writes | — | `CommitAndAbort` | every traced read | — | — |
| G4/G5 isolation between traces / branches | yes | `ConflictingTraces` | every case (branches `f`, `g`, `base`) | — | — |
| G6 shared environment protection | — | `OrdinaryWrites` | shared state checked after every case | — | D |
| G7 global abort before decision | yes | `PrepareAckLost`, `Partition`, `ParticipantCrashBeforePrepare` | `abort`, `crashop`, faults | ignore-abort-requests, ignore-dead-guard, decide-without-all-votes | B, G, H |
| G8 irrevocable commit | yes | `StaleCoordinator`, `StaleCoordinatorAfterDecision`, `CoordinatorCrash` | `crash:*` faults | decision-not-final | F |
| G9 no silent lost updates | yes | `OrdinaryWrites` | `ord` steps | no-epoch-check-at-commit, prepare-without-reservation | — |
| G10 declared isolation | yes | `ConflictingTraces` | variant `conflict` | no-first-committer-validation, no-doom-check | C |
| G11 exactly-once publication | yes | `CoordinatorCrash` (one committed sub-trace per database), `DuplicatedReorderedMessages` | final state vs. oracle | materialize-without-reservation-check | — |
| G12 crash recovery | crash transitions | 9 crash points, `ParticipantCrashAfterPrepare` | `crash:*`, `lose:k`, `unresolved:k` | premature-cleanup | F, G, H |
| G13 missing trace context, late statements | — | `MissingContext`, `LateStatement` | late operations | statements-after-prepare, no-state-check-at-acquire | — |
| G14 fail closed | — | `Partition`, `RegressedStore`, `ForeignStore` | — | no-watermark-fence, no-cluster-binding | — |

## 5. Validation results

### 5.1 Model checking

`test/distmodel` is an explicit-state model of the protocol, written
independently of the implementation: databases, `K`, coordinator,
participants, ordinary writers, snapshot and latest observers, caches,
crashes, lost acknowledgements and abort requests. Every interleaving is
explored. The checked property is G1/G2/G9/G10/G11 at every state.

| Configuration | States | Violations |
|---|---|---|
| 2 DBs, 1 trace, ordinary writer, snapshot + latest observers, cache, crash, abort, lost acks | 1,485,354 | 0 |
| 2 DBs, 2 traces on both DBs, snapshot observer | 3,606,498 | 0 |
| 3 DBs, 2 traces {0,1} {1,2}, snapshot observer | 3,612,334 | 0 |
| 2 DBs, 2 traces {0,1} {1}, ordinary writer on db1, snapshot observer, lost acks | 6,414,332 | 0 |

**Protocol mutants: 15/15 killed**, each with a counterexample path: no
pending check, no epoch check, observer uses latest decision, stale
undecided cache, premature cleanup, decide without all votes, enlist after
freeze, unconditional decision, trust pushed decision, no first-committer
validation, overlay without R bound, no doom check, prepare ignores dead
guard, fork at head, snapshot read not pinned to head.

**A real bug found by the model checker.** The first version of the read
rule left a snapshot read unbounded when no reservation was pending. The
counterexample `snapshot → lookup → prepare → decide → resolve → read`
shows a trace with `g > S` preparing, committing and materializing between
the lookup and the data read, so the read saw it on one database only. Fixed
in the spec (§4.4, marked *revised*) and the implementation (mutant `o`).

**Redundancy found.** The commit-time `dist_pending = 0` check is defence in
depth: a write is already refused while a reservation is pending, so the
epoch recorded at the first write predates every reservation and the epoch
check refuses the commit. The mutant removing it alone survives, as
expected.

### 5.2 Failure and recovery tests

`test/dist/failure_test.go`, 3 in-process proxies and an in-process
coordinator over a fault-injecting network, each database on its own MySQL
8.4 server. **18/18 pass** on the final commit (351 s,
`dist-results/failure.log`). The first 14 also passed before and after the
connection-pool fix (§11). The last four were added after the
implementation mutants (§5.4) and the 12,000-case run (§5.3) showed gaps.

| Test | What it does |
|---|---|
| `ParticipantCrashBeforePrepare` | proxy dies inside a local transaction → crash guard → NO → ABORTED |
| `ParticipantCrashAfterPrepare` | prepared proxy unreachable for resolve/cleanup; readers use the decision; restart materializes |
| `PrepareAckLost` | YES lost once (retry, same vote); all answers lost → ABORTED, the prepared participant discards |
| `CoordinatorCrash` × 9 | crash at freeze, after freeze, after prepare, before decision commit, after decision, after partial resolve, during materialization, during participant prepare, during cleanup; no partial state ever; recovery reaches the expected decision; exactly one committed sub-trace per database |
| `StaleCoordinator` | a coordinator stalls before deciding while another aborts / finalizes: one outcome, reported identically |
| `RegressedStore` | `K` restored from an old backup: participants refuse its answers; committed data stays |
| `Partition` | coordinator ↔ b before prepare → abort; c ↔ `K` after prepare → reads on c fail closed, writes refused, others unaffected, heal converges |
| `DuplicatedReorderedMessages` | every message duplicated, the copy 300 ms late |
| `StaleCache` | an undecided answer cached for `S` is not reused for a later snapshot |
| `ConflictingTraces` | overlap → first finalizer wins; disjoint → both commit; doomed trace refused; 4 concurrent finalizations → one outcome |
| `OrdinaryWrites` | ordinary commit before prepare aborts the trace; ordinary transaction spanning the reservation refused; writes refused while pending; shared unaffected |
| `MissingContext` | no context inside a traced transaction, malformed context, bad token |
| `AtomicVisibilityObservers` | 3 observers (1 at latest, 2 at global snapshots) during 15 commits with delayed and lost materializations: 0 inconsistent of ~19,000 observations |
| `CommitAndAbort` | basic scenario |
| `StaleCoordinatorAfterDecision` | a coordinator stalls before deciding while another decides and dies before resolving: the stalled one must not decide again (`g` is final) |
| `ForeignStore` | `K` replaced by another cluster's store whose watermark passes every `max_g`: refused by the cluster binding alone |
| `SnapshotReadRace` | a trace with `g > S` prepares, commits and materializes between a snapshot read's lookup and its data read (hook `part.view.after-lookup`): the read does not see it. This is the model checker's counterexample, replayed on the implementation |
| `LateStatement` | statements reach a database after the trace was aborted (by the gateway, or at finalization) while the prepare and resolve messages to it were lost: refused |

### 5.3 Differential testing against an independent oracle

The oracle (`test/dist/oracle.go`) runs on a **separate plain MySQL server**
without BranchMySQL. It models all databases as one logical state, with one
plain database per branch, per trace workspace, and per committed global
snapshot (`<prefix>_ck<g>`, copied at each decision). It implements the
specification's rules (admission, doom, dead guard, first committer wins,
abort, finalize, lost participants) directly. It never queries the
implementation. Each generated case is a schedule of traces across the three
databases with ordinary writes, aborts, crashes, lost or unresolved
participants, recovery, and observations at latest and at past global
snapshots. The runner compares every statement result, every decision, every
observation and the final state of each branch. It also checks that shared
`integration` is unchanged and that nothing is left over (workspaces,
reservations, unresolved sub-traces).

| Run | Cases | Traces | Discrepancies |
|---|---|---|---|
| smoke, variant `default`, seed 1 | 50 | 98 (65 committed, 33 aborted); 354 ops, 161 observations, 78 ordinary writes, 36 faults | **0** |
| ⏳ `default`, seed 1 | 4,000 | | |
| ⏳ `conflict`, seed 1 | 4,000 | | |
| ⏳ `faults`, seed 1 | 4,000 | | |

**First 12,000-case attempt (superseded).** The `default` variant
completed 4,000 cases with 29 discrepancies. The `conflict` variant had 3
by case 1,343 when the run was stopped. Logs:
`dist-results/superseded/`. There were three causes:

* **Implementation bug (1 case, default 2896).** A trace was aborted at
  finalization, and the abort message to database b was lost (fault
  `unresolved:b`). b's sub-trace was still ACTIVE, so a later statement of
  the aborted trace ran there and returned rows. No data was affected,
  because the trace's workspace is discarded. But a statement after the
  freeze must be refused (failure matrix row 22). Fix: when a local
  transaction of a trace starts on an ACTIVE sub-trace, the participant reads
  the trace's state in `K` and refuses unless it is ACTIVE. This costs one
  read in `K` per traced local transaction (§6). It has its own failure test
  (`LateStatement`) and mutant (`no-state-check-at-acquire`).
* **Oracle modelling error (4 cases, default 2090 and 2706, conflict 776
  and 1343).** A participant crashed twice on the same database. The second
  crash happens at the same point as the first (`part.acquire.after-lock`),
  before the participant reads the first crash's guard, so no abort request
  reaches `K`. The oracle treated the second crash as a refusal that
  requests an abort, and so expected later enlistments on other databases
  to be refused. The trace aborts either way (NO vote). The oracle now
  models the second crash as another crash.
* **Harness (24 cases).** A branch delete at the end of a case found a
  proxy session that was still closing. The runner now retries while the
  branch is in use.

All five result cases pass when replayed alone on the final commit
(`DIST_SEED=<case> DIST_CASES=1`). The table above is from the full rerun
on the final commit.

The first 50-case run reported 450 discrepancies, all of class `harness`:
the runner could not delete a case's branches while its own pooled
connections still used them. That was fixed in the harness, with no change
to the implementation.

### 5.4 Mutation testing of the implementation

`scripts/dist-mutants.py` removes or weakens one essential rule at a time
in the real code (`internal/dtrace/part.go`, `coord.go`,
`internal/proxy/dist.go`). For each mutant it runs the failure suite, then
the differential harness (60 cases × 3 variants, seed 7001), stopping at the
first suite that fails. "Killed by" names the first suite that failed and
its failing tests.

| Mutant | Rule removed | First run (14 failure tests) | Final run (18 failure tests) ⏳ |
|---|---|---|---|
| snapshot-read-unbounded-by-head | §4.4 head bound (stale visibility) | **survived** | ⏳ |
| overlay-ignores-snapshot | committed trace with `g > S` shown at `S` | failure: AtomicVisibilityObservers, ParticipantCrashAfterPrepare | ⏳ |
| committed-invisible-until-materialized | overlay disabled (visibility tied to materialization) | failure: AtomicVisibilityObservers, CoordinatorCrash, OrdinaryWrites, ParticipantCrashAfterPrepare, Partition | ⏳ |
| stale-decision-cache | undecided cached for latest reads | failure: AtomicVisibilityObservers, ConflictingTraces, CoordinatorCrash, OrdinaryWrites | ⏳ |
| no-watermark-fence | `W < max_g` accepted | failure: RegressedStore | ⏳ |
| no-cluster-binding | foreign store accepted | **survived** | ⏳ |
| no-epoch-check-at-commit | missing fencing of ordinary commits | failure: OrdinaryWrites | ⏳ |
| no-first-committer-validation | prepare validation | failure: ConflictingTraces, OrdinaryWrites | ⏳ |
| no-doom-check | open after a newer committed trace | failure: ConflictingTraces | ⏳ |
| statements-after-prepare | admission freeze on the participant (prepared sub-trace) | differential `default` (1 result discrepancy) | ⏳ |
| no-state-check-at-acquire | admission freeze on the participant (sub-trace still ACTIVE, message lost) | (added after the first run) | ⏳ |
| ignore-dead-guard | crash guard | failure: ParticipantCrashBeforePrepare | ⏳ |
| ignore-abort-requests | global abort before the decision | failure: ParticipantCrashBeforePrepare | ⏳ |
| decide-without-all-votes | incomplete participant preparation | failure: CoordinatorCrash, Partition, PrepareAckLost | ⏳ |
| decision-not-final | conditional decision | **survived** | ⏳ |
| prepare-without-reservation | durable reservation | failure: CoordinatorCrash, ParticipantCrashAfterPrepare, ParticipantCrashBeforePrepare, PrepareAckLost | ⏳ |
| premature-cleanup | cleanup before resolution | failure: AtomicVisibilityObservers, CoordinatorCrash, OrdinaryWrites | ⏳ |
| materialize-without-reservation-check | resolve sanity checks (assertions) | **survived** (equivalent, see below) | ⏳ |

**First run: 13/17 killed.** Four mutants survived. Each was analysed:

* **decision-not-final** was a test gap, and the mutant is a real bug. If
  a stalled coordinator reaches its decision after another coordinator
  committed the trace but before resolution changed the participants' rows
  in `K`, the mutant commits the trace a second time with a new `g`. That
  changes the commit order after it was reported, and a reader at a
  snapshot between the two values loses the trace. The existing
  `StaleCoordinator` test let the first coordinator resolve before the
  stalled one went on, so the rows were no longer PREPARED. New test:
  `StaleCoordinatorAfterDecision` (kills it: `g` 2 → 3).
* **no-cluster-binding** was a test gap. `RegressedStore` replaces `K` with
  a store whose watermark is behind, which the watermark fence already
  catches. New test: `ForeignStore`, another cluster's store that is ahead
  (kills it).
* **snapshot-read-unbounded-by-head** was a test gap. It is the model
  checker's race (§5.1), whose window is too narrow for the random tests to
  hit. New hook point `part.view.after-lookup` and test `SnapshotReadRace`,
  which replays the counterexample deterministically (kills it: the
  snapshot read saw the trace with `g = S + 1`).
* **materialize-without-reservation-check** is an equivalent mutant. It
  removes two assertions in `apply`: the sub-trace is PREPARED, and the
  branch's pending reservation is the sub-trace's. Under the protocol a
  COMMITTED decision implies that every sub-trace is PREPARED, and only this
  `apply` clears the reservation, so neither assertion can fail unless
  another rule is already broken. The model checker checks that invariant
  (pending = R while PREPARED). The assertions stay as defence in depth.

The 12,000-case run added **no-state-check-at-acquire** for the
implementation bug it found (§5.3).

### 5.5 Demo (real processes, Docker Compose)

`scripts/dist-demo.sh`: 3 MySQL servers + `K`, 3 proxies, the coordinator
(restart policy), 3 services that only propagate W3C trace context
(`pkg/bmtrace`), and a gateway. **24/24 checks pass.**

| Scenario | Result |
|---|---|
| A: workflow across 3 services/3 databases commits; integration unchanged; state at `g−1` is the old one | pass |
| B: room service fails → gateway aborts → nothing visible | pass |
| C: two conflicting workflows concurrently → exactly one commits, consistent | pass |
| D: ordinary request (no trace) on shared integration | pass |
| E: 2 observers at global snapshots during 20 workflows | 10,556 observations, 0 inconsistent |
| F: coordinator process exits (`os.Exit`) right after its decision; gateway sees "unknown"; restart + recovery → COMMITTED everywhere | pass, 522 observations during the crash, 0 inconsistent |
| G: proxy of c stopped at finalization → ABORTED, nothing visible; after restart, state consistent, service resumes | pass |
| H: MySQL server b stopped at finalization → ABORTED, nothing visible; after restart, consistent, service resumes | pass (see below) |

In H, the first workflow after MySQL b restarted aborted cleanly: the pricing
service's pooled connection to proxy b still had a dead backend session.
This is what a MySQL client sees after a server restart, and the proxy closes
that client connection so the driver discards it. The next workflow
committed.

### 5.6 Regression

The existing suites are unchanged by this branch: `internal/rewrite` ok,
`test/integration` ok (218.6 s), `test/trace` ok (199.4 s)
(`dist-results/regression.log`). In non-distributed mode the proxy behaves
exactly as on `trace-poc`. ⏳ To be rerun on the final commit.

## 6. Performance ⏳

`TestDistBench` (in-process proxies and coordinator; each database on its
own MySQL 8.4 server in Docker on one machine; durable commits). Single-server
reference: `REPORT-trace-poc.md` §8 (about 11 ms per traced local
transaction, create 5.9 ms, finalize 16–20 ms).

| Measure | Result |
|---|---|
| Trace creation | ⏳ |
| First traced statement on a database (enlist + open) / later statements | ⏳ |
| Participant preparation (parallel) | ⏳ |
| Global commit latency (freeze + prepare + decide) | ⏳ |
| Materialization + cleanup (after the gateway has its answer) | ⏳ |
| Visibility lookup overhead (point select, branch vs root) | ⏳ |
| Read with an unmaterialized commit: cached / uncached decision | ⏳ |
| Throughput, 3-database workflows, 1 / 4 / 16 workers | ⏳ |
| Read throughput, root vs feature, 1 / 8 / 32 readers | ⏳ |
| Recovery of 10 / 50 prepared, undecided traces | ⏳ |
| Blocking during a partition: time to refusal; unaffected paths | ⏳ |

Caching and batching were investigated only after correctness. The one cache
kept is the decision cache: decided answers are kept forever, undecided ones
only for snapshots `S ≤ W`, never for latest reads. Batching decisions
(several traces per `K` transaction) and sharding `K` per target branch are
possible but not implemented (§11).

## 7. Commands

```sh
docker compose -f dist/docker-compose.yml up -d --wait    # 5 MySQL servers
GO=scripts/go.sh scripts/dist-validate.sh                 # everything below
# individually:
scripts/go.sh test -v ./test/distmodel/                                        # model checker + mutants
scripts/go.sh test -v -run 'TestDist[^DB]|TestDistDuplicated' ./test/dist/     # failure tests
DIST_CASES=4000 DIST_VARIANT=conflict scripts/go.sh test -v -run 'TestDistDifferential$' ./test/dist/
python3 scripts/dist-mutants.py                                                # implementation mutants
DIST_BENCH=1 DIST_REPORT=bench.json scripts/go.sh test -v -run TestDistBench ./test/dist/
scripts/dist-demo.sh                                                           # demo; `down` removes it
```

## 8. Comparison with XA / conventional 2PC

| | MySQL XA | This protocol |
|---|---|---|
| Atomic outcome | yes | yes |
| Atomic **visibility** | no: each server exposes its part at its own `XA COMMIT` | yes: one decision row; overlay until materialized |
| Cross-database snapshot | no | yes (global sequence `g`, watermark `W`) |
| In-doubt window holds | InnoDB row locks | a branch-level reservation (writes to the target branch on that database); reads continue while `K` is reachable |
| Read-path cost | none | one branch-row lookup per statement on a non-root branch, plus a decision lookup while a reservation is pending |
| Conflict granularity | rows | (database, branch) |
| Requirements | any InnoDB table | BranchMySQL-managed tables |

The closest published design is Percolator. The `dtraces` row plays the
primary lock, reservations play the secondaries, `W` plays the timestamp
oracle, and readers that meet an unresolved secondary consult the primary.
The difference is that the trace's writes stay in a private workspace, so a
failed writer never leaves anything for readers to clean up.

## 9. Assumptions

1. `K` is a linearizable store with durable transactions (here one MySQL
   8.4 server). The decision is only as durable as `K`.
2. Each participant database is one MySQL server (or a primary with
   synchronous durability). A database that loses committed transactions
   (e.g. failover to a lagging replica) can lose a prepared reservation.
   This is out of scope, as it is for XA.
3. Every proxy of a database shares that database's metadata (several
   proxies per database work; tested with one).
4. All branch creation in distributed mode goes through the coordinator
   (per-database `BRANCH CREATE` is refused), so a branch forks at one
   global snapshot everywhere.
5. Clocks are not trusted for correctness. Expiry and `recover-stale`
   use them only for liveness.
6. Services are branch-aware participants that propagate trace context.
   Legacy dual-execution participants are excluded.
7. The trace token is a capability: whoever has the context can act in
   the trace (as in the single-server design).

## 10. Verdicts

**GO: global atomic visibility and consistent cross-database snapshots.**
An observer at one global snapshot never saw part of a trace: not in the
model checker (all interleavings of the configurations above), not in the
failure tests (every crash point, lost and delayed materializations), not in
the differential observations, and not in the demo (over 11,000
observations, including during a real coordinator crash). Latest reads are
monotone per database, as specified, and are not cross-database snapshots.
The spec says so explicitly (G1 and non-guarantees). ⏳ Final confirmation:
12,000 differential cases and implementation mutants.

**GO: atomic commit, global abort, irrevocable commit, exactly-once
publication, crash recovery.** Each has a test at every crash point the spec
lists, a model-checker mutant, and an implementation mutant (⏳).

**CONDITIONAL GO: isolation contract.** Conflicts are detected at
(database, branch) granularity, so two traces that touch different rows of
the same database and target branch cannot both commit if their lifetimes
overlap. Ordinary writes to a target branch are refused while a reservation
is pending there. This is correct and simple, but too coarse for heavy
concurrent use of one branch. Condition: row- or key-range-level validation
before relying on concurrent traces per branch.

**CONDITIONAL GO: availability and operations.** Conditions:
* `K` must be highly available and must never go back in time (synchronous
  replication). A regressed `K` is detected only by databases that applied
  a newer decision, which then refuse it (fail closed). A database that
  never did cannot tell.
* While a trace is in doubt, ordinary writes to its target branch on
  prepared databases are refused. While a participant cannot reach `K`,
  reads of a branch with a pending reservation there are refused. Both are
  bounded by coordinator recovery and partition duration. Applications must
  retry error 1213/1205.
* `K` is a throughput bound (one decision transaction per trace on one
  sequence row). ⏳ numbers.

**⏳ Performance.**

**NO-GO by design: atomicity without a snapshot.** Two latest reads on two
databases are two points in time and may straddle a decision. The protocol
offers global snapshots (`BRANCH SNAPSHOT <S>|NOW`). Observers that need
atomicity must use one. This is a declared non-guarantee, not a defect.

## 11. Limitations and unresolved issues

* **Conflict granularity** (§10).
* **Ordinary revisions are not globally ordered.** Ordinary single-database
  commits on a non-root branch are included in a snapshot read up to the
  stop point per database. They have no cross-database atomicity to
  preserve, but a snapshot is not a point in time for them.
* **`K` as a single sequence.** Sharding per target branch is possible (the
  snapshot only needs one sequence per set of comparable traces) but is not
  implemented.
* **Historical `AS OF` reads on distributed branches** are not integrated
  with global snapshots; use `BRANCH SNAPSHOT`.
* **Abort requests at commit.** The decision checks abort requests stored in
  `K` and the participants' local requests (through their NO votes). It
  cannot know about a failure no participant recorded (e.g. a service that
  swallowed an error), as with any commit protocol.
* **Store regression** is detected only through `max_g` (§10).
* **Connection robustness.** The participant's connection pool reused dead
  connections after a database restart (found by demo scenario H). Fixed:
  connections idle for more than 1 s are pinged before reuse, and the gate
  connection is checked at each bind. The first statement of a client
  session whose backend died still fails once, as with MySQL.
* **No retention** of finished trace rows in `K` or `_bm_dsub`.
* **Benchmark environment:** one machine, Docker, durable commits. Network
  latency between real hosts adds about 4 round trips to `K` per finalize
  and 1 per enlistment.
