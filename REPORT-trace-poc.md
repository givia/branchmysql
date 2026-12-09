# Trace-scoped atomic branching: PoC report

This report covers BranchMySQL's trace-scoped atomic branching with
validated legacy reads and writes. It records what was built, how it was
validated, what was found, what it costs, and a verdict for each area. The
design is in [docs/TRACE_ARCHITECTURE.md](docs/TRACE_ARCHITECTURE.md), the
promises in [docs/TRACE_CORRECTNESS.md](docs/TRACE_CORRECTNESS.md), the
supported SQL in [docs/TRACE_COMPATIBILITY.md](docs/TRACE_COMPATIBILITY.md),
and the gaps in [docs/TRACE_LIMITATIONS.md](docs/TRACE_LIMITATIONS.md).

Branch `trace-poc`, from `main` at 3f42a07. All numbers come from one
workstation: MySQL 8.4 in Docker, with Go 1.26 tests in Docker on the host
network, on 2026-12-09.

## 1. Summary

| Area | Verdict |
|---|---|
| Core trace-scoped atomic branching | **GO** |
| Legacy read validation | **CONDITIONAL GO** |
| Legacy write validation | **CONDITIONAL GO** |
| Concurrency and recovery | **GO** |
| Practical incremental microservice migration | **CONDITIONAL GO** |

What the validation observed:
* **Differential testing:** 14,500 generated cases with 15,972 traces were
  checked against an independent oracle. There were **0 discrepancies of any
  class**: no unsafe acceptance, no incorrect publication, no isolation
  violation, no incorrect response, and no false-positive abort. BranchMySQL
  and the oracle reached the same decision for every trace (11,684
  committed, 4,288 aborted).
* **Failure injection:** crashes at all 7 coordinator points and 5 participant
  points. Every trace ended either fully published exactly once or aborted
  with the target unchanged.
* **Atomic visibility:** an observer took 1,941 snapshots during a
  publication slowed down between tables. It saw only the before and after
  states.
* **Model checking:** an exhaustive exploration of the protocol with up to 3
  participants (40,788 states) found no violation. Each of the 6 protocol
  rules, removed alone, produces a counterexample.
* **Mutation testing:** all 15 seeded bugs were detected.
* **Demo:** all 13 demo scenarios pass over HTTP with real services.
* **Regression:** the full BranchMySQL integration suite passes: the 35
  existing tests plus 7 new ones; the eighth new test, the overhead
  measurement, is skipped unless enabled.

Zero observed violations is an empirical result for these workloads and
bounds, not a proof (§8).

What the validation found and fixed:
* **The model checker found a protocol hole** (§6.3): a participant that
  crashed after taking the trace lock but before recording its crash guard
  let the trace commit without its work.
* **Three pre-existing BranchMySQL bugs**, found by the compatibility tests,
  of which the first is an isolation bug on the ordinary path:
  * `SET @v = (SELECT … FROM <branched table>)` read physical rows of every
    branch;
  * `CALL` took a multi-result path that bypassed statement routing;
  * `EXPLAIN` failed when the statement had a leading comment.
* **One test gap**, found by mutation testing: no test had rows differing only
  in identity.

The main costs and limits:
* Every traced local transaction pays about 11 ms on this machine (two
  durable commits).
* Legacy writes read whole tables (419 ms per point update at 10,000 rows).
* Legacy participation is useful only on data that the target branch, and
  the trace's aware participants, have not changed.

## 2. What was built

| Deliverable | Location |
|---|---|
| Trace coordinator: library, HTTP service, recovery | `internal/trace`, `cmd/bmcoord` |
| Proxy integration: context, binding, gate, routing, legacy dual execution | `internal/proxy/trace.go` (+ small hooks in `session.go`, `admin.go`, `server.go`) |
| Generic instrumentation (W3C trace context → SQL comments) | `pkg/bmtrace` |
| Independent oracle on plain MySQL | `test/trace/oracle.go` |
| Differential framework: generator, comparison, classification, minimizer | `test/trace/{gen,poc,compare,diff_test}.go` |
| Randomized and property-based tests | `TestTraceDifferential`, `TestTraceDifferentialCompatible`, `TestTraceDifferentialWrites` |
| Bounded state exploration | `test/trace/model_test.go` |
| Failure injection, concurrency | `test/integration/trace_failure_test.go` |
| Scenario and compatibility tests | `test/integration/trace_test.go`, `trace_compat_test.go` |
| Mutation testing | `scripts/trace-mutants.py` |
| Docker Compose demo, one command | `demo/`, `cmd/bmdemo`, **`scripts/trace-demo.sh`** |
| Validation suite, one command | **`scripts/trace-validate.sh`** |
| Documents | `docs/TRACE_{ARCHITECTURE,CORRECTNESS,COMPATIBILITY,LIMITATIONS}.md`, this report |

Architectural decisions (details in TRACE_ARCHITECTURE.md):
1. **Workspaces are ordinary branches** (`~t<id>.L` from shared integration,
   `~t<id>.T` from the target). This needed no new storage mechanism.
2. **Publication is one revision.** The latest committed version of every key
   changed in *T* is copied into the target at *H0+1*, in the transaction that
   moves the head and sets COMMITTED. This reuses the existing revision
   publication, so history, `AT` reads, tombstones and `superseded_at` behave
   as for any commit. Nothing is ever rolled back by reverting published data.
3. **MySQL is the coordinator's store.** The trace row is the trace's lock.
   Every transition is a conditional update under it. The coordinator
   process is stateless.
4. **Context is carried in each statement**, as a sqlcommenter comment. A
   capability token is required, and the participant's role comes from
   trusted proxy configuration. Ambiguity fails closed.
5. **The gate.** A participant holds the trace lock for each local
   transaction, which serializes the trace's local transactions. A crash
   guard, which the participant keeps locked while it lives, turns any
   participant death into an abort.
6. **Legacy statements are dual-executed.** Each runs on a twin session in
   *L*, then in *T*, with synchronized session state and a pinned
   timestamp. It is accepted only if the outcome, metadata, rows, warnings
   and write sets (with before-images) are equal.

## 3. Baseline and regression

| | Command | Result |
|---|---|---|
| Baseline (3f42a07, before any trace code) | `go vet ./... && go test ./internal/... ./test/integration/` | vet clean; 35/35 integration tests pass (80 s) |
| After the PoC (a8cc3a9 + the write-heavy test variant) | same | vet clean; 43 top-level tests, all pass (129 s; `TestTraceOverhead` skips unless enabled) |

Existing behaviour is unchanged for sessions that send no trace context.
Two of the three ordinary-path fixes change behaviour, both from incorrect
to correct:
* `SET` with a subquery on a branched table now sees the session's branch.
* `EXPLAIN /*comment*/ SELECT …` now works.

## 4. Commands executed

```sh
export BM_TEST_BACKEND='root:root@tcp(127.0.0.1:13306)/'
go vet ./... && go test -count=1 ./internal/... ./pkg/...
go test -count=1 -timeout 30m ./test/integration/                 # regression + trace tests
go test -count=1 -v -run TestTraceModel ./test/trace/              # model checker
TRACE_CASES=10000 TRACE_SEED=1 TRACE_WORKERS=6 TRACE_REPORT=d10k.json \
  go test -count=1 -v -timeout 6h \
  -run 'TestTraceDifferential$|TestTraceDifferentialCompatible|TestTraceDifferentialWrites' ./test/trace/
GO=go python3 scripts/trace-mutants.py                             # 15 mutants
BM_TRACE_BENCH=1 go test -count=1 -v -run TestTraceOverhead ./test/integration/
scripts/trace-demo.sh                                              # demo, scenarios A-L
# all of the above (demo with DEMO=1):
scripts/trace-validate.sh
```

(In this environment `go` was run in a `golang:1.26` container on the host
network; the commands are otherwise the same.)

## 5. Differential testing (spec §14–16)

**Setup.** Each case is generated from its seed:
* Data: a 4-table schema (hotels; rooms with an FK and `UNIQUE(hotel_id,
  number)`; notes with `ON DELETE CASCADE`; base data).
* Divergence: optional extra shared writes, a target branch that diverges
  from shared, and sometimes a nested target (a child of a child).
* Traces: one or two, with ordinary writes to the target during the trace.
* Operations: participants of random role run 1–3-statement local
  transactions that commit or roll back. They cover 9 read shapes (joins,
  aggregates, `GROUP BY`, duplicates, ordered and unordered) and 16 write
  shapes (updates by key and by predicate, inserts, deletes, FK cascades,
  unique conflicts, identity-only differences).

The oracle executes the same case on plain MySQL databases with full copies.
It uses another client library and shares no BranchMySQL code. BranchMySQL
executes the case through the proxy and the coordinator. Every difference is
classified.

| Run | Seeds | Cases | Traces | Ops | Oracle = BranchMySQL decisions | Discrepancies | Time |
|---|---|---|---|---|---|---|---|
| Default | 1–10000 | 10,000 | 11,472 | 44,755 | 8,069 COMMITTED / 3,403 ABORTED | **0** | 1,654 s |
| Compatible (target diverges away from the workload) | 1000001–1002500 | 2,500 | 2,500 | 11,339 | 2,127 / 373 | **0** | 378 s |
| Write-heavy (90 % legacy, 80 % writes, 80 % diverged) | 2000001–2002000 | 2,000 | 2,000 | 9,064 | 1,488 / 512 | **0** | 331 s |
| **Total** | | **14,500** | **15,972** | **65,158** | **11,684 / 4,288** | **0** | |

**Coverage**, summed over the three runs:

| | Aware | Legacy |
|---|---|---|
| Read statements | 20,530 | 21,749 (1,405 the oracle says must abort) |
| Write statements | 17,519 | 24,851 (984 the oracle says must abort) |
| Local transactions committed / rolled back | 6,658 / 2,175 | 7,983 / 2,739 |
| Nested targets, cases with two traces, cases with writes during a trace | 2,195 / 1,472 / 749 | |

Oracle abort reasons:
* target changed: 1,899;
* rows differ: 1,885;
* write sets differ: 317;
* outcome (error) differs: 172;
* statement info (`Rows matched`) differs: 15.

Each abort reason appeared hundreds of times or more, except the
statement-info class. BranchMySQL detected every one: a conflict detection
rate of 100 % on observed conflicts.

Finalization latency inside the differential run (prepare + publish, small
traces): median 20.6 ms, 99th percentile 64 ms.

**Counterexamples.** None in these runs. Discrepancies found while the
harness was being built were all in the harness, and are recorded in
git history:
* an abort error was counted as an acceptance;
* the shadow session's `statement_id` variable was copied;
* the `character_set_results` collation was not restored.

The minimizer (delta debugging over operations and statements) is in place
and was exercised during those fixes.

## 6. Other validation

### 6.1 Failure injection and concurrency (spec §18)

`test/integration/trace_failure_test.go` contains 24 subtests, all passing.

* **Coordinator crash** at each of `create.before-commit`,
  `prepare.before-commit`, `finalize.after-prepare`,
  `publish.after-first-table`, `publish.before-commit`, `publish.after-commit`
  and `cleanup.before-delete`:
  * The target is unchanged until COMMITTED is durable.
  * Recovery plus a repeated finalization publish the trace exactly once: the
    head advances by 1 and the booking exists once.
  * No workspaces are left.
* **Participant crash** at each of `acquire.after-guard`, `acquire.after-lock`,
  `legacy.between-executions`, `legacy.before-compare` and
  `legacy.between-commits`. The client sees a failure. The application is
  assumed to swallow it, and the trace still ends ABORTED ("stopped during a
  local transaction"), with the target unchanged.
* An operation arriving during finalization aborts the trace.
* A live participant is not taken for a dead one by recovery.
* A client disconnect inside a local transaction rolls it back, and the trace
  commits without it.
* **Concurrency:**
  * 4 concurrent finalizations publish once, and all report the same commit
    sequence.
  * Finalize racing abort ×12: both callers are told the final outcome, and
    the target matches it.
  * A slow participant makes finalization abort after the lock wait, and its
    late COMMIT is reported as an abort.
  * An ordinary write to the target aborts the trace.
  * A pooled connection does not leak the trace.
  * A stale context is refused.
  * A swallowed abort still prevents the commit.
  * An expired trace is recovered.
* **Atomic visibility:** 3 observers ran during publication of 200 + 1 + 1
  rows in 3 tables, delayed 300 ms after the first table. There were 1,941
  observations, all before or after.

The demo's scenario J repeats the coordinator crash with a real process
exit: Docker restarts the coordinator, its recovery loop resumes the
PREPARING trace, and a polling observer sees no partial state.

### 6.2 Compatibility (spec §10, §21)

`TestTraceCompatibility` runs the constructs listed in TRACE_COMPATIBILITY.md
through a legacy participant on a target equal to shared, and all are
accepted:
* `REPLACE`, `ON DUPLICATE KEY UPDATE`, `INSERT IGNORE`;
* multi-table `UPDATE`;
* binary-protocol prepared statements;
* `UNION`, CTEs with window functions, `SHOW`;
* `FOR UPDATE`, savepoints, `SET @v = (SELECT …)`;
* `NOW()` and `RAND(seed)`.

The trace commits. It also checks 11 refusals and an identity-only conflict.
Here the unsupported-operation rate is 11 of 11 by construction: the
generator emits only supported statements, so the differential runs report
0 refusals.

### 6.3 Model checking (spec §17)

`test/trace/model_test.go` explores every interleaving of these actors:
* participants, each of which records a guard, acquires the lock, writes,
  commits with a pre-commit check, releases and acknowledges, or rolls back,
  crashes, or times out;
* a gateway abort;
* the coordinator's prepare, publish and settle steps, where a crash is a
  step not taken and recovery repeats steps;
* an ordinary writer that advances the target.

It checks 7 invariants in every state:
* committed ⇒ no abort was acknowledged;
* committed ⇒ no participant saw a failure;
* acknowledged commits are published;
* only committed work is published;
* no publication over a moved head;
* no commit while a participant is inside a local transaction;
* no commit acknowledged in an aborted trace.

It also checks that terminal states are stable and that no state is stuck.

| Participants | States | End states COMMITTED / ABORTED | Violations |
|---|---|---|---|
| 1 | 262 | 6 / 25 | 0 |
| 2 | 3,364 | 36 / 218 | 0 |
| 3 | 40,788 | 216 / 1,802 | 0 |

Each protocol rule, removed alone, gives a counterexample:
* No crash guard: guard → crash → prepare → publish (committed although the
  participant failed).
* No pre-commit check: acquire → gateway abort → commit → ack.
* Prepare ignores the lock: acquire → prepare → publish.
* No head check: ordinary write → prepare → publish.
* Publish ignores requests: prepare → gateway abort → publish.
* Late arrival not aborted: guard → prepare → acquire → publish.

**Finding.** The first version of the model, which mirrored the
implementation of the time, failed on *acquire → crash → prepare →
publish*. A participant could die after taking the trace lock but before
committing its guard, and nothing recorded the failure. The fix records the
guard *before* waiting for the lock and locks it by deleting it inside the
hold. Lock holders read guards with `SKIP LOCKED`, so a live participant's
guard is ignored and a dead one's counts. The implementation was changed to
match. The test points `acquire.after-guard` and `acquire.after-lock` and the
mutant `no-crash-guard` cover it.

### 6.4 Mutation testing (spec §19)

`scripts/trace-mutants.py` applies each seeded bug, runs the trace
integration tests and 150 differential cases, and restores the sources.

| Mutant | Integration | Differential |
|---|---|---|
| compare-row-counts-only | killed | killed |
| ignore-row-identities | killed¹ | survived |
| skip-read-validation | killed | killed |
| skip-write-set-validation | killed | survived² |
| ignore-constraint-mismatch | killed | killed |
| publish-after-abort | killed | killed |
| publish-one-table-at-a-time | killed | survived |
| skip-head-check | killed | killed |
| ignore-running-participant | killed | survived |
| publish-legacy-workspace | killed | killed |
| leak-context-through-pool | killed | survived |
| no-crash-guard | killed | survived |
| late-arrival-not-aborted | killed | survived |
| no-commit-check | killed | survived |
| untraced-statement-joins-transaction | killed | survived |

Result: **15/15 killed.**

¹ In the first mutation run (14 mutants), `ignore-row-identities` survived
both suites: no test had two rows equal except for their key. The
identity-only scenario in `TestTraceCompatibility` was added, along with
generator operations on `notes` that create such differences, and the mutant
is now killed.

² Killed by the differential suite in the first run. The generator change
moved its seeds, and the 150 cases of the second run happen to contain no
write-set conflict that the remaining checks miss.

The differential suite alone misses the protocol and timing mutants. It
does not inject crashes, observe intermediate states, or reuse connections.
That is why the failure-injection suite exists.

## 7. Demo (spec §20)

`scripts/trace-demo.sh` brings up the whole stack, runs the scenarios, and
returns the runner's exit status. The stack:
* MySQL 8.4;
* the proxy;
* the coordinator, with fault injection enabled and a restart policy;
* the gateway;
* hotel and pricing services (aware), the room service (legacy), and a twin
  of each with the other role.

Result: **13 passed, 0 failed; 0 workspace branches left.**

| Scenario | Outcome |
|---|---|
| A compatible legacy read | COMMITTED. feature-A gets the hotel changes, shared is unchanged. |
| B conflicting legacy read | ABORTED (room 40 only in feature-A). feature-A is unchanged. |
| C compatible legacy write | COMMITTED, and read back by the legacy service. The change appears only in feature-A. |
| D conflicting legacy write | ABORTED (different before-images). |
| E equal affected-row counts | ABORTED (2 rows each, different rows; reason: write set). |
| F constraint mismatch | ABORTED (duplicate key in feature-A only). |
| G late conflict | 5 successful aware and legacy steps, including a 3-statement booking, then a conflicting read: ABORTED, nothing visible. |
| H swallowed error | The room service answers 200 and the gateway reports ABORTED. |
| I concurrent traces | The first commits and the second aborts (first committer wins). |
| J coordinator crash | The process exits mid-publication. After restart and recovery the trace is COMMITTED, and no partial state was observed. |
| K nested branches | On feature-B (a child of feature-A), a compatible trace commits and a conflicting one aborts. feature-A, sibling feature-C and shared are unchanged. |
| L gradual migration | See below. |
| Z untraced requests | Ordinary behaviour on shared integration. |

Scenario L ran two workflows under four service configurations, each on a
fresh branch of shared:

| Workflow | all legacy | hotel aware | hotel + pricing aware | all aware |
|---|---|---|---|---|
| rename + reprice hotel; change + read room | COMMITTED | **ABORTED** | COMMITTED | COMMITTED |
| reprice rooms; list rooms | COMMITTED | COMMITTED | **ABORTED** | COMMITTED |

The committed runs agree on the result. The aborts are the expected kind:
* With only hotel migrated, the legacy pricing service updates the hotel row
  that hotel changed in *T* only.
* With hotel and pricing migrated, the legacy room service lists rooms that
  pricing changed in *T* only.

These workflows cannot run safely until the reading service is migrated as
well. Migration must follow the data flow of each workflow.

## 8. Overhead (spec §21)

`TestTraceOverhead`, in-process proxy, medians.

**Statement latency (ms)** by table size. Rows are the point statements, and
columns give the size of the table:

| Statement | 100 | 1,000 | 10,000 |
|---|---|---|---|
| untraced point select | 0.22 | 0.21 | 0.22 |
| aware point select (autocommit) | 11.4 | 11.2 | 11.3 |
| legacy point select | 15.7 | 17.6 | 17.5 |
| untraced point update (autocommit) | 10.0 | 10.1 | 9.9 |
| aware point update | 21.2 | 21.9 | 21.1 |
| legacy point update | 36.6 | 70.6 | **419.1** |

**Where the cost comes from:**
* **About 11 ms per traced local transaction**, regardless of statement or
  table size. This is the gate: a committed guard insert, then the gate
  transaction's commit, about 5 ms each here (one untraced autocommit update,
  which is one durable commit, costs 10 ms on this machine), plus about 8
  round trips. In a multi-statement local transaction it is paid once.
* **Legacy reads** add the second execution, session synchronization and
  `SHOW WARNINGS`: about 5 ms.
* **Legacy writes** read the full logical content of the footprint tables
  before and after, in both workspaces, so they grow linearly with table
  size: 37 ms at 100 rows, 419 ms at 10,000. This is the PoC's main practical
  limit (TRACE_LIMITATIONS.md).

**Lifecycle (ms):**

| Operation | Time |
|---|---|
| create (trace + 2 workspaces) | 5.9 |
| finalize, nothing to publish | 16–20 |
| publish ~100 / ~1,000 / ~5,000 changed rows | 16 / 28 / 46 |
| cleanup (both workspaces) after 0 / 100 / 1,000 / 5,000 changed rows | 45 / 52 / 66 / 110 |

**Metadata per trace:**
* during the trace: 2 workspace branches;
* after cleanup, kept: 0 branches, 1 trace row, 1 participant row per
  participant, and 0 abort rows on success;
* published: 1 revision of the target containing one new version per changed
  key (the same as an ordinary commit).

Trace rows are never purged (no retention job in the PoC).

## 9. Acceptance criteria (spec §24)

| Criterion | Result |
|---|---|
| Zero observed unsafe acceptances | Met (0 in 15,972 differential traces, all tests) |
| Zero observed isolation violations | Met (shared logical and physical state checked after every case) |
| Zero observed partial publications | Met (observer, crash tests, scenario J) |
| Zero observed shared-data modifications caused by traces | Met |
| Correct global abort after previously committed private writes | Met (scenarios B, G, H; differential traces with committed local transactions before the abort) |
| Correct handling of supported legacy reads and writes | Met for the tested shapes (§5, §6.2) |
| Correct cross-connection read-your-own-writes | Met (aware/aware, legacy after local commit, in tests and differential cases) |
| Correct recovery from tested failures | Met (§6.1) |
| No regressions in existing functionality | Met (§3); 3 pre-existing bugs fixed |
| Meaningful acceptance of compatible legacy workloads | Partially: 85 % of the compatible variant commits (the oracle agrees on every abort), and the demo's compatible workflows commit. Acceptance depends entirely on the target not diverging in what legacy services touch. |

## 10. Verdicts

**Core trace-scoped atomic branching: GO.**

The design reuses the existing branch and revision model and adds no
storage mechanism. Publication is one InnoDB transaction together with the
COMMITTED state. Every test that could observe a partial or misplaced
publication found none:
* crashes at every point;
* an observer during slowed publication;
* 15,972 differential traces;
* scenario J;
* the publication mutants.

The limits:
* a single MySQL backend;
* conflicts detected at branch granularity (any write to the target during
  a trace aborts it).

**Legacy read validation: CONDITIONAL GO.**

Dual execution with metadata, row (multiset or ordered) and warning
comparison never accepted a read that differed: 1,405 oracle-required read
aborts, all caught, and no false positives against the oracle. The
conditions:
1. Legacy services must read data that neither the target branch nor the
   trace's aware participants have changed. Otherwise every read aborts,
   which is correct but unusable.
2. Order-dependent reads (ties, `LIMIT` without a total order) can abort
   spuriously.
3. Validation is against the snapshot taken when the trace started, not the
   live shared environment.

The extra cost is moderate (about 5 ms per statement plus the gate).

**Legacy write validation: CONDITIONAL GO.**

The validation itself is sound. It compares write sets with before- and
after-images keyed by logical primary key, plus errors, warnings, row
counts and generated ids. It caught every required abort (984 in the
differential runs; demo D, E, F; identity-only differences), and the
mutants that weaken it are killed. The conditions:
1. **Footprint capture must be replaced** before real use. Full table reads
   make a point update cost 419 ms at 10,000 rows. Write sets should come
   from the workspace's own versions at the transaction's temporary
   revision, which BranchMySQL already has; I expect a cost proportional to
   the rows written.
2. `AUTO_INCREMENT` is supported only for single-row inserts.
3. Triggers and unqualified stored functions are not handled and must be
   ruled out per schema.

None of these is a correctness blocker, so the legacy-read architecture
does not need to fall back to read-only.

**Concurrency and recovery: GO.**

* The trace lock, crash guards, conditional state transitions and
  idempotent finalization were model-checked: 40,788 states with no
  violation, and every rule shown necessary.
* They were also failure-injected at 12 points and run against concurrent
  finalize/abort races.
* Recovery completes interrupted publications and cleans up.
* A real hole was found and closed during the PoC.

The cost is coarse concurrency inside a trace (one local transaction at a
time) and about 11 ms per local transaction for the durable guard. These are
deliberate trade-offs, documented in TRACE_LIMITATIONS.md.

**Practical incremental microservice migration: CONDITIONAL GO.**

Services need no business-logic changes. Generic trace-context
instrumentation is enough, and the role is proxy configuration, so the same
binary runs as legacy or aware (demonstrated). But scenario L shows that
whether a workflow can run depends on its data flow: a legacy service
following an aware one on the same rows always aborts. The conditions:
1. Workflows must be analysed for that pattern, and services migrated in
   data-flow order.
2. The target branches used with legacy services must not diverge in the
   data those services touch.
3. The legacy write cost above must be fixed.

With these, migration can proceed service by service. Without them, many
real workflows would abort.

## 11. Unresolved risks

* **Empirical evidence only.** A small schema, fixed statement shapes, and at
  most two traces per case. The model abstracts SQL away.
* **Shared MySQL.** The oracle and BranchMySQL run on the same MySQL server,
  so a server behaviour that depends on physical layout could mislead both
  the same way.
* **Not detected:** triggers on branched tables, unqualified stored
  functions, and user variables set before a trace in legacy sessions
  (TRACE_LIMITATIONS.md).
* **Lost commit acknowledgement.** If the proxy dies after a local commit but
  before the client receives OK, the client sees an error while the work stays
  in the trace (the ordinary in-doubt commit of any database).
* **Guard grace window.** A participant stalled for more than 50 ms between
  inserting and locking its guard causes a false-positive abort.
* **No real application workload was run.** The demo is synthetic.
