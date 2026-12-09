# Distributed traces: failure and recovery matrix

For every failure the spec lists: what the protocol does, what readers and
writers see while it lasts, how it recovers, and which test shows it. All
tests are in `test/dist/` (in-process proxies and coordinator over a
fault-injecting network, each database on its own MySQL server) unless
noted; the demo scenarios (`scripts/dist-demo.sh`) repeat the main ones
with real processes and `docker compose stop`/restarts.

Legend: **X** = the trace, **K** = coordinator store, **R** = reserved
revision, *in-doubt* = prepared and not yet decided.

| # | Failure | Protocol behaviour | Readers / writers meanwhile | Recovery | Shown by |
|---|---|---|---|---|---|
| 1 | Participant (proxy) crashes **inside a local transaction**, before prepare | The crash guard (a committed abort request that the dead connection's lock hides) survives; prepare on that database finds it and votes NO | X invisible everywhere; target branch writable | Decision ABORTED; workspaces discarded | `TestDistParticipantCrashBeforePrepare`; differential `crashop` steps |
| 2 | Participant unreachable **during prepare** (no vote) | Prepare retried (`PrepareAttempts`), then the vote stays unknown and the decision is ABORTED; a participant that did prepare learns it when it resolves | X invisible; on a database that did prepare, writes to the target are refused (1213) until it resolves | Resolver loop / recovery resolves ABORTED, `dist_pending` cleared, R stays a hole | `TestDistPrepareAckLost`, `TestDistPartition` (first part), `TestDistCoordinatorCrash/part.prepare.before-commit`, demo G |
| 3 | Participant crashes **after prepare** (resolve/cleanup never arrive) | Decision is taken from the other votes; the crashed participant's YES is durable | Readers on that database see X through the overlay as soon as it is decided (decision read from K); writes to the target refused until it materializes | Restarted proxy: resolver loop reads the decision, materializes, cleans | `TestDistParticipantCrashAfterPrepare`, `TestDistAtomicVisibilityObservers` |
| 4 | Participant crashes **during materialization** | Materialization is one local InnoDB transaction: rolled back entirely | Overlay continues to serve X | Resolve again (idempotent: state still PREPARED) | `TestDistCoordinatorCrash/part.apply.after-first-table` |
| 5 | Coordinator crashes **before freeze commits** | Trace still ACTIVE | Nothing visible | Gateway finalizes again (any coordinator) or the trace expires and recovery aborts it | `TestDistCoordinatorCrash/coord.freeze.before-commit` |
| 6 | Coordinator crashes **after freeze / after prepare, before the decision** | Trace PREPARING; reservations pending | X invisible (decision ⊥); writes to the target refused on prepared databases; reads continue (bounded below R) | Recovery (any coordinator, after `recover-stale`) re-prepares missing votes and decides | `TestDistCoordinatorCrash/coord.after-freeze`, `…/coord.after-prepare`, `…/coord.decide.before-commit` |
| 7 | Coordinator crashes **after the decision** | Decision durable in K | X visible on every database at once (overlay via decision lookup); gateway sees "outcome unknown" and asks `GET /traces/X` | Resolver loops and coordinator recovery materialize and clean | `TestDistCoordinatorCrash/coord.after-decide`, `…/coord.after-resolve`, demo F (real process, `os.Exit` at the point, restart policy) |
| 8 | **Proxy crashes during publication** (materialization) | as 4 | as 4 | as 4 | as 4 |
| 9 | **Database unavailable** | A prepare that cannot reach its database fails → unknown vote → ABORTED. After the decision, materialization waits for the database | Statements on that database fail (they always did); other databases unaffected | When the database returns, the resolver materializes or discards | demo H (`docker compose stop mysql-b` before finalize) |
| 10 | **Network partition** coordinator ↔ participant before prepare | as 2 | as 2 | as 2 | `TestDistPartition` |
| 11 | **Network partition** participant ↔ K after prepare | Trace may commit (other votes + this YES); this participant cannot read the decision | Reads of the target branch on the cut-off database **are refused** (cannot determine visibility, error 1205), writes refused; other branches (e.g. shared `integration`) and other databases work | On heal: decision read, materialized | `TestDistPartition` (second part), bench "partition" |
| 12 | **Lost commit acknowledgement** (prepare YES lost, resolve answer lost) | Prepare and resolve are idempotent; a lost YES is retried or turns into ABORTED; a lost resolve answer leaves the participant APPLIED-unknown in `dparts`, retried by recovery | No effect on visibility (decided by K, not by acks) | Recovery repeats | `TestDistPrepareAckLost`, `TestDistDuplicatedReorderedMessages` |
| 13 | **Duplicated, delayed, reordered messages** | Messages carry only the trace id; every handler reads the state it acts on (K's decision, the sub-trace row under its lock) | No effect | — | `TestDistDuplicatedReorderedMessages` (every message duplicated, the copy 300 ms late) |
| 14a | **Trace materializes between a snapshot read's lookup and its data read** | The read is bounded by the head seen at the lookup | Snapshot read unaffected | — | `TestDistSnapshotReadRace`; model checker mutant `o` |
| 14 | **Proxy caches a stale decision** | Only decided answers are cached for good; an undecided answer is reused only for snapshots `S ≤ W` of that answer, never for latest | A read at a newer snapshot or at latest goes to K | — | `TestDistStaleCache`; model checker mutant (stale cache) |
| 15 | **Coordinator restarts with stale state** / two coordinators race | No coordinator state outside K; the decision is a conditional transition (`state = 'PREPARING'`) in one transaction | One outcome, reported identically to both; a decided `g` never changes | — | `TestDistStaleCoordinator` (stalled coordinator vs. abort; vs. another finalize), `TestDistStaleCoordinatorAfterDecision` (vs. a coordinator that decided and died before resolving), `TestDistConflictingTraces` (4 concurrent finalizations of one trace) |
| 16 | **Coordinator store regressed** (restored backup) or replaced | Participants are bound to K's `cluster_id` and refuse answers with `W < max_g` | Reads needing a decision from the regressed store are refused; enlisting on a database that applied a later decision is refused; committed data stays | Operator: restore K properly (no automatic resolution: correctness first) | `TestDistRegressedStore` (watermark fence), `TestDistForeignStore` (cluster binding, store ahead) |
| 17 | **Concurrent conflicting traces** | First committer wins per (database, branch); a trace whose snapshot excludes a committed trace on a database is refused at its first operation there (doomed) | Loser aborts with a reason naming the winner | — | `TestDistConflictingTraces`; differential variant `conflict` |
| 18 | **Ordinary shared writes during preparation** | Shared `integration` is never a target: unaffected | — | — | `TestDistOrdinaryWrites` (last part), every differential case (shared state check) |
| 19 | **Ordinary branch writes during preparation** | Commit requires the epoch recorded at the first write and no pending reservation; writes refused while a reservation is pending | Error 1213 (retry); after the decision, a retry sees the trace's data | — | `TestDistOrdinaryWrites`; differential `ord` steps |
| 20 | **Interrupted cleanup** | Cleanup only deletes workspaces of resolved sub-traces; idempotent | No effect on readers (workspace no longer read once materialized) | Recovery repeats it | `TestDistCoordinatorCrash/part.cleanup.before-delete` |
| 21 | **Missing / malformed / foreign trace context** | No context: ordinary statement on the session's branch. Inside a traced local transaction: the trace aborts. Malformed: error. Bad token: refused | — | — | `TestDistMissingContext` |
| 22 | **Statement arrives after the trace froze** | Enlistment requires ACTIVE (lock on the trace row); a statement on an already-prepared database is refused and the trace aborts; on a database whose sub-trace is still ACTIVE (its prepare or abort message lost), the participant reads the trace's state in K under the sub-trace lock and refuses unless ACTIVE | Refused (statement); the trace aborts if still undecided | — | `TestDistLateStatement`; differential (case 2896 of the first 12k attempt found the ACTIVE-sub-trace case); mutations `statements-after-prepare`, `no-state-check-at-acquire` |
| 23 | **Trace abandoned** by its gateway | Expiry; recovery aborts ACTIVE traces past `expires_at` | Nothing visible | Recovery | coordinator `Recover` (all tests call it at the end and check no leftovers) |

## Blocking

What blocks, and for how long, when something fails (no failure ever leads
to a partial state; it leads to an error or a wait):

| Situation | Blocked | Not blocked | Bounded by |
|---|---|---|---|
| Trace in-doubt (prepared, coordinator down) | ordinary writes to the target branch on prepared databases | reads (bounded below R), other branches, other databases, shared | coordinator recovery (`recover-stale`) |
| Decision taken, participant cannot reach K | reads and writes of the target branch on that database | everything else | partition duration |
| K unreachable | creating, enlisting, finalizing traces; reads of branches with pending reservations | reads of branches with no pending reservation, all shared traffic, ordinary writes on non-reserved branches | K availability |
| Local transaction of a trace open on a database | other local transactions of the same trace on that database (trace lock) | everything else | `trace-lock-wait` (then the waiting statement fails and the trace aborts) |

## Known gaps

* A coordinator store that regresses is detected only by databases that
  applied a decision newer than its watermark; a database that never did
  cannot tell. A real deployment needs `K` on synchronously replicated
  storage; restoring `K` from a backup requires stopping all participants.
* No automatic resolution of a participant that stays partitioned from K:
  its target branch stays unreadable there (fail closed), by design.
