package disttest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/givia/branchmysql/internal/dtrace"
)

// crashAt makes dtrace.Hooks fail once at point (a simulated process
// death there); it is removed when the test ends.
func crashAt(t *testing.T, point string) *atomic.Int32 {
	var hits atomic.Int32
	dtrace.Hooks = func(p string) error {
		if p == point && hits.Add(1) == 1 {
			return dtrace.ErrCrash
		}
		return nil
	}
	t.Cleanup(func() { dtrace.Hooks = nil })
	return &hits
}

// setAll writes value v on all three databases in trace tr: hotel 1's
// stars, its price and room 10's booked flag. At every consistent state the
// three values are equal.
func setAll(c *Cluster, tr *Trace, v int) error {
	for _, s := range []struct{ db, q string }{
		{"a", "UPDATE hotels SET stars = %d WHERE hotel_id = 1"},
		{"b", "UPDATE prices SET amount = %d WHERE hotel_id = 1"},
		{"c", "UPDATE rooms SET booked = %d WHERE room_id = 10"},
	} {
		if _, err := c.Pool(s.db, "svc", "").Exec(tr.Ctx() + fmt.Sprintf(s.q, v)); err != nil {
			return fmt.Errorf("%s: %w", s.db, err)
		}
	}
	return nil
}

// values reads the three values on branch at snapshot s (-1: latest).
func values(c *Cluster, branch string, s int64) ([3]int, error) {
	var out [3]int
	for i, s2 := range []struct{ db, q string }{
		{"a", "SELECT stars FROM hotels WHERE hotel_id = 1"},
		{"b", "SELECT amount FROM prices WHERE hotel_id = 1"},
		{"c", "SELECT booked FROM rooms WHERE room_id = 10"},
	} {
		conn, err := c.Pool(s2.db, "app", branch).Conn(context.Background())
		if err != nil {
			return out, err
		}
		if s >= 0 {
			if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("BRANCH SNAPSHOT %d", s)); err != nil {
				conn.Close()
				return out, err
			}
		}
		err = conn.QueryRowContext(context.Background(), s2.q).Scan(&out[i])
		if s >= 0 {
			_, _ = conn.ExecContext(context.Background(), "BRANCH SNAPSHOT LATEST")
		}
		conn.Close()
		if err != nil {
			return out, fmt.Errorf("%s: %w", s2.db, err)
		}
	}
	return out, nil
}

// aligned puts the three values at 0 on feature with one committed trace.
func aligned(t *testing.T, c *Cluster) {
	t.Helper()
	tr, err := c.Begin("feature")
	must(t, err)
	must(t, setAll(c, tr, 0))
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed {
		t.Fatalf("alignment trace %+v", d)
	}
}

func expectValues(t *testing.T, c *Cluster, s int64, want int) {
	t.Helper()
	v, err := values(c, "feature", s)
	must(t, err)
	if v != [3]int{want, want, want} {
		t.Fatalf("values at snapshot %d = %v, want all %d", s, v, want)
	}
}

func decision(t *testing.T, c *Cluster, tr *Trace) *dtrace.Decision {
	t.Helper()
	d, err := c.Coord.Decision(context.Background(), tr.GID)
	must(t, err)
	return d
}

// noWorkspaces checks that every sub-trace is resolved and cleaned and no
// reservation is pending.
func noLeftovers(t *testing.T, c *Cluster) {
	t.Helper()
	for _, db := range DBs {
		r, err := rawDB(Backends()[db], c.Name)
		must(t, err)
		var subs, pend, ws int
		must(t, r.QueryRow("SELECT COUNT(*) FROM _bm_dsub WHERE state IN ('ACTIVE','PREPARED') OR cleaned_at IS NULL").Scan(&subs))
		must(t, r.QueryRow("SELECT COUNT(*) FROM _bm_branches WHERE dist_pending <> 0").Scan(&pend))
		must(t, r.QueryRow("SELECT COUNT(*) FROM _bm_branches WHERE name LIKE '~%'").Scan(&ws))
		r.Close()
		if subs+pend+ws != 0 {
			t.Errorf("%s: %d unresolved/uncleaned sub-traces, %d pending reservations, %d workspaces left", db, subs, pend, ws)
		}
	}
}

// --- participant failures

func TestDistParticipantCrashBeforePrepare(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 1))
	// The participant on b dies inside a local transaction (after taking
	// the trace lock); its client sees an error, the application swallows
	// it.
	crashAt(t, "part.acquire.after-lock")
	if _, err := c.Pool("b", "svc", "").Exec(tr.Ctx() + "UPDATE prices SET amount = 99 WHERE hotel_id = 2"); err == nil {
		t.Fatal("crashed statement succeeded")
	}
	dtrace.Hooks = nil
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Aborted {
		t.Fatalf("decision %+v, want ABORTED (dead participant)", d)
	}
	expectValues(t, c, -1, 0)
	must(t, c.Recover())
	noLeftovers(t, c)
}

func TestDistParticipantCrashAfterPrepare(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 1))
	// c prepares, then its proxy is unreachable for the rest of the
	// finalization: resolve and cleanup never arrive.
	c.Net.Add(&dtrace.Rule{To: "c", Method: "resolve", DropRequest: true})
	c.Net.Add(&dtrace.Rule{To: "c", Method: "cleanup", DropRequest: true})
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed {
		t.Fatalf("decision %+v", d)
	}
	s, _ := c.Proxies["c"].Participant().Sub(tr.GID)
	if s.State != dtrace.SubPrepared {
		t.Fatalf("c sub-trace %s, want PREPARED (not resolved yet)", s.State)
	}
	// Committed but not materialized on c: readers see it through the
	// decision (overlay), at latest and at the commit's snapshot.
	expectValues(t, c, -1, 1)
	expectValues(t, c, d.G, 1)
	expectValues(t, c, d.G-1, 0)
	// The proxy of c restarts (new process, empty caches) and its resolver
	// materializes the trace.
	c.Net.Clear()
	must(t, c.StartProxy("c"))
	n, err := c.Proxies["c"].Participant().ResolveAll(context.Background())
	must(t, err)
	if n != 1 {
		t.Fatalf("resolver resolved %d", n)
	}
	expectValues(t, c, -1, 1)
	expectValues(t, c, d.G-1, 0)
	must(t, c.Recover())
	noLeftovers(t, c)
}

func TestDistPrepareAckLost(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 1))
	// b's YES is lost once: the retry gets the same vote (prepare is
	// idempotent).
	c.Net.Add(&dtrace.Rule{To: "b", Method: "prepare", DropResponse: true, Count: 1})
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed {
		t.Fatalf("decision %+v", d)
	}
	expectValues(t, c, -1, 1)

	// b's answers are all lost: the coordinator gives up and aborts; b,
	// which did prepare, discards on resolution.
	tr2, _ := c.Begin("feature")
	must(t, setAll(c, tr2, 2))
	c.Net.Add(&dtrace.Rule{To: "b", Method: "prepare", DropResponse: true})
	d2, err := c.Finalize(tr2)
	must(t, err)
	if d2.State != dtrace.Aborted {
		t.Fatalf("decision %+v, want ABORTED", d2)
	}
	c.Net.Clear()
	expectValues(t, c, -1, 1)
	must(t, c.Recover())
	noLeftovers(t, c)
	expectValues(t, c, -1, 1)
}

// --- coordinator failures

func TestDistCoordinatorCrash(t *testing.T) {
	for _, tc := range []struct {
		point string
		want  string // decision after recovery
	}{
		{"coord.freeze.before-commit", dtrace.Committed},   // still ACTIVE: finalize again
		{"coord.after-freeze", dtrace.Committed},           // PREPARING: recovery prepares and decides
		{"coord.after-prepare", dtrace.Committed},          // votes recorded, no decision
		{"coord.decide.before-commit", dtrace.Committed},   // decision rolled back
		{"coord.after-decide", dtrace.Committed},           // decided, nobody told
		{"coord.after-resolve", dtrace.Committed},          // some participants resolved
		{"part.apply.after-first-table", dtrace.Committed}, // proxy dies during materialization
		{"part.prepare.before-commit", dtrace.Aborted},     // participant dies while preparing (no vote)
		{"part.cleanup.before-delete", dtrace.Committed},   // cleanup interrupted
	} {
		t.Run(tc.point, func(t *testing.T) {
			c := newCluster(t)
			aligned(t, c)
			tr, _ := c.Begin("feature")
			must(t, setAll(c, tr, 1))
			crashAt(t, tc.point)
			c.Coord.PrepareAttempts = 1
			_, _ = c.Finalize(tr) // may fail at the crash
			dtrace.Hooks = nil
			// Whatever happened, no reader sees a partial state.
			v, err := values(c, "feature", -1)
			must(t, err)
			if v != [3]int{0, 0, 0} && v != [3]int{1, 1, 1} {
				t.Fatalf("partial state after crash: %v", v)
			}
			// The coordinator restarts (new process) and recovers; an
			// ACTIVE trace is finalized again by its gateway.
			must(t, c.StartCoordinator())
			if decision(t, c, tr).State == dtrace.Active {
				_, err := c.Finalize(tr)
				must(t, err)
			}
			must(t, c.Recover())
			must(t, c.Recover())
			d := decision(t, c, tr)
			if d.State != tc.want {
				t.Fatalf("decision after recovery %+v, want %s", d, tc.want)
			}
			if d.State == dtrace.Committed {
				expectValues(t, c, -1, 1)
				expectValues(t, c, d.G, 1)
				expectValues(t, c, d.G-1, 0)
			} else {
				expectValues(t, c, -1, 0)
			}
			noLeftovers(t, c)
			// Exactly once: one revision per database carries the trace.
			for _, db := range DBs {
				r, _ := rawDB(Backends()[db], c.Name)
				var n int
				must(t, r.QueryRow("SELECT COUNT(*) FROM _bm_dsub WHERE gid = ? AND state = 'COMMITTED'", tr.GID).Scan(&n))
				r.Close()
				if want := map[bool]int{true: 1, false: 0}[d.State == dtrace.Committed]; n != want {
					t.Errorf("%s: %d committed sub-traces", db, n)
				}
			}
		})
	}
}

// A coordinator process that stalls between prepare and decision while
// another one aborts the trace (stale coordinator): its decision is refused
// by the store, whichever comes first wins, and both report the same.
func TestDistStaleCoordinator(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	for _, abortFirst := range []bool{true, false} {
		tr, _ := c.Begin("feature")
		must(t, setAll(c, tr, 5))
		stall := make(chan struct{})
		reached := make(chan struct{})
		var once sync.Once
		c.Coord.Hook = func(p string) error {
			if p == "coord.after-prepare" {
				once.Do(func() { close(reached); <-stall })
			}
			return nil
		}
		other, err := dtrace.NewCoordinator(CoordAddr(), user, pass, c.Name+"_coord")
		must(t, err)
		for _, db := range DBs {
			other.SetParticipant(db, c.Proxies[db].Participant())
		}
		var d1 *dtrace.Decision
		done := make(chan struct{})
		go func() { d1, _ = c.Finalize(tr); close(done) }()
		<-reached
		var d2 *dtrace.Decision
		if abortFirst {
			d2, err = other.Abort(context.Background(), tr.GID, "second coordinator gave up")
		} else {
			d2, err = other.Finalize(context.Background(), tr.GID) // recovery by another process
		}
		must(t, err)
		close(stall)
		<-done
		c.Coord.Hook = nil
		other.Close()
		final := decision(t, c, tr)
		if d1 == nil || d1.State != final.State || d2.State != final.State {
			t.Fatalf("stalled=%+v other=%+v final=%+v", d1, d2, final)
		}
		want := dtrace.Aborted
		if !abortFirst {
			want = dtrace.Committed
		}
		if final.State != want {
			t.Fatalf("final %s, want %s", final.State, want)
		}
		must(t, c.Recover())
	}
	expectValues(t, c, -1, 5)
	noLeftovers(t, c)
}

// The coordinator store is restored from an old backup (it "forgets"
// decisions): participants that applied a later decision refuse it.
func TestDistRegressedStore(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	r, err := rawDB(CoordAddr(), "")
	must(t, err)
	defer r.Close()
	bk := c.Name + "_bk"
	for _, s := range []string{"DROP DATABASE IF EXISTS " + bk, "CREATE DATABASE " + bk} {
		_, err := r.Exec(s)
		must(t, err)
	}
	for _, tb := range []string{"dtraces", "dparts", "daborts", "dseq", "dmeta", "dbranches"} {
		_, err := r.Exec(fmt.Sprintf("CREATE TABLE %s.%s AS SELECT * FROM %s_coord.%s", bk, tb, c.Name, tb))
		must(t, err)
	}
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 7))
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed {
		t.Fatal(d)
	}
	// Restore the backup over the store, restart the coordinator, and start
	// a trace whose pending reservation forces a decision lookup.
	for _, tb := range []string{"dtraces", "dparts", "daborts", "dseq", "dmeta", "dbranches"} {
		for _, s := range []string{fmt.Sprintf("DELETE FROM %s_coord.%s", c.Name, tb), fmt.Sprintf("INSERT INTO %s_coord.%s SELECT * FROM %s.%s", c.Name, tb, bk, tb)} {
			_, err := r.Exec(s)
			must(t, err)
		}
	}
	must(t, c.StartCoordinator())
	for _, db := range DBs {
		c.Proxies[db].Participant().Forget()
	}
	tr2, err := c.Begin("feature")
	must(t, err)
	if tr2.S0 >= d.G {
		t.Fatalf("store not regressed: S0 %d", tr2.S0)
	}
	// Enlisting on a database that applied g=d.G is refused.
	if _, err := c.Pool("a", "svc", "").Exec(tr2.Ctx() + "UPDATE hotels SET stars = 8"); err == nil || !strings.Contains(err.Error(), "back in time") {
		t.Fatalf("regressed store accepted: %v", err)
	}
	// The committed data stays (nothing is rolled back).
	expectValues(t, c, -1, 7)
}

// --- network

func TestDistPartition(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	// b is cut off before prepare: abort.
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 1))
	c.Net.Partition("coord", "b")
	c.Coord.PrepareAttempts = 2
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Aborted {
		t.Fatalf("%+v", d)
	}
	c.Net.Heal()
	must(t, c.Recover())
	expectValues(t, c, -1, 0)

	// c is cut off from the coordinator after preparing: the trace
	// commits; c's proxy cannot read the decision, so reads of feature on
	// c fail (closed) and writes are refused; other databases and shared
	// integration keep working.
	tr2, _ := c.Begin("feature")
	must(t, setAll(c, tr2, 2))
	c.Net.Add(&dtrace.Rule{To: "c", Method: "resolve", DropRequest: true})
	c.Net.Add(&dtrace.Rule{To: "c", Method: "cleanup", DropRequest: true})
	start := time.Now()
	d2, err := c.Finalize(tr2)
	must(t, err)
	if d2.State != dtrace.Committed {
		t.Fatalf("%+v", d2)
	}
	c.Net.Clear()
	c.Net.Partition("c", "coord")
	c.Proxies["c"].Participant().Forget()
	var booked int
	if err := c.Pool("c", "app", "feature").QueryRow("SELECT booked FROM rooms WHERE room_id = 10").Scan(&booked); err == nil {
		t.Fatalf("read of an undeterminable state succeeded (%d)", booked)
	}
	if _, err := c.Pool("c", "app", "feature").Exec("UPDATE rooms SET booked = 9 WHERE room_id = 11"); err == nil {
		t.Fatal("write to a reserved branch succeeded")
	}
	var stars int
	must(t, c.Pool("a", "app", "feature").QueryRow("SELECT stars FROM hotels WHERE hotel_id = 1").Scan(&stars))
	if stars != 2 {
		t.Fatalf("a: %d", stars)
	}
	if _, err := c.Pool("c", "app", "").Exec("UPDATE rooms SET booked = 3 WHERE room_id = 30"); err != nil {
		t.Fatalf("shared integration blocked: %v", err)
	}
	t.Logf("blocked window started %v after finalization began", time.Since(start))
	c.Net.Heal()
	expectValues(t, c, -1, 2) // reads resume through the decision
	must(t, c.Recover())
	noLeftovers(t, c)
}

// Duplicated, delayed and reordered messages: every call is delivered
// twice, the copy 300 ms later (after later calls of the protocol).
func TestDistDuplicatedReorderedMessages(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	c.Net.Add(&dtrace.Rule{Duplicate: true, Late: 300 * time.Millisecond})
	for i := 1; i <= 3; i++ {
		tr, _ := c.Begin("feature")
		must(t, setAll(c, tr, i))
		if i == 2 {
			_, _ = c.Coord.Abort(context.Background(), tr.GID, "gateway")
		}
		d, err := c.Finalize(tr)
		must(t, err)
		want := map[bool]string{true: dtrace.Aborted, false: dtrace.Committed}[i == 2]
		if d.State != want {
			t.Fatalf("trace %d: %+v", i, d)
		}
	}
	c.Net.Wait()
	c.Net.Clear()
	must(t, c.Recover())
	expectValues(t, c, -1, 3)
	noLeftovers(t, c)
}

// --- caches

// An undecided answer cached for snapshot S must not answer a later
// snapshot: after the decision, a read at a newer snapshot sees the trace.
func TestDistStaleCache(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 4))
	// Freeze and prepare by hand, no decision yet.
	stall := make(chan struct{})
	reached := make(chan struct{})
	var once sync.Once
	c.Coord.Hook = func(p string) error {
		if p == "coord.after-prepare" {
			once.Do(func() { close(reached); <-stall })
		}
		return nil
	}
	defer func() { c.Coord.Hook = nil }()
	done := make(chan *dtrace.Decision)
	go func() { d, _ := c.Finalize(tr); done <- d }()
	<-reached
	s := c.Snapshot()
	expectValues(t, c, s, 0)  // undecided at s: cached for S <= s
	expectValues(t, c, -1, 0) // latest: undecided
	close(stall)
	d := <-done
	if d.State != dtrace.Committed {
		t.Fatal(d)
	}
	// Re-prepare is impossible; c has not materialized yet if we block it —
	// the read below must go through the decision, not the stale cache.
	expectValues(t, c, s, 0)
	expectValues(t, c, d.G, 4)
	expectValues(t, c, -1, 4)
}

// --- concurrency

func TestDistConflictingTraces(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	// Overlap on b only: the first to finalize wins.
	t1, _ := c.Begin("feature")
	t2, _ := c.Begin("feature")
	exec(t, c, "a", "svc", "", t1.Ctx()+"UPDATE hotels SET name = 'T1' WHERE hotel_id = 2")
	exec(t, c, "b", "svc", "", t1.Ctx()+"UPDATE prices SET amount = 1 WHERE hotel_id = 2")
	exec(t, c, "b", "svc", "", t2.Ctx()+"UPDATE prices SET amount = 2 WHERE hotel_id = 3")
	exec(t, c, "c", "svc", "", t2.Ctx()+"UPDATE rooms SET number = 999 WHERE room_id = 30")
	d1, err := c.Finalize(t1)
	must(t, err)
	d2, err := c.Finalize(t2)
	must(t, err)
	if d1.State != dtrace.Committed || d2.State != dtrace.Aborted {
		t.Fatalf("t1 %s t2 %s", d1.State, d2.State)
	}
	if got := dump(t, c, "rooms", "feature"); strings.Contains(got, "999") {
		t.Fatalf("aborted trace visible: %s", got)
	}
	// Disjoint databases: both commit.
	t3, _ := c.Begin("feature")
	t4, _ := c.Begin("feature")
	exec(t, c, "a", "svc", "", t3.Ctx()+"UPDATE hotels SET name = 'T3' WHERE hotel_id = 3")
	exec(t, c, "c", "svc", "", t4.Ctx()+"UPDATE rooms SET number = 998 WHERE room_id = 30")
	d3, _ := c.Finalize(t3)
	d4, _ := c.Finalize(t4)
	if d3.State != dtrace.Committed || d4.State != dtrace.Committed {
		t.Fatalf("t3 %s t4 %s", d3.State, d4.State)
	}
	// A trace started before t3 committed cannot touch a afterwards
	// (doomed: its snapshot excludes t3).
	t5, _ := c.Begin("feature")
	t6, _ := c.Begin("feature")
	exec(t, c, "a", "svc", "", t6.Ctx()+"UPDATE hotels SET stars = 2 WHERE hotel_id = 2")
	d6, _ := c.Finalize(t6)
	if d6.State != dtrace.Committed {
		t.Fatal(d6)
	}
	if _, err := c.Pool("a", "svc", "").Exec(t5.Ctx() + "SELECT * FROM hotels"); err == nil {
		t.Fatal("doomed trace enlisted")
	}
	if d5, _ := c.Finalize(t5); d5.State != dtrace.Aborted {
		t.Fatal(d5)
	}
	// 4 concurrent finalizations of one trace: one outcome, one sequence.
	t7, _ := c.Begin("feature")
	must(t, setAll(c, t7, 9))
	var wg sync.WaitGroup
	ds := make([]*dtrace.Decision, 4)
	for i := range ds {
		wg.Add(1)
		go func(i int) { defer wg.Done(); ds[i], _ = c.Finalize(t7) }(i)
	}
	wg.Wait()
	for _, d := range ds {
		if d == nil || d.State != dtrace.Committed || d.G != ds[0].G {
			t.Fatalf("concurrent finalizations disagree: %+v", ds)
		}
	}
	must(t, c.Recover())
	noLeftovers(t, c)
}

// Ordinary writes to the target during and around preparation.
func TestDistOrdinaryWrites(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	feat := func(db string) *sql.DB { return c.Pool(db, "app", "feature") }

	// 1. Ordinary commit on b before the trace prepares: the trace aborts.
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 1))
	exec(t, c, "b", "app", "feature", "UPDATE prices SET amount = 77 WHERE hotel_id = 3")
	d, _ := c.Finalize(tr)
	if d.State != dtrace.Aborted {
		t.Fatalf("%+v", d)
	}

	// 2. An ordinary transaction that wrote before the reservation cannot
	// commit after it (whatever the decision): no lost update.
	tr, _ = c.Begin("feature")
	must(t, setAll(c, tr, 2))
	tx, err := feat("b").Begin()
	must(t, err)
	_, err = tx.Exec("UPDATE prices SET amount = amount + 1000 WHERE hotel_id = 1")
	must(t, err)
	// The open ordinary transaction holds the branch row lock only at
	// commit; prepare goes ahead.
	d, err = c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed {
		t.Fatalf("%+v", d)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("ordinary commit over a distributed commit accepted (lost update)")
	}
	expectValues(t, c, -1, 2)

	// 3. While a reservation is pending, ordinary writes are refused; reads
	// work.
	tr, _ = c.Begin("feature")
	must(t, setAll(c, tr, 3))
	stall := make(chan struct{})
	reached := make(chan struct{})
	var once sync.Once
	c.Coord.Hook = func(p string) error {
		if p == "coord.after-prepare" {
			once.Do(func() { close(reached); <-stall })
		}
		return nil
	}
	defer func() { c.Coord.Hook = nil }()
	done := make(chan struct{})
	go func() { _, _ = c.Finalize(tr); close(done) }()
	<-reached
	_, err = feat("a").Exec("UPDATE hotels SET name = 'X' WHERE hotel_id = 3")
	var me interface{ Error() string }
	if err == nil || !errors.As(err, &me) || !strings.Contains(err.Error(), "in-doubt") {
		t.Fatalf("write during preparation: %v", err)
	}
	expectValues(t, c, -1, 2)
	// Ordinary writes to shared integration are unaffected.
	exec(t, c, "a", "app", "", "UPDATE hotels SET name = 'Shared' WHERE hotel_id = 3")
	close(stall)
	<-done
	expectValues(t, c, -1, 3)
	// After the decision, ordinary writes see the trace's data (no lost
	// update) and commit.
	exec(t, c, "b", "app", "feature", "UPDATE prices SET amount = amount + 10 WHERE hotel_id = 1")
	var amount int
	must(t, feat("b").QueryRow("SELECT amount FROM prices WHERE hotel_id = 1").Scan(&amount))
	if amount != 13 {
		t.Fatalf("amount %d, want 13", amount)
	}
	must(t, c.Recover())
	noLeftovers(t, c)
}

// --- trace context

func TestDistMissingContext(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 1))
	conn, err := c.Pool("b", "svc", "").Conn(context.Background())
	must(t, err)
	_, err = conn.ExecContext(context.Background(), tr.Ctx()+"BEGIN")
	must(t, err)
	_, err = conn.ExecContext(context.Background(), tr.Ctx()+"UPDATE prices SET amount = 5 WHERE hotel_id = 2")
	must(t, err)
	// A statement without context inside the traced local transaction.
	if _, err := conn.ExecContext(context.Background(), "UPDATE prices SET amount = 6 WHERE hotel_id = 3"); err == nil {
		t.Fatal("statement without context accepted inside a traced transaction")
	}
	conn.Close()
	d, _ := c.Finalize(tr)
	if d.State != dtrace.Aborted {
		t.Fatalf("%+v", d)
	}
	// Malformed context: error, never treated as no context.
	if _, err := c.Pool("a", "svc", "").Exec("/*traceparent='00-zz-1-01',tracestate='bm%3Dx'*/ SELECT 1"); err == nil {
		t.Fatal("malformed context accepted")
	}
	// Untraced statements of a service user run ordinarily on its branch.
	exec(t, c, "a", "svc", "", "SELECT * FROM hotels")
	// Bad token.
	bad := &Trace{GID: tr.GID, Token: strings.Repeat("0", 64)}
	tr2, _ := c.Begin("feature")
	bad.GID = tr2.GID
	if _, err := c.Pool("a", "svc", "").Exec(bad.Ctx() + "SELECT * FROM hotels"); err == nil {
		t.Fatal("bad token accepted")
	}
	expectValues(t, c, -1, 0)
}

// --- atomic visibility under concurrency

// Observers read the three databases at one global snapshot while traces
// commit with slowed, staggered materialization. Every observation must be
// all-equal (no trace partially visible) and snapshots must be monotonic.
func TestDistAtomicVisibilityObservers(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	// Materialization reaches c late, b later still, and some resolutions
	// are lost (left to the resolvers): readers must use decisions.
	c.Net.Add(&dtrace.Rule{To: "c", Method: "resolve", Delay: 150 * time.Millisecond})
	c.Net.Add(&dtrace.Rule{To: "b", Method: "resolve", DropRequest: true, Prob: 0.5})
	stop := make(chan struct{})
	var obs, bad atomic.Int64
	var mu sync.Mutex
	var failures []string
	var wg sync.WaitGroup
	for o := 0; o < 3; o++ {
		wg.Add(1)
		go func(o int) {
			defer wg.Done()
			last := -1
			for {
				select {
				case <-stop:
					return
				default:
				}
				s := int64(-1)
				if o > 0 {
					s = c.Snapshot()
				}
				v, err := values(c, "feature", s)
				if err != nil {
					continue
				}
				obs.Add(1)
				// Observer 0 reads latest state a, then b, then c: not one
				// snapshot, but a decided commit is visible everywhere
				// from then on, so later reads never show less.
				// Snapshot observers must see all-or-nothing, monotonically.
				partial := v[0] > v[1] || v[1] > v[2]
				if o > 0 {
					partial = v[0] != v[1] || v[1] != v[2] || v[0] < last
				}
				if partial {
					bad.Add(1)
					mu.Lock()
					failures = append(failures, fmt.Sprintf("observer %d at %d: %v (last %d)", o, s, v, last))
					mu.Unlock()
				}
				if o > 0 {
					last = v[0]
				}
			}
		}(o)
	}
	for i := 1; i <= 15; i++ {
		tr, _ := c.Begin("feature")
		must(t, setAll(c, tr, i))
		d, err := c.Finalize(tr)
		must(t, err)
		if d.State != dtrace.Committed {
			t.Fatalf("trace %d %+v", i, d)
		}
		// Resolve b's leftovers now and then (its resolver).
		if i%4 == 0 {
			_, _ = c.Proxies["b"].Participant().ResolveAll(context.Background())
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%d observations, %d inconsistent", obs.Load(), bad.Load())
	if bad.Load() > 0 {
		t.Fatalf("partial visibility: %v", failures[:min(5, len(failures))])
	}
	c.Net.Clear()
	must(t, c.Recover())
	expectValues(t, c, -1, 15)
	noLeftovers(t, c)
}

// A coordinator stalls before its decision while another one decides the
// trace and dies before resolving it (the participants' rows in K are still
// PREPARED). The stalled coordinator must not decide again: the commit
// sequence number g, already reported, is final (mutation
// decision-not-final).
func TestDistStaleCoordinatorAfterDecision(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 6))
	stall, reached := make(chan struct{}), make(chan struct{})
	var once sync.Once
	c.Coord.Hook = func(p string) error {
		if p == "coord.after-prepare" {
			once.Do(func() { close(reached); <-stall })
		}
		return nil
	}
	other, err := dtrace.NewCoordinator(CoordAddr(), user, pass, c.Name+"_coord")
	must(t, err)
	for _, db := range DBs {
		other.SetParticipant(db, c.Proxies[db].Participant())
	}
	other.Hook = func(p string) error {
		if p == "coord.after-decide" {
			return dtrace.ErrCrash
		}
		return nil
	}
	var d1 *dtrace.Decision
	var err1 error
	done := make(chan struct{})
	go func() { d1, err1 = c.Finalize(tr); close(done) }()
	<-reached
	if _, err := other.Finalize(context.Background(), tr.GID); !errors.Is(err, dtrace.ErrCrash) {
		t.Fatalf("other coordinator: %v", err)
	}
	other.Close()
	first := decision(t, c, tr)
	if first.State != dtrace.Committed {
		t.Fatalf("first decision %+v", first)
	}
	close(stall)
	<-done
	c.Coord.Hook = nil
	must(t, err1)
	final := decision(t, c, tr)
	if d1.State != dtrace.Committed || d1.G != first.G || final.G != first.G {
		t.Fatalf("decision changed: first=%+v stalled=%+v final=%+v", first, d1, final)
	}
	must(t, c.Recover())
	expectValues(t, c, -1, 6)
	expectValues(t, c, first.G, 6)
	expectValues(t, c, first.G-1, 0)
	noLeftovers(t, c)
}

// The coordinator store is replaced by the store of another cluster that
// is further ahead (its watermark passes every max_g): only the cluster
// binding tells the participants (mutation no-cluster-binding).
func TestDistForeignStore(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	r, err := rawDB(CoordAddr(), c.Name+"_coord")
	must(t, err)
	defer r.Close()
	for _, s := range []string{
		"UPDATE dmeta SET cluster_id = 'ffffffffffffffffffffffffffffffff' WHERE id = 1",
		"UPDATE dseq SET w = w + 1000 WHERE id = 1",
	} {
		_, err := r.Exec(s)
		must(t, err)
	}
	must(t, c.StartCoordinator())
	for _, db := range DBs {
		c.Proxies[db].Participant().Forget()
	}
	tr, err := c.Begin("feature")
	must(t, err)
	for _, db := range DBs {
		q := map[string]string{"a": "UPDATE hotels SET stars = 8", "b": "UPDATE prices SET amount = 8", "c": "UPDATE rooms SET booked = 8"}[db]
		if _, err := c.Pool(db, "svc", "").Exec(tr.Ctx() + q); err == nil || !strings.Contains(err.Error(), "bound to") {
			t.Fatalf("%s: foreign store accepted: %v", db, err)
		}
	}
	expectValues(t, c, -1, 0)
}

// A snapshot read looks up the branch, then a trace with g > S prepares,
// commits and materializes on that database, then the read runs: it must
// not see the trace (mutation snapshot-read-unbounded-by-head; the race the
// model checker found, DIST_PROTOCOL.md §4.4).
func TestDistSnapshotReadRace(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	tr, err := c.Begin("feature")
	must(t, err)
	s := tr.S0
	must(t, setAll(c, tr, 9))
	conn, err := c.Pool("a", "app", "feature").Conn(context.Background())
	must(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(context.Background(), fmt.Sprintf("BRANCH SNAPSHOT %d", s))
	must(t, err)
	pa := c.Proxies["a"].Participant()
	stall, reached := make(chan struct{}), make(chan struct{})
	var once sync.Once
	pa.Hook = func(p string) error {
		if p == "part.view.after-lookup" {
			once.Do(func() { close(reached); <-stall })
		}
		return nil
	}
	defer func() { pa.Hook = nil }()
	var got int
	var rerr error
	done := make(chan struct{})
	go func() {
		rerr = conn.QueryRowContext(context.Background(), "SELECT stars FROM hotels WHERE hotel_id = 1").Scan(&got)
		close(done)
	}()
	<-reached
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed || d.G <= s {
		t.Fatalf("%+v (snapshot %d)", d, s)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		si, err := pa.Sub(tr.GID)
		must(t, err)
		if si == nil || si.State == dtrace.SubCommitted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not materialized on a: %+v", si)
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(stall)
	<-done
	must(t, rerr)
	if got != 0 {
		t.Fatalf("snapshot %d read %d: saw trace with g=%d", s, got, d.G)
	}
	_, _ = conn.ExecContext(context.Background(), "BRANCH SNAPSHOT LATEST")
	expectValues(t, c, s, 0)
	expectValues(t, c, -1, 9)
}

// A statement of a trace reaches a database after the trace was decided
// there without its knowledge (the prepare and resolve messages to it were
// lost; its sub-trace is still ACTIVE): it is refused (failure matrix row
// 22; mutation no-state-check-at-acquire).
func TestDistLateStatement(t *testing.T) {
	c := newCluster(t)
	aligned(t, c)
	for _, gatewayAbort := range []bool{true, false} {
		tr, _ := c.Begin("feature")
		must(t, setAll(c, tr, 4))
		c.Net.Add(&dtrace.Rule{To: "b", Method: "prepare", DropRequest: true})
		c.Net.Add(&dtrace.Rule{To: "b", Method: "resolve", DropRequest: true})
		attempts := c.Coord.PrepareAttempts
		c.Coord.PrepareAttempts = 1
		var d *dtrace.Decision
		var err error
		if gatewayAbort {
			d, err = c.Coord.Abort(context.Background(), tr.GID, "gateway gave up")
		} else {
			d, err = c.Finalize(tr)
		}
		must(t, err)
		if d.State != dtrace.Aborted {
			t.Fatalf("%+v", d)
		}
		si, err := c.Proxies["b"].Participant().Sub(tr.GID)
		must(t, err)
		if si == nil || si.State != dtrace.SubActive {
			t.Fatalf("sub-trace on b: %+v (the test needs it unresolved)", si)
		}
		if _, err := c.Pool("b", "svc", "").Exec(tr.Ctx() + "SELECT amount FROM prices WHERE hotel_id = 1"); err == nil || !strings.Contains(err.Error(), "ABORTED") {
			t.Fatalf("late statement after %s: %v", d.State, err)
		}
		c.Net.Clear()
		c.Coord.PrepareAttempts = attempts
		must(t, c.Recover())
	}
	expectValues(t, c, -1, 0)
	noLeftovers(t, c)
}
