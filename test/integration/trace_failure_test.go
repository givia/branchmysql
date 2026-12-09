package integration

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

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/trace"
)

// Failure injection and concurrency tests for traces (spec §18). Crashes
// are simulated with hooks: the coordinator stops at a point as if its
// process died (its transaction is rolled back), the proxy drops every
// backend connection of the session.

// armed fires a hook once, at one point.
type armed struct {
	point atomic.Value
	fired atomic.Bool
	delay time.Duration // with delay, the hook only waits (no crash)
}

func (a *armed) arm(point string) { a.fired.Store(false); a.point.Store(point) }
func (a *armed) disarm()          { a.point.Store("") }

func (a *armed) hook(point string) error {
	if p, _ := a.point.Load().(string); p == point && a.fired.CompareAndSwap(false, true) {
		if a.delay > 0 {
			time.Sleep(a.delay)
			return nil
		}
		return trace.ErrCrash
	}
	return nil
}

func installHooks(t *testing.T) *armed {
	a := &armed{}
	a.disarm()
	trace.Hooks = a.hook
	proxy.TestHook = a.hook
	t.Cleanup(func() {
		trace.Hooks = nil
		proxy.TestHook = func(string) error { return nil }
	})
	return a
}

// branchState is everything a test compares on a branch.
func branchState(t *testing.T, db execer) []string {
	return rows(t, db, `SELECT CONCAT('h', hotel_id, ':', name, ':', price) FROM hotels
		UNION ALL SELECT CONCAT('r', room_id, ':', price, ':', available) FROM rooms
		UNION ALL SELECT CONCAT('b', id, ':', guest) FROM bookings ORDER BY 1`)
}

func (te *traceEnv) branch(t *testing.T, name string) *sql.DB {
	mustExec(t, te.integ, "BRANCH CREATE `"+name+"`")
	return te.openAs(t, "app", name)
}

func (te *traceEnv) workspaces(t *testing.T, tr *trace.Trace) string {
	return scalar(t, te.backend, fmt.Sprintf("SELECT COUNT(*) FROM _bm_branches WHERE name LIKE '~t%d.%%'", tr.PK))
}

func (te *traceEnv) get(t *testing.T, tr *trace.Trace) *trace.Trace {
	g, err := te.coord.Get(te.cconn, tr.TraceID)
	if err != nil || g == nil {
		t.Fatalf("get: %v", err)
	}
	return g
}

func (te *traceEnv) head(t *testing.T, branch string) string {
	return scalar(t, te.backend, "SELECT head_revision FROM _bm_branches WHERE name = ?", branch)
}

// work runs one aware and one legacy participant against tr: writes in all
// three tables (bookings and hotels by hotel, rooms by room).
func (te *traceEnv) work(t *testing.T, tr *trace.Trace, hotel, room *sql.DB) {
	c := tctx(tr)
	mustExec(t, hotel, c+"UPDATE hotels SET name = CONCAT(name, '+') WHERE hotel_id = 124")
	mustExec(t, hotel, c+"INSERT INTO bookings (room_id, guest) VALUES (50, 'Eve')")
	mustExec(t, room, c+"UPDATE rooms SET price = price + 1 WHERE room_id = 50")
}

func newCoordConn(t *testing.T, te *traceEnv) *client.Conn {
	cfg := backendDSN(t)
	conn, err := client.Connect(cfg.Addr, cfg.User, cfg.Passwd, te.db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestTraceCoordinatorCrashes(t *testing.T) {
	te := newTraceEnv(t, "bm_trace_crash")
	a := installHooks(t)
	hotel, room := te.openAs(t, "hotel", ""), te.openAs(t, "room", "")

	t.Run("create.before-commit", func(t *testing.T) {
		te.branch(t, "cc0")
		before := scalar(t, te.backend, "SELECT COUNT(*) FROM _bm_branches")
		a.arm("create.before-commit")
		if _, err := te.coord.Create(newCoordConn(t, te), "cc0", "", time.Minute); err == nil {
			t.Fatal("create survived the crash")
		}
		expect(t, []string{scalar(t, te.backend, "SELECT COUNT(*) FROM _bm_branches")}, before)
		expect(t, rows(t, te.backend, "SELECT COUNT(*) FROM _bm_traces t JOIN _bm_branches b ON b.name = 'cc0' AND t.target_branch = b.id"), "0")
	})

	// Every crash point of finalization and cleanup: until COMMITTED is
	// durable the target is unchanged; recovery (and a repeated
	// finalization) completes the trace exactly once.
	for i, point := range []string{"prepare.before-commit", "finalize.after-prepare", "publish.after-first-table", "publish.before-commit", "publish.after-commit", "cleanup.before-delete"} {
		t.Run(point, func(t *testing.T) {
			name := fmt.Sprintf("cc%d", i+1)
			b := te.branch(t, name)
			before, head := branchState(t, b), te.head(t, name)
			tr := te.start(t, name)
			te.work(t, tr, hotel, room)

			a.arm(point)
			conn := newCoordConn(t, te)
			f, err := te.coord.Finalize(conn, tr.TraceID)
			if err == nil {
				err = te.coord.Cleanup(conn, tr.TraceID)
			}
			if !errors.Is(err, trace.ErrCrash) {
				t.Fatalf("finalize/cleanup: %v (%v)", err, f)
			}
			committed := point == "publish.after-commit" || point == "cleanup.before-delete"
			mid := branchState(t, b)
			if committed == (strings.Join(mid, ",") == strings.Join(before, ",")) {
				t.Fatalf("after the crash (committed=%v) the target shows %v", committed, mid)
			}
			if !committed && te.head(t, name) != head {
				t.Fatal("head moved before COMMITTED")
			}
			a.disarm()

			if _, err := te.coord.Recover(newCoordConn(t, te), 0); err != nil {
				t.Fatal(err)
			}
			f = te.finalize(t, tr) // idempotent; finishes an ACTIVE one
			if f.State != trace.Committed {
				t.Fatalf("state %s (%s)", f.State, f.Reason)
			}
			after := branchState(t, b)
			if strings.Join(after, ",") == strings.Join(before, ",") {
				t.Fatal("nothing published")
			}
			if committed {
				expect(t, after, mid...)
			}
			expect(t, []string{te.head(t, name)}, fmt.Sprint(atoi(head)+1))
			expect(t, []string{te.workspaces(t, tr)}, "0")
			// Applied once: one booking, room 50 one euro more.
			expect(t, rows(t, b, "SELECT COUNT(*), (SELECT price FROM rooms WHERE room_id = 50) FROM bookings"), "1|41.00")
		})
	}
}

func atoi(s string) int {
	var n int
	fmt.Sscan(s, &n)
	return n
}

func TestTraceParticipantCrashes(t *testing.T) {
	te := newTraceEnv(t, "bm_trace_pcrash")
	a := installHooks(t)
	ctx := context.Background()
	hotel, room := te.openAs(t, "hotel", ""), te.openAs(t, "room", "")

	// The proxy dies during a legacy participant's local transaction. The
	// client sees a failure and may swallow it; the trace must abort.
	for i, point := range []string{"acquire.after-guard", "acquire.after-lock", "legacy.between-executions", "legacy.before-compare", "legacy.between-commits"} {
		t.Run(point, func(t *testing.T) {
			name := fmt.Sprintf("pc%d", i)
			b := te.branch(t, name)
			before := branchState(t, b)
			tr := te.start(t, name)
			c := tctx(tr)
			mustExec(t, hotel, c+"UPDATE hotels SET name = 'crash' WHERE hotel_id = 124")
			conn, err := room.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			a.arm(point)
			_, err1 := conn.ExecContext(ctx, "BEGIN")
			_, err2 := conn.ExecContext(ctx, c+"UPDATE rooms SET available = 0 WHERE room_id = 50")
			var err3 error
			if err2 == nil {
				_, err3 = conn.ExecContext(ctx, "COMMIT")
			}
			if err1 != nil || (err2 == nil && err3 == nil) {
				t.Fatalf("no failure seen: %v %v %v", err1, err2, err3)
			}
			if !a.fired.Load() {
				t.Fatal("hook did not fire")
			}
			a.disarm()
			// The application swallowed the error and reports success.
			f := te.finalize(t, tr)
			if f.State != trace.Aborted {
				t.Fatalf("state %s", f.State)
			}
			if !strings.Contains(f.Reason, "stopped") {
				t.Errorf("reason %q", f.Reason)
			}
			expect(t, branchState(t, b), before...)
			expect(t, []string{te.workspaces(t, tr)}, "0")
		})
	}

	t.Run("operation arriving during finalization", func(t *testing.T) {
		b := te.branch(t, "pc-late")
		before := branchState(t, b)
		tr := te.start(t, "pc-late")
		c := tctx(tr)
		mustExec(t, hotel, c+"UPDATE hotels SET name = 'late' WHERE hotel_id = 124")
		a.arm("finalize.after-prepare") // the coordinator stops in PREPARING
		if _, err := te.coord.Finalize(newCoordConn(t, te), tr.TraceID); !errors.Is(err, trace.ErrCrash) {
			t.Fatalf("finalize: %v", err)
		}
		a.disarm()
		if _, err := room.ExecContext(ctx, c+"UPDATE rooms SET available = 0 WHERE room_id = 50"); !isAborted(err) {
			t.Fatalf("late operation: %v", err)
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
		expect(t, branchState(t, b), before...)
	})

	t.Run("live participant is not taken for a dead one", func(t *testing.T) {
		b := te.branch(t, "pc-live")
		tr := te.start(t, "pc-live")
		c := tctx(tr)
		conn, err := room.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, c+"UPDATE rooms SET available = 0 WHERE room_id = 50")
		// Its guard exists while it runs; status and recovery ignore it.
		if g := te.get(t, tr); g.Effective() != trace.Active {
			t.Fatalf("effective %s (%s)", g.Effective(), g.AbortPending)
		}
		if _, err := te.coord.Recover(newCoordConn(t, te), 0); err != nil {
			t.Fatal(err)
		}
		mustExec(t, conn, "COMMIT")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, b, "SELECT available FROM rooms WHERE room_id = 50"), "0")
	})

	t.Run("client disconnect inside a local transaction", func(t *testing.T) {
		// Not a crash: the proxy rolls the local transaction back and
		// releases the trace; nothing of it was committed.
		b := te.branch(t, "pc-close")
		tr := te.start(t, "pc-close")
		c := tctx(tr)
		db := te.openAs(t, "room", "")
		conn, _ := db.Conn(ctx)
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, c+"UPDATE rooms SET available = 0 WHERE room_id = 50")
		conn.Close()
		db.Close()
		mustExec(t, hotel, c+"UPDATE hotels SET name = 'closed' WHERE hotel_id = 124")
		f := te.finalize(t, tr)
		if f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, b, "SELECT available FROM rooms WHERE room_id = 50"), "1")
		expect(t, rows(t, b, "SELECT name FROM hotels WHERE hotel_id = 124"), "closed")
	})
}

func TestTraceConcurrency(t *testing.T) {
	te := newTraceEnv(t, "bm_trace_conc")
	ctx := context.Background()
	hotel, room := te.openAs(t, "hotel", ""), te.openAs(t, "room", "")

	t.Run("duplicate finalize", func(t *testing.T) {
		b := te.branch(t, "k1")
		head := te.head(t, "k1")
		tr := te.start(t, "k1")
		te.work(t, tr, hotel, room)
		var wg sync.WaitGroup
		res := make([]*trace.Trace, 4)
		for i := range res {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cc := newCoordConn(t, te)
				defer cc.Close()
				f, err := te.coord.Finalize(cc, tr.TraceID)
				if err != nil {
					t.Error(err)
				}
				res[i] = f
			}()
		}
		wg.Wait()
		for _, f := range res {
			if f == nil || f.State != trace.Committed || f.CommitSeq != res[0].CommitSeq {
				t.Fatalf("results %+v", f)
			}
		}
		expect(t, []string{te.head(t, "k1")}, fmt.Sprint(atoi(head)+1))
		expect(t, rows(t, b, "SELECT COUNT(*) FROM bookings"), "1")
		te.finalize(t, tr)
	})

	t.Run("finalize races abort", func(t *testing.T) {
		for i := 0; i < 12; i++ {
			name := fmt.Sprintf("k2-%d", i)
			b := te.branch(t, name)
			before := branchState(t, b)
			tr := te.start(t, name)
			mustExec(t, hotel, tctx(tr)+"UPDATE hotels SET name = 'race' WHERE hotel_id = 124")
			var fin, ab *trace.Trace
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				var err error
				cc := newCoordConn(t, te)
				defer cc.Close()
				if fin, err = te.coord.Finalize(cc, tr.TraceID); err != nil {
					t.Error(err)
				}
			}()
			go func() {
				defer wg.Done()
				if i%2 == 0 {
					time.Sleep(time.Duration(i) * time.Millisecond)
				}
				var err error
				cc := newCoordConn(t, te)
				defer cc.Close()
				if ab, err = te.coord.Abort(cc, tr.TraceID, "gateway cancelled"); err != nil {
					t.Error(err)
				}
			}()
			wg.Wait()
			final := te.get(t, tr)
			if final.State != trace.Committed && final.State != trace.Aborted {
				t.Fatalf("final %s", final.State)
			}
			// Both callers were told the final outcome.
			if fin.Effective() != final.State || ab.Effective() != final.State {
				t.Fatalf("finalize said %s, abort said %s, final %s", fin.Effective(), ab.Effective(), final.State)
			}
			got := branchState(t, b)
			changed := strings.Join(got, ",") != strings.Join(before, ",")
			if changed != (final.State == trace.Committed) {
				t.Fatalf("%s but target changed=%v", final.State, changed)
			}
			te.finalize(t, tr)
		}
	})

	t.Run("participant still running at finalization", func(t *testing.T) {
		b := te.branch(t, "k3")
		before := branchState(t, b)
		tr := te.start(t, "k3")
		c := tctx(tr)
		conn, err := hotel.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, c+"UPDATE hotels SET name = 'slow' WHERE hotel_id = 124")
		start := time.Now()
		f, err := te.coord.Finalize(newCoordConn(t, te), tr.TraceID)
		if err != nil || f.Effective() != trace.Aborted {
			t.Fatalf("finalize: %v %+v", err, f)
		}
		if time.Since(start) < 2*time.Second {
			t.Fatal("finalize did not wait for the participant")
		}
		// The late commit is not acknowledged.
		_, err = conn.ExecContext(ctx, "COMMIT")
		if !isAborted(err) {
			t.Fatalf("late commit: %v", err)
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
		expect(t, branchState(t, b), before...)
	})

	t.Run("ordinary write to the target during the trace", func(t *testing.T) {
		b := te.branch(t, "k4")
		tr := te.start(t, "k4")
		mustExec(t, hotel, tctx(tr)+"UPDATE hotels SET name = 'trace' WHERE hotel_id = 124")
		mustExec(t, b, "UPDATE hotels SET price = 1 WHERE hotel_id = 123")
		if f := te.finalize(t, tr); f.State != trace.Aborted || !strings.Contains(f.Reason, "advanced") {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, b, "SELECT name, price FROM hotels ORDER BY hotel_id"), "Grand|1.00", "Budget|50.00")
	})

	t.Run("pooled connection does not leak the trace", func(t *testing.T) {
		te.branch(t, "k5")
		pool := te.openAs(t, "hotel", "")
		pool.SetMaxOpenConns(1)
		tr := te.start(t, "k5")
		c := tctx(tr)
		mustExec(t, pool, c+"UPDATE hotels SET name = 'leak?' WHERE hotel_id = 124")
		expect(t, rows(t, pool, c+"SELECT name FROM hotels WHERE hotel_id = 124"), "leak?")
		// Same backend session, no context: the service's own branch.
		expect(t, rows(t, pool, "SELECT name FROM hotels WHERE hotel_id = 124"), "Budget")
		// After an abort on that session too.
		_, err := pool.ExecContext(ctx, c+"CREATE TABLE nope (a INT)")
		if !isAborted(err) {
			t.Fatalf("ddl: %v", err)
		}
		expect(t, rows(t, pool, "SELECT name FROM hotels WHERE hotel_id = 124"), "Budget")
		te.finalize(t, tr)
	})

	t.Run("stale context", func(t *testing.T) {
		b := te.branch(t, "k6")
		tr := te.start(t, "k6")
		c := tctx(tr)
		mustExec(t, hotel, c+"UPDATE hotels SET name = 'done' WHERE hotel_id = 124")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s", f.State)
		}
		_, err := hotel.ExecContext(ctx, c+"UPDATE hotels SET name = 'late' WHERE hotel_id = 124")
		if err == nil || !strings.Contains(err.Error(), "COMMITTED") {
			t.Fatalf("stale context: %v", err)
		}
		expect(t, rows(t, b, "SELECT name FROM hotels WHERE hotel_id = 124"), "done")
	})

	t.Run("swallowed abort", func(t *testing.T) {
		b := te.branch(t, "k7")
		mustExec(t, b, "UPDATE rooms SET price = 999 WHERE room_id = 50")
		before := branchState(t, b)
		tr := te.start(t, "k7")
		c := tctx(tr)
		mustExec(t, hotel, c+"UPDATE hotels SET name = 'swallow' WHERE hotel_id = 124")
		// The legacy service's write diverges; it catches the error and
		// answers 200 anyway.
		_, err := room.ExecContext(ctx, c+"UPDATE rooms SET available = 0 WHERE price > 100")
		if !isAborted(err) {
			t.Fatalf("expected abort: %v", err)
		}
		// Every later operation of the trace fails, whoever runs it.
		if _, err := hotel.ExecContext(ctx, c+"SELECT 1"); err == nil {
			t.Fatal("operation accepted after the abort")
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
		expect(t, branchState(t, b), before...)
	})

	t.Run("expired trace is recovered", func(t *testing.T) {
		te.branch(t, "k8")
		tr, err := te.coord.Create(te.cconn, "k8", "", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		mustExec(t, hotel, tctx(tr)+"UPDATE hotels SET name = 'expired' WHERE hotel_id = 124")
		time.Sleep(1500 * time.Millisecond)
		if _, err := hotel.ExecContext(ctx, tctx(tr)+"SELECT 1"); !isAborted(err) {
			t.Fatalf("operation on an expired trace: %v", err)
		}
		if _, err := te.coord.Recover(newCoordConn(t, te), time.Hour); err != nil {
			t.Fatal(err)
		}
		g := te.get(t, tr)
		if g.State != trace.Aborted {
			t.Fatalf("state %s", g.State)
		}
		expect(t, []string{te.workspaces(t, tr)}, "0")
	})
}

// TestTraceAtomicVisibility watches the target branch while a trace that
// changes three tables publishes (slowed down between tables): every
// observation is all-before or all-after.
func TestTraceAtomicVisibility(t *testing.T) {
	te := newTraceEnv(t, "bm_trace_vis")
	a := installHooks(t)
	a.delay = 300 * time.Millisecond
	hotel, room := te.openAs(t, "hotel", ""), te.openAs(t, "room", "")
	b := te.branch(t, "v")
	tr := te.start(t, "v")
	c := tctx(tr)
	var vals []string
	for i := 0; i < 200; i++ {
		vals = append(vals, fmt.Sprintf("(50, 'g%d')", i))
	}
	mustExec(t, hotel, c+"INSERT INTO bookings (room_id, guest) VALUES "+strings.Join(vals, ","))
	mustExec(t, hotel, c+"UPDATE hotels SET name = 'Obs' WHERE hotel_id = 124")
	mustExec(t, room, c+"UPDATE rooms SET price = 41 WHERE room_id = 50")
	const q = "SELECT (SELECT COUNT(*) FROM bookings), (SELECT name FROM hotels WHERE hotel_id = 124), (SELECT price FROM rooms WHERE room_id = 50)"
	old, nu := "0|Budget|40.00", "200|Obs|41.00"

	done := make(chan struct{})
	seen := map[string]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				got, err := observe(b, w == 0, q)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				seen[got]++
				mu.Unlock()
			}
		}(w)
	}
	time.Sleep(100 * time.Millisecond)
	a.arm("publish.after-first-table")
	f := te.finalize(t, tr)
	time.Sleep(100 * time.Millisecond)
	close(done)
	wg.Wait()
	if f.State != trace.Committed {
		t.Fatalf("state %s (%s)", f.State, f.Reason)
	}
	if !a.fired.Load() {
		t.Fatal("publication was not slowed down")
	}
	for s, n := range seen {
		if s != old && s != nu {
			t.Errorf("observed a partial publication %d times: %s", n, s)
		}
	}
	if seen[old] == 0 || seen[nu] == 0 {
		t.Errorf("observer did not see both states: %v", seen)
	}
	t.Logf("observations: %v", seen)
}

// observe reads the three values in one statement, or (txn) in one local
// transaction of three statements, which reads one snapshot.
func observe(db *sql.DB, txn bool, q string) (string, error) {
	if !txn {
		r, err := tryRows(db, q)
		if err != nil {
			return "", err
		}
		return r[0], nil
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		return "", err
	}
	defer conn.Close()
	var out []string
	for i, s := range []string{"BEGIN", "SELECT COUNT(*) FROM bookings", "SELECT name FROM hotels WHERE hotel_id = 124", "SELECT price FROM rooms WHERE room_id = 50", "COMMIT"} {
		r, err := tryRows(conn, s)
		if err != nil {
			return "", err
		}
		if i == 1 {
			time.Sleep(20 * time.Millisecond)
		}
		out = append(out, r...)
	}
	return strings.Join(out, "|"), nil
}
