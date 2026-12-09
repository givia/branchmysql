package disttest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/givia/branchmysql/internal/dtrace"
)

// TestDistBench measures the distributed protocol's costs (DIST_BENCH=1;
// DIST_REPORT=file writes the JSON). Proxies and the coordinator run in
// process; every database is a separate MySQL server.
func TestDistBench(t *testing.T) {
	if os.Getenv("DIST_BENCH") == "" {
		t.Skip("DIST_BENCH not set")
	}
	c := newCluster(t)
	aligned(t, c)
	ctx := context.Background()
	out := map[string]any{}
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	stats := func(ds []time.Duration) map[string]float64 {
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		return map[string]float64{"p50": ms(ds[len(ds)/2]), "p90": ms(ds[len(ds)*9/10]), "max": ms(ds[len(ds)-1]), "n": float64(len(ds))}
	}
	timeit := func(n int, f func(i int)) map[string]float64 {
		var ds []time.Duration
		for i := 0; i < n; i++ {
			t0 := time.Now()
			f(i)
			ds = append(ds, time.Since(t0))
		}
		return stats(ds)
	}
	exec := func(db, usr, branch, q string) {
		if _, err := c.Pool(db, usr, branch).Exec(q); err != nil {
			t.Fatalf("%s: %s: %v", db, q, err)
		}
	}
	read := func(db, branch, q string) {
		var x int
		if err := c.Pool(db, "app", branch).QueryRow(q).Scan(&x); err != nil {
			t.Fatalf("%s: %s: %v", db, q, err)
		}
	}
	const sel = "SELECT stars FROM hotels WHERE hotel_id = 1"

	// --- Statements -------------------------------------------------------
	st := map[string]any{}
	st["point select, root branch (no visibility lookup)"] = timeit(200, func(int) { read("a", "", sel) })
	st["point select, feature branch (visibility lookup)"] = timeit(200, func(int) { read("a", "feature", sel) })
	snap := c.Snapshot()
	st["point select, feature at a global snapshot"] = timeit(200, func(int) {
		conn, _ := c.Pool("a", "app", "feature").Conn(ctx)
		_, _ = conn.ExecContext(ctx, fmt.Sprintf("BRANCH SNAPSHOT %d", snap))
		var x int
		if err := conn.QueryRowContext(ctx, sel).Scan(&x); err != nil {
			t.Fatal(err)
		}
		_, _ = conn.ExecContext(ctx, "BRANCH SNAPSHOT LATEST")
		conn.Close()
	})
	st["ordinary point update, feature (epoch check)"] = timeit(100, func(i int) {
		exec("a", "app", "feature", fmt.Sprintf("UPDATE hotels SET stars = %d WHERE hotel_id = 2", i%5))
	})
	st["ordinary point update, root"] = timeit(100, func(i int) {
		exec("a", "app", "", fmt.Sprintf("UPDATE hotels SET stars = %d WHERE hotel_id = 3", i%5))
	})
	// Traced statements: the first on a database enlists and opens the
	// sub-trace; later ones only take the gate.
	var first, later []time.Duration
	for i := 0; i < 30; i++ {
		tr, err := c.Begin("feature")
		must(t, err)
		t0 := time.Now()
		exec("a", "svc", "", tr.Ctx()+"UPDATE hotels SET stars = 1 WHERE hotel_id = 1")
		first = append(first, time.Since(t0))
		for j := 0; j < 3; j++ {
			t0 = time.Now()
			exec("a", "svc", "", tr.Ctx()+fmt.Sprintf("UPDATE hotels SET stars = %d WHERE hotel_id = 1", j))
			later = append(later, time.Since(t0))
		}
		_, _ = c.Coord.Abort(ctx, tr.GID, "bench")
	}
	st["traced point update, first on a database (enlist + open)"] = stats(first)
	st["traced point update, later"] = stats(later)
	out["statements"] = st
	t.Logf("statements: %v", st)
	must(t, c.Recover())

	// --- Trace lifecycle --------------------------------------------------
	type phase struct{ create, firstOps, freeze, prepare, decide, complete, total []time.Duration }
	life := map[string]any{}
	for _, nparts := range []int{1, 2, 3} {
		var ph phase
		var mu sync.Mutex
		var marks map[string]time.Time
		c.Coord.Hook = func(p string) error {
			mu.Lock()
			if marks == nil {
				mu.Unlock()
				return nil // enlistment during the operations: not timed
			}
			if _, ok := marks[p]; !ok {
				marks[p] = time.Now()
			}
			mu.Unlock()
			return nil
		}
		for i := 0; i < 30; i++ {
			t0 := time.Now()
			tr, err := c.Begin("feature")
			must(t, err)
			ph.create = append(ph.create, time.Since(t0))
			t1 := time.Now()
			for k, q := range []struct{ db, q string }{
				{"a", "UPDATE hotels SET stars = %d WHERE hotel_id = 1"},
				{"b", "UPDATE prices SET amount = %d WHERE hotel_id = 1"},
				{"c", "UPDATE rooms SET booked = %d WHERE room_id = 10"},
			} {
				if k < nparts {
					exec(q.db, "svc", "", tr.Ctx()+fmt.Sprintf(q.q, 100+i))
				}
			}
			ph.firstOps = append(ph.firstOps, time.Since(t1))
			mu.Lock()
			marks = map[string]time.Time{}
			mu.Unlock()
			t2 := time.Now()
			d, err := c.Finalize(tr)
			must(t, err)
			end := time.Now()
			if d.State != dtrace.Committed {
				t.Fatalf("%+v", d)
			}
			mu.Lock()
			ph.freeze = append(ph.freeze, marks["coord.after-freeze"].Sub(t2))
			ph.prepare = append(ph.prepare, marks["coord.after-prepare"].Sub(marks["coord.after-freeze"]))
			ph.decide = append(ph.decide, marks["coord.after-decide"].Sub(marks["coord.after-prepare"]))
			ph.complete = append(ph.complete, end.Sub(marks["coord.after-decide"]))
			ph.total = append(ph.total, end.Sub(t2))
			mu.Unlock()
		}
		c.Coord.Hook = nil
		r := map[string]any{
			"create": stats(ph.create), "statements (one per database)": stats(ph.firstOps),
			"finalize: freeze": stats(ph.freeze), "finalize: prepare (parallel)": stats(ph.prepare),
			"finalize: decide (commit point)": stats(ph.decide), "finalize: resolve + cleanup": stats(ph.complete),
			"finalize: total": stats(ph.total),
		}
		life[fmt.Sprintf("%d participant(s)", nparts)] = r
		t.Logf("%d participants: %v", nparts, r)
	}
	out["lifecycle"] = life

	// --- Visibility lookup when a commit is decided but not materialized ---
	tr, _ := c.Begin("feature")
	must(t, setAll(c, tr, 7))
	c.Net.Add(&dtrace.Rule{To: "a", Method: "resolve", DropRequest: true})
	c.Net.Add(&dtrace.Rule{To: "a", Method: "cleanup", DropRequest: true})
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed {
		t.Fatalf("%+v", d)
	}
	c.Net.Clear()
	vis := map[string]any{}
	pa := c.Proxies["a"].Participant()
	vis["point select, decision cached"] = timeit(100, func(int) { read("a", "feature", sel) })
	vis["point select, decision not cached (coordinator round trip)"] = timeit(50, func(int) { pa.Forget(); read("a", "feature", sel) })
	out["unmaterialized commit"] = vis
	t.Logf("unmaterialized: %v", vis)
	must(t, c.Recover())

	// --- Throughput -------------------------------------------------------
	// Conflicts are per (database, branch): independent workflows use their
	// own branches.
	thr := map[string]any{}
	for w := 0; w < 16; w++ {
		must(t, c.CreateBranch(fmt.Sprintf("w%d", w), "integration"))
	}
	for _, workers := range []int{1, 4, 16} {
		var n, aborted atomic.Int64
		var lat []time.Duration
		var mu sync.Mutex
		stop := time.Now().Add(8 * time.Second)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; time.Now().Before(stop); i++ {
					t0 := time.Now()
					tr, err := c.Begin(fmt.Sprintf("w%d", w))
					if err != nil {
						continue
					}
					if setAll(c, tr, i) != nil {
						_, _ = c.Coord.Abort(ctx, tr.GID, "bench")
						aborted.Add(1)
						continue
					}
					d, err := c.Finalize(tr)
					if err != nil || d.State != dtrace.Committed {
						aborted.Add(1)
						continue
					}
					n.Add(1)
					mu.Lock()
					lat = append(lat, time.Since(t0))
					mu.Unlock()
				}
			}(w)
		}
		wg.Wait()
		r := map[string]any{"traces/s": float64(n.Load()) / 8, "aborted": aborted.Load(), "latency": stats(lat)}
		thr[fmt.Sprintf("3-database workflows, %d workers", workers)] = r
		t.Logf("%d workers: %v", workers, r)
	}
	for _, readers := range []int{1, 8, 32} {
		for _, branch := range []string{"", "feature"} {
			var n atomic.Int64
			stop := time.Now().Add(4 * time.Second)
			var wg sync.WaitGroup
			for w := 0; w < readers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(stop) {
						var x int
						if c.Pool("a", "app", branch).QueryRow(sel).Scan(&x) == nil {
							n.Add(1)
						}
					}
				}()
			}
			wg.Wait()
			name := branch
			if name == "" {
				name = "root"
			}
			thr[fmt.Sprintf("point selects/s, %s, %d readers", name, readers)] = float64(n.Load()) / 4
		}
	}
	out["throughput"] = thr

	// --- Recovery ---------------------------------------------------------
	rec := map[string]any{}
	for _, k := range []int{10, 50} {
		// Settle everything earlier sections left (lagging resolution and
		// cleanup) so that only the k crashed traces are recovered below.
		_, err := c.Coord.Recover(ctx, 0)
		must(t, err)
		var gids []string
		for i := 0; i < k; i++ {
			tr, _ := c.Begin(fmt.Sprintf("w%d", i%16))
			must(t, setAll(c, tr, i))
			c.Coord.Hook = func(p string) error {
				if p == "coord.after-prepare" {
					return dtrace.ErrCrash
				}
				return nil
			}
			_, _ = c.Finalize(tr)
			c.Coord.Hook = nil
			gids = append(gids, tr.GID)
		}
		t0 := time.Now()
		ids, err := c.Coord.Recover(ctx, 0)
		must(t, err)
		elapsed := time.Since(t0)
		// Traces share the 16 branches: a trace prepared after an
		// undecided one on the same branch was refused at prepare
		// (first committer wins) and recovery aborts it.
		committed, aborted := 0, 0
		for _, g := range gids {
			st, _ := c.Coord.Status(ctx, g)
			switch {
			case st != nil && st.State == dtrace.Committed:
				committed++
			case st != nil && st.State == dtrace.Aborted:
				aborted++
			default:
				t.Fatalf("trace %s undecided after recovery: %+v", g, st)
			}
		}
		if want := min(k, 16); committed != want {
			t.Fatalf("%d traces: %d committed after recovery, want %d", k, committed, want)
		}
		rec[fmt.Sprintf("%d prepared, undecided traces", k)] = map[string]any{"ms": ms(elapsed), "recovered": len(ids), "committed": committed, "aborted": aborted}
	}
	out["recovery"] = rec
	t.Logf("recovery: %v", rec)

	// --- Blocking during a partition --------------------------------------
	part := map[string]any{}
	tr, _ = c.Begin("feature")
	must(t, setAll(c, tr, 9))
	c.Net.Add(&dtrace.Rule{To: "c", Method: "resolve", DropRequest: true})
	c.Net.Add(&dtrace.Rule{To: "c", Method: "cleanup", DropRequest: true})
	_, err = c.Finalize(tr)
	must(t, err)
	c.Net.Clear()
	c.Net.Partition("c", "coord")
	pc := c.Proxies["c"].Participant()
	pc.Forget()
	t0 := time.Now()
	var x int
	errRead := c.Pool("c", "app", "feature").QueryRow("SELECT booked FROM rooms WHERE room_id = 10").Scan(&x)
	part["read of the in-doubt branch on the cut-off database: time to refusal"] = ms(time.Since(t0))
	part["refused"] = errRead != nil
	part["read of root on the cut-off database"] = timeit(20, func(int) { read("c", "", "SELECT booked FROM rooms WHERE room_id = 10") })
	part["read of feature on a connected database"] = timeit(20, func(int) { read("a", "feature", sel) })
	c.Net.Heal()
	must(t, c.Recover())
	out["partition"] = part
	t.Logf("partition: %v", part)

	if p := os.Getenv("DIST_REPORT"); p != "" {
		b, _ := json.MarshalIndent(out, "", " ")
		must(t, os.WriteFile(reportPath(p), b, 0o644))
	}
}
