package integration

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/givia/branchmysql/internal/trace"
)

// TestTraceOverhead measures the costs listed in spec §21 (set
// BM_TRACE_BENCH=1; BM_TRACE_BENCH_OUT=file.json writes the numbers). It is
// a measurement, not a benchmark suite: medians of small samples on one
// machine, everything through the in-process proxy.
func TestTraceOverhead(t *testing.T) {
	if os.Getenv("BM_TRACE_BENCH") == "" {
		t.Skip("BM_TRACE_BENCH not set")
	}
	te := newTraceEnv(t, "bm_trace_bench")
	hotel, room := te.openAs(t, "hotel", ""), te.openAs(t, "room", "")
	out := map[string]any{}
	median := func(ds []time.Duration) float64 {
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		return float64(ds[len(ds)/2].Microseconds()) / 1000
	}
	timeit := func(n int, f func(i int)) float64 {
		var ds []time.Duration
		for i := 0; i < n; i++ {
			t0 := time.Now()
			f(i)
			ds = append(ds, time.Since(t0))
		}
		return median(ds)
	}

	// Table sizes: hotel 1 has size-1 extra rooms.
	for _, size := range []int{100, 1000, 10000} {
		name := fmt.Sprintf("b%d", size)
		// Rooms of hotel 124 beyond the base data, on the target branch and
		// in shared (so that legacy statements are compatible).
		var vals []string
		cur := atoi(scalar(t, te.integ, "SELECT COUNT(*) FROM rooms"))
		for i := cur; i < size; i++ {
			vals = append(vals, fmt.Sprintf("(%d, 124, %d, 10.00, 1)", 1000+i, 1000+i))
			if len(vals) == 500 || i == size-1 {
				mustExec(t, te.integ, "INSERT INTO rooms VALUES "+strings.Join(vals, ","))
				vals = nil
			}
		}
		b := te.branch(t, name)
		rooms := atoi(scalar(t, b, "SELECT COUNT(*) FROM rooms"))
		tr := te.start(t, name)
		c := tctx(tr)
		row := map[string]float64{"rooms": float64(rooms)}
		row["untraced point select"] = timeit(50, func(i int) { rows(t, b, "SELECT price FROM rooms WHERE room_id = 20") })
		row["aware point select"] = timeit(50, func(i int) { rows(t, hotel, c+"SELECT price FROM rooms WHERE room_id = 20") })
		row["legacy point select"] = timeit(50, func(i int) { rows(t, room, c+"SELECT price FROM rooms WHERE room_id = 20") })
		row["untraced point update"] = timeit(30, func(i int) { mustExec(t, b, fmt.Sprintf("UPDATE rooms SET available = %d WHERE room_id = 30", i%2)) })
		row["aware point update"] = timeit(30, func(i int) { mustExec(t, hotel, c+fmt.Sprintf("UPDATE rooms SET available = %d WHERE room_id = 30", i%2)) })
		row["legacy point update"] = timeit(30, func(i int) { mustExec(t, room, c+fmt.Sprintf("UPDATE rooms SET price = %d WHERE room_id = 10", 90+i%2)) })
		if f := te.finalize(t, tr); f.State != trace.Aborted { // the target moved (untraced updates)
			t.Fatalf("state %s", f.State)
		}
		out[fmt.Sprintf("statements, %d rooms", rooms)] = row
		t.Logf("%d rooms: %v", rooms, row)
	}

	// Trace lifecycle.
	life := map[string]float64{}
	te.branch(t, "life")
	var ids []*trace.Trace
	life["create (2 workspaces)"] = timeit(30, func(i int) { ids = append(ids, te.start(t, "life")) })
	life["finalize, empty trace (first commits, rest abort)"] = timeit(30, func(i int) {
		if _, err := te.coord.Finalize(te.cconn, ids[i].TraceID); err != nil {
			t.Fatal(err)
		}
	})
	life["cleanup, empty trace"] = timeit(30, func(i int) {
		if err := te.coord.Cleanup(te.cconn, ids[i].TraceID); err != nil {
			t.Fatal(err)
		}
	})
	for _, n := range []int{1, 100, 1000, 5000} {
		var pub, cl []time.Duration
		var published string
		for rep := 0; rep < 3; rep++ {
			name := fmt.Sprintf("pub%d-%d", n, rep)
			te.branch(t, name)
			tr := te.start(t, name)
			mustExec(t, hotel, tctx(tr)+fmt.Sprintf("UPDATE rooms SET price = price + 1 WHERE room_id >= 1000 AND room_id < %d", 1000+n))
			t0 := time.Now()
			f, err := te.coord.Finalize(te.cconn, tr.TraceID)
			if err != nil || f.State != trace.Committed {
				t.Fatalf("%v %v", err, f)
			}
			pub = append(pub, time.Since(t0))
			published = scalar(t, te.backend, "SELECT published_rows FROM _bm_traces WHERE trace_id = ?", tr.TraceID)
			t0 = time.Now()
			if err := te.coord.Cleanup(te.cconn, tr.TraceID); err != nil {
				t.Fatal(err)
			}
			cl = append(cl, time.Since(t0))
		}
		life[fmt.Sprintf("publish %d changed rows (published %s)", n, published)] = median(pub)
		life[fmt.Sprintf("cleanup after %d changed rows", n)] = median(cl)
	}
	out["lifecycle (ms)"] = life
	t.Logf("lifecycle: %v", life)

	// Metadata growth per trace.
	count := func(q string) int { return atoi(scalar(t, te.backend, q)) }
	m0 := map[string]int{
		"branches": count("SELECT COUNT(*) FROM _bm_branches"), "traces": count("SELECT COUNT(*) FROM _bm_traces"),
		"aborts": count("SELECT COUNT(*) FROM _bm_trace_aborts"), "participants": count("SELECT COUNT(*) FROM _bm_trace_participants"),
		"room versions": count("SELECT COUNT(*) FROM rooms"),
	}
	te.branch(t, "meta")
	m1 := map[string]int{"branches": count("SELECT COUNT(*) FROM _bm_branches")}
	tr := te.start(t, "meta")
	c := tctx(tr)
	mustExec(t, hotel, c+"UPDATE rooms SET price = 1 WHERE room_id = 10")
	mustExec(t, room, c+"UPDATE rooms SET available = 0 WHERE room_id = 20")
	during := count("SELECT COUNT(*) FROM _bm_branches")
	te.finalize(t, tr)
	growth := map[string]int{
		"workspace branches during the trace": during - m1["branches"],
		"branches after cleanup":              count("SELECT COUNT(*) FROM _bm_branches") - m1["branches"],
		"trace rows kept":                     count("SELECT COUNT(*) FROM _bm_traces") - m0["traces"],
		"abort-table rows kept":               count("SELECT COUNT(*) FROM _bm_trace_aborts") - m0["aborts"],
		"participant rows kept":               count("SELECT COUNT(*) FROM _bm_trace_participants") - m0["participants"],
		"room versions added (target)":        count("SELECT COUNT(*) FROM rooms") - m0["room versions"],
	}
	out["metadata per trace"] = growth
	t.Logf("metadata: %v", growth)
	if p := os.Getenv("BM_TRACE_BENCH_OUT"); p != "" {
		b, _ := json.MarshalIndent(out, "", " ")
		_ = os.WriteFile(p, b, 0o644)
	}
}
