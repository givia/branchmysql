package disttest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/internal/dtrace"
)

// Discrepancy classes.
const (
	DDecision = "decision"          // COMMITTED vs ABORTED differs
	DSequence = "sequence"          // g of a commit differs
	DResult   = "result"            // an operation's results differ
	DSnapshot = "atomic-visibility" // a snapshot read differs (partial or wrong state)
	DLatest   = "latest-state"      // a latest read differs
	DFinal    = "final-state"       // end state differs
	DShared   = "shared-modified"   // root branch changed
	DLeftover = "leftover"          // unresolved sub-trace, reservation or workspace left
	DHarness  = "harness"           // infrastructure error
)

type Discrepancy struct {
	Seed  int64  `json:"seed"`
	Step  int    `json:"step"`
	Class string `json:"class"`
	Msg   string `json:"msg"`
}

type CaseStats struct {
	Traces, Committed, Aborted, Ops, Reads, Writes, Observes, Ords, Faults, Refused int
}

func implResult(rows *sql.Rows, res sql.Result, err error) string {
	if err != nil {
		var me *gomysql.MySQLError
		if errors.As(err, &me) {
			return fmt.Sprintf("err:%d", me.Number)
		}
		return "err:" + err.Error()
	}
	if rows != nil {
		defer rows.Close()
		r, err := scanAll(rows)
		if err != nil {
			return "err:" + err.Error()
		}
		sort.Strings(r)
		return "rows:" + strings.Join(r, ";")
	}
	n, _ := res.RowsAffected()
	return fmt.Sprintf("ok:%d", n)
}

func isRead(s string) bool { return strings.HasPrefix(s, "SELECT") }

// runner executes cases on one cluster and compares with one oracle.
type runner struct {
	c     *Cluster
	o     *Oracle
	stats CaseStats
}

func (r *runner) names(seed int64) map[string]string {
	return map[string]string{"base": fmt.Sprintf("base%d", seed), "f": fmt.Sprintf("f%d", seed), "g": fmt.Sprintf("g%d", seed)}
}

// op runs a local transaction of a trace on the implementation.
func (r *runner) op(tr *Trace, db string, stmts []string, commit bool) []string {
	conn, err := r.c.Pool(db, "svc", "").Conn(context.Background())
	if err != nil {
		return []string{"err:" + err.Error()}
	}
	defer conn.Close()
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, tr.Ctx()+"BEGIN"); err != nil {
		return []string{Refused}
	}
	var out []string
	for _, s := range stmts {
		if isRead(s) {
			rows, err := conn.QueryContext(ctx, tr.Ctx()+s)
			out = append(out, implResult(rows, nil, err))
		} else {
			res, err := conn.ExecContext(ctx, tr.Ctx()+s)
			out = append(out, implResult(nil, res, err))
		}
	}
	end := "ROLLBACK"
	if commit {
		end = "COMMIT"
	}
	if _, err := conn.ExecContext(ctx, tr.Ctx()+end); err != nil {
		out = append(out, "end:"+implResult(nil, nil, err))
	}
	return out
}

func sortedDump(m map[string][]string) string {
	var b strings.Builder
	for _, t := range []string{"hotels", "prices", "rooms"} {
		rows := append([]string{}, m[t]...)
		sort.Strings(rows)
		fmt.Fprintf(&b, "%s[%s] ", t, strings.Join(rows, ";"))
	}
	return b.String()
}

func (r *runner) latest(branch string) (map[string][]string, error) {
	out := map[string][]string{}
	for _, t := range []string{"hotels", "prices", "rooms"} {
		rows, err := dumpOn(r.c.Pool(TableOf[t], "app", branch), t)
		if err != nil {
			return nil, fmt.Errorf("%s@%s: %w", t, branch, err)
		}
		out[t] = rows
	}
	return out, nil
}

// leftovers reports unresolved or uncleaned distributed state.
func (r *runner) leftovers() string {
	var out []string
	for _, db := range DBs {
		raw, err := rawDB(Backends()[db], r.c.Name)
		if err != nil {
			return err.Error()
		}
		var subs, pend, ws int
		_ = raw.QueryRow("SELECT COUNT(*) FROM _bm_dsub WHERE state IN ('ACTIVE','PREPARED') OR cleaned_at IS NULL").Scan(&subs)
		_ = raw.QueryRow("SELECT COUNT(*) FROM _bm_branches WHERE dist_pending <> 0").Scan(&pend)
		_ = raw.QueryRow("SELECT COUNT(*) FROM _bm_branches WHERE name LIKE '~%'").Scan(&ws)
		raw.Close()
		if subs+pend+ws > 0 {
			out = append(out, fmt.Sprintf("%s: %d sub-traces, %d reservations, %d workspaces", db, subs, pend, ws))
		}
	}
	return strings.Join(out, "; ")
}

// armCrash makes the next pass at point crash, once, in this cluster only.
func (r *runner) armCrash(point string) func() {
	var hits atomic.Int32
	h := func(p string) error {
		if p == point && hits.Add(1) == 1 {
			return dtrace.ErrCrash
		}
		return nil
	}
	r.c.Coord.Hook = h
	for _, db := range DBs {
		r.c.Proxies[db].Participant().Hook = h
	}
	return func() {
		r.c.Coord.Hook = nil
		for _, db := range DBs {
			r.c.Proxies[db].Participant().Hook = nil
		}
	}
}

// Run executes one case and returns its discrepancies.
func (r *runner) Run(cs *Case) (ds []Discrepancy) {
	bad := func(step int, class, format string, args ...any) {
		ds = append(ds, Discrepancy{Seed: cs.Seed, Step: step, Class: class, Msg: fmt.Sprintf(format, args...)})
	}
	n := r.names(cs.Seed)
	if err := r.o.Reset(); err != nil {
		bad(-1, DHarness, "oracle reset: %v", err)
		return
	}
	for _, b := range [][2]string{{n["base"], "integration"}, {n["f"], n["base"]}, {n["g"], n["base"]}} {
		if err := r.c.CreateBranch(b[0], b[1]); err != nil {
			bad(-1, DHarness, "create branch: %v", err)
			return
		}
	}
	w0 := r.c.Snapshot()
	var traces []*Trace
	for i, st := range cs.Steps {
		switch st.Kind {
		case SBegin:
			tr, err := r.c.Begin(n[st.Target])
			if err != nil {
				bad(i, DHarness, "begin: %v", err)
				return
			}
			traces = append(traces, tr)
			r.o.Begin(st.Target)
			r.stats.Traces++
		case SOp:
			got := r.op(traces[st.Trace], st.DB, st.Stmts, st.Commit)
			want, err := r.o.Op(st.Trace, st.DB, st.Stmts, st.Commit)
			if err != nil {
				bad(i, DHarness, "%v", err)
				return
			}
			r.stats.Ops++
			if len(want) == 1 && want[0] == Refused {
				r.stats.Refused++
			}
			for _, s := range st.Stmts {
				if isRead(s) {
					r.stats.Reads++
				} else {
					r.stats.Writes++
				}
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				bad(i, DResult, "%s\n    got  %v\n    want %v", st, got, want)
			}
		case SCrashOp:
			disarm := r.armCrash("part.acquire.after-lock")
			_, err := r.c.Pool(st.DB, "svc", "").Exec(traces[st.Trace].Ctx() + "SELECT 1")
			disarm()
			want, oerr := r.o.CrashOp(st.Trace, st.DB)
			if oerr != nil {
				bad(i, DHarness, "%v", oerr)
				return
			}
			if err == nil {
				bad(i, DResult, "%s: statement succeeded, want %s", st, want)
			}
		case SOrd:
			res, err := r.c.Pool(st.DB, "app", n[st.Branch]).Exec(st.Stmts[0])
			got := implResult(nil, res, err)
			want, oerr := r.o.Ord(st.Branch, st.DB, st.Stmts[0])
			if oerr != nil {
				bad(i, DHarness, "%v", oerr)
				return
			}
			r.stats.Ords++
			if got != want {
				bad(i, DResult, "%s: got %s want %s", st, got, want)
			}
		case SAbort:
			if _, err := r.c.Coord.Abort(context.Background(), traces[st.Trace].GID, "gateway"); err != nil {
				bad(i, DHarness, "abort: %v", err)
			}
			r.o.Abort(st.Trace)
		case SFinalize:
			tr := traces[st.Trace]
			kind, arg, _ := strings.Cut(st.Fault, ":")
			var d *dtrace.Decision
			var err error
			lost := ""
			switch kind {
			case "crash":
				r.stats.Faults++
				disarm := r.armCrash(arg)
				_, _ = r.c.Finalize(tr)
				disarm()
				if err = r.c.StartCoordinator(); err != nil {
					break
				}
				if dd, _ := r.c.Coord.Decision(context.Background(), tr.GID); dd != nil && dd.State == dtrace.Active {
					_, _ = r.c.Finalize(tr)
				}
				if err = r.c.Recover(); err == nil {
					err = r.c.Recover()
				}
				r.o.Settle()
				d, _ = r.c.Coord.Decision(context.Background(), tr.GID)
			case "lose":
				r.stats.Faults++
				lost = arg
				r.c.Net.Add(&dtrace.Rule{To: arg, Method: "prepare", DropResponse: true})
				d, err = r.c.Finalize(tr)
				r.c.Net.Clear()
			case "unresolved":
				r.stats.Faults++
				r.c.Net.Add(&dtrace.Rule{To: arg, Method: "resolve", DropRequest: true})
				r.c.Net.Add(&dtrace.Rule{To: arg, Method: "cleanup", DropRequest: true})
				d, err = r.c.Finalize(tr)
				r.c.Net.Clear()
			default:
				d, err = r.c.Finalize(tr)
			}
			if err != nil || d == nil {
				bad(i, DHarness, "finalize: %v", err)
				return
			}
			want, g, oerr := r.o.Finalize(st.Trace, lost)
			if oerr != nil {
				bad(i, DHarness, "%v", oerr)
				return
			}
			if d.State != want {
				bad(i, DDecision, "%s: got %s (%s), want %s", st, d.State, d.Reason, want)
			} else if want == dtrace.Committed && d.G != w0+g {
				bad(i, DSequence, "%s: g=%d, want %d", st, d.G, w0+g)
			}
			if d.State == dtrace.Committed {
				r.stats.Committed++
			} else {
				r.stats.Aborted++
			}
		case SObserve:
			r.stats.Observes++
			s := r.o.W() - int64(st.Back)
			if s < 0 {
				s = 0
			}
			for _, b := range []string{"f", "g"} {
				got, err := r.c.SnapshotDump(n[b], w0+s)
				if err != nil {
					bad(i, DSnapshot, "snapshot read of %s at %d: %v", b, s, err)
					continue
				}
				want, err := r.o.Dump(b, s)
				if err != nil {
					bad(i, DHarness, "%v", err)
					return
				}
				if sortedDump(got) != sortedDump(want) {
					bad(i, DSnapshot, "%s at S=W0+%d\n    got  %s\n    want %s", b, s, sortedDump(got), sortedDump(want))
				}
				got, err = r.latest(n[b])
				if err == nil {
					want, _ = r.o.Dump(b, -1)
					if sortedDump(got) != sortedDump(want) {
						bad(i, DLatest, "%s latest\n    got  %s\n    want %s", b, sortedDump(got), sortedDump(want))
					}
				} else {
					bad(i, DLatest, "latest read of %s: %v", b, err)
				}
			}
		case SRecover:
			if err := r.c.Recover(); err != nil {
				bad(i, DHarness, "recover: %v", err)
			}
			r.o.Settle()
		}
	}
	// End state.
	for _, b := range []string{"base", "f", "g"} {
		got, err := r.latest(n[b])
		if err != nil {
			bad(len(cs.Steps), DFinal, "%s: %v", b, err)
			continue
		}
		want, _ := r.o.Dump(b, -1)
		if sortedDump(got) != sortedDump(want) {
			bad(len(cs.Steps), DFinal, "%s\n    got  %s\n    want %s", b, sortedDump(got), sortedDump(want))
		}
	}
	if got, err := r.latest(""); err != nil || sortedDump(got) != sortedDump(seedDump()) {
		bad(len(cs.Steps), DShared, "integration changed: %v %v", got, err)
	}
	if l := r.leftovers(); l != "" {
		bad(len(cs.Steps), DLeftover, "%s", l)
	}
	// Free the case's branches (children first).
	for _, b := range []string{n["f"], n["g"], n["base"]} {
		r.c.ClosePools(b)
		for _, db := range DBs {
			// A proxy session of a closed pool (or of a crashed
			// participant) may still be closing: retry while in use.
			var err error
			for try := 0; try < 50; try++ {
				if _, err = r.c.Pool(db, "app", "").Exec("BRANCH DELETE " + b); err == nil || !strings.Contains(err.Error(), "in use by") {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			if err != nil {
				bad(len(cs.Steps), DHarness, "delete %s on %s: %v", b, db, err)
			}
		}
	}
	return ds
}

func seedDump() map[string][]string {
	return map[string][]string{
		"hotels": strings.Split(hotelsBefore, ";"), "prices": strings.Split(pricesBefore, ";"), "rooms": strings.Split(roomsBefore, ";")}
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

// TestDistDifferential runs DIST_CASES generated cases (default 200) of
// DIST_VARIANT (default, conflict, faults) from DIST_SEED on DIST_WORKERS
// clusters and compares each with the oracle. DIST_REPORT writes a JSON
// report.
func TestDistDifferential(t *testing.T) {
	cases := envInt("DIST_CASES", 200)
	seed := int64(envInt("DIST_SEED", 1))
	workers := envInt("DIST_WORKERS", 4)
	vname := os.Getenv("DIST_VARIANT")
	if vname == "" {
		vname = "default"
	}
	v, ok := Variants[vname]
	if !ok {
		t.Fatalf("unknown variant %q", vname)
	}
	var next atomic.Int64
	next.Store(seed)
	var mu sync.Mutex
	var all []Discrepancy
	total := CaseStats{}
	var done atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			name := fmt.Sprintf("dd_%s_w%d", vname, w)
			c, err := NewCluster(name)
			if err != nil {
				t.Errorf("worker %d: %v", w, err)
				return
			}
			defer c.Close()
			o, err := NewOracle("o" + name)
			if err != nil {
				t.Errorf("worker %d: %v", w, err)
				return
			}
			defer o.Close()
			r := &runner{c: c, o: o}
			for {
				s := next.Add(1) - 1
				if s >= seed+int64(cases) {
					break
				}
				cs := Generate(s, v)
				ds := r.Run(cs)
				mu.Lock()
				all = append(all, ds...)
				if len(ds) > 0 && len(all) <= 40 {
					t.Errorf("%s%v", cs, ds)
				}
				mu.Unlock()
				if k := done.Add(1); k%500 == 0 {
					t.Logf("%d cases, %d discrepancies, %v", k, len(all), time.Since(start).Round(time.Second))
				}
			}
			mu.Lock()
			total.Traces += r.stats.Traces
			total.Committed += r.stats.Committed
			total.Aborted += r.stats.Aborted
			total.Ops += r.stats.Ops
			total.Reads += r.stats.Reads
			total.Writes += r.stats.Writes
			total.Observes += r.stats.Observes
			total.Ords += r.stats.Ords
			total.Faults += r.stats.Faults
			total.Refused += r.stats.Refused
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	classes := map[string]int{}
	for _, d := range all {
		classes[d.Class]++
	}
	t.Logf("variant %s: %d cases from seed %d in %v; %+v; discrepancies %d %v",
		vname, cases, seed, time.Since(start).Round(time.Second), total, len(all), classes)
	if p := os.Getenv("DIST_REPORT"); p != "" {
		b, _ := json.MarshalIndent(map[string]any{"variant": vname, "cases": cases, "seed": seed, "seconds": time.Since(start).Seconds(),
			"stats": total, "discrepancies": all, "classes": classes}, "", "  ")
		if err := os.WriteFile(reportPath(p), b, 0o644); err != nil {
			t.Errorf("report: %v", err)
		}
	}
	if len(all) > 0 {
		t.Fatalf("%d discrepancies", len(all))
	}
}
