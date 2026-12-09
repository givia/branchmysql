package tracetest

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
)

func backend(t testing.TB) *gomysql.Config {
	dsn := os.Getenv("BM_TEST_BACKEND")
	if dsn == "" {
		t.Skip("BM_TEST_BACKEND not set")
	}
	cfg, err := gomysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

// worker owns a BranchMySQL database and an oracle.
type worker struct {
	poc *PoC
	or  *Oracle
}

func newWorker(t testing.TB, i int, tag string) *worker {
	cfg := backend(t)
	w := &worker{
		poc: &PoC{Addr: cfg.Addr, User: cfg.User, Pass: cfg.Passwd, DB: fmt.Sprintf("tr_%s%d", tag, i), Verbose: os.Getenv("BM_VERBOSE") != ""},
		or:  &Oracle{Addr: cfg.Addr, User: cfg.User, Pass: cfg.Passwd, Prefix: fmt.Sprintf("or_%s%d", tag, i)},
	}
	if err := w.poc.Setup(); err != nil {
		t.Fatal(err)
	}
	if err := w.or.Setup(); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *worker) close() { w.poc.Close(); w.or.Close() }

// run executes a case on both sides and compares.
func (w *worker) run(c *Case) ([]Discrepancy, *Outcome, *Outcome, *PoCExtra, error) {
	want, err := w.or.Run(c)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("oracle: %w", err)
	}
	got, ex, err := w.poc.Run(c)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("BranchMySQL: %w", err)
	}
	return Compare(c, want, got, ex), want, got, ex, nil
}

// Stats aggregates what a run covered.
type Stats struct {
	mu                   sync.Mutex
	Cases, Traces, Ops   int
	Stmts                map[string]int // role/kind
	Tx                   map[string]int
	Nested, TwoTraces    int
	DuringWrites         int
	OracleDecisions      map[string]int
	OracleAbortReasons   map[string]int
	PoCDecisions         map[string]int
	Discrepancies        map[string]int
	CasesWithDiscrepancy map[string][]int64
	Counterexamples      []string
	FinalizeMicros       []int64
	Seconds              float64
	Errors               []string
}

func newStats() *Stats {
	return &Stats{Stmts: map[string]int{}, Tx: map[string]int{}, OracleDecisions: map[string]int{}, OracleAbortReasons: map[string]int{},
		PoCDecisions: map[string]int{}, Discrepancies: map[string]int{}, CasesWithDiscrepancy: map[string][]int64{}}
}

func reasonClass(r string) string {
	for _, k := range []string{"write sets differ", "rows differ", "outcome differs", "affected rows", "insert id", "statement info", "warnings", "columns", "target changed"} {
		if strings.Contains(r, k) {
			return k
		}
	}
	return r
}

func (s *Stats) add(c *Case, want, got *Outcome, ex *PoCExtra, ds []Discrepancy) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Cases++
	s.Traces += len(c.Traces)
	s.Ops += len(c.Ops)
	if c.Nested {
		s.Nested++
	}
	if len(c.Traces) > 1 {
		s.TwoTraces++
	}
	if len(c.DuringWrites) > 0 {
		s.DuringWrites++
	}
	for oi, op := range c.Ops {
		role := c.Traces[op.Trace].Roles[op.Participant]
		if op.Tx {
			k := role + "/commit"
			if op.Rollback {
				k = role + "/rollback"
			}
			s.Tx[k]++
		}
		for si, st := range op.Stmts {
			kind := "write"
			if st.Read {
				kind = "read"
			}
			verb := strings.ToLower(strings.Fields(st.SQL)[0])
			s.Stmts[role+"/"+kind]++
			s.Stmts[role+"/"+verb]++
			if want != nil && oi < len(want.Stmts) {
				s.Stmts[role+"/"+kind+"/oracle-"+want.Stmts[oi][si].Kind]++
			}
		}
	}
	if want != nil {
		for i, d := range want.Decisions {
			s.OracleDecisions[d]++
			if d == "ABORTED" {
				s.OracleAbortReasons[reasonClass(want.AbortReason[i])]++
			}
		}
	}
	if got != nil {
		for _, d := range got.Decisions {
			s.PoCDecisions[d]++
		}
	}
	if ex != nil {
		for _, l := range ex.FinalizeLatency {
			s.FinalizeMicros = append(s.FinalizeMicros, l.Microseconds())
		}
	}
	seen := map[string]bool{}
	for _, d := range ds {
		s.Discrepancies[d.Class]++
		if !seen[d.Class] {
			seen[d.Class] = true
			s.CasesWithDiscrepancy[d.Class] = append(s.CasesWithDiscrepancy[d.Class], c.Seed)
		}
	}
}

func (s *Stats) write(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sort.Slice(s.FinalizeMicros, func(i, j int) bool { return s.FinalizeMicros[i] < s.FinalizeMicros[j] })
	b, _ := json.MarshalIndent(s, "", "  ")
	_ = os.WriteFile(path, b, 0o644)
}

// minimize shrinks a failing case while it still shows a discrepancy of the
// same class.
func (w *worker) minimize(c *Case, class string) *Case {
	fails := func(k *Case) bool {
		ds, _, _, _, err := w.run(k)
		if err != nil {
			return false
		}
		for _, d := range ds {
			if d.Class == class {
				return true
			}
		}
		return false
	}
	cp := func(k *Case) *Case {
		n := *k
		n.Ops = append([]Op{}, k.Ops...)
		for i := range n.Ops {
			n.Ops[i].Stmts = append([]Stmt{}, k.Ops[i].Stmts...)
		}
		n.SharedSetup = append([]string{}, k.SharedSetup...)
		n.ParentSetup = append([]string{}, k.ParentSetup...)
		n.TargetSetup = append([]string{}, k.TargetSetup...)
		return &n
	}
	cur := cp(c)
	for changed := true; changed; {
		changed = false
		// Drop ops.
		for i := len(cur.Ops) - 1; i >= 0; i-- {
			k := cp(cur)
			k.Ops = append(k.Ops[:i], k.Ops[i+1:]...)
			if k.DuringAt > i {
				k.DuringAt--
			}
			if len(k.Ops) > 0 && fails(k) {
				cur, changed = k, true
			}
		}
		// Drop statements inside transactions; turn transactions into single statements.
		for i := range cur.Ops {
			for j := len(cur.Ops[i].Stmts) - 1; j >= 0 && len(cur.Ops[i].Stmts) > 1; j-- {
				k := cp(cur)
				k.Ops[i].Stmts = append(k.Ops[i].Stmts[:j], k.Ops[i].Stmts[j+1:]...)
				if fails(k) {
					cur, changed = k, true
				}
			}
			if cur.Ops[i].Tx {
				k := cp(cur)
				k.Ops[i].Tx, k.Ops[i].Rollback = false, false
				if len(k.Ops[i].Stmts) == 1 && fails(k) {
					cur, changed = k, true
				}
			}
		}
		// Drop setup.
		for _, field := range []*[]string{&cur.SharedSetup, &cur.ParentSetup, &cur.TargetSetup} {
			_ = field
		}
		for _, sel := range []func(*Case) *[]string{
			func(k *Case) *[]string { return &k.SharedSetup },
			func(k *Case) *[]string { return &k.ParentSetup },
			func(k *Case) *[]string { return &k.TargetSetup },
		} {
			for j := len(*sel(cur)) - 1; j >= 0; j-- {
				k := cp(cur)
				l := sel(k)
				*l = append((*l)[:j], (*l)[j+1:]...)
				if fails(k) {
					cur, changed = k, true
				}
			}
		}
		if len(cur.DuringWrites) > 0 {
			k := cp(cur)
			k.DuringWrites, k.DuringAt = nil, -1
			if fails(k) {
				cur, changed = k, true
			}
		}
	}
	return cur
}

// TestTraceDifferential runs TRACE_CASES generated cases (default 200)
// starting at seed TRACE_SEED (default 1) on TRACE_WORKERS workers (default
// 4) and fails on any critical discrepancy. Results go to
// TRACE_REPORT (default trace-diff.json).
func TestTraceDifferential(t *testing.T) {
	runDifferential(t, "d", DefaultKnobs, int64(envInt("TRACE_SEED", 1)), envInt("TRACE_CASES", 200), envInt("TRACE_WORKERS", 4), os.Getenv("TRACE_REPORT"))
}

// TestTraceDifferentialCompatible: workloads whose target differs from shared
// only away from what they touch, to measure acceptance of compatible legacy
// work and false-positive aborts.
func TestTraceDifferentialCompatible(t *testing.T) {
	k := DefaultKnobs
	k.NarrowDiverge = true
	k.PTwoTraces, k.PDuringWrite = 0, 0
	rep := os.Getenv("TRACE_REPORT")
	if rep != "" {
		rep = strings.TrimSuffix(rep, ".json") + "-compatible.json"
	}
	runDifferential(t, "c", k, int64(envInt("TRACE_SEED", 1))+1_000_000, envInt("TRACE_CASES_COMPAT", envInt("TRACE_CASES", 200)/4), envInt("TRACE_WORKERS", 4), rep)
}

// TestTraceDifferentialWrites: legacy-heavy, write-heavy workloads on
// diverged targets, so that write-set comparisons decide often.
func TestTraceDifferentialWrites(t *testing.T) {
	k := DefaultKnobs
	k.PLegacy, k.PWrite, k.PDiverge = 0.9, 0.8, 0.8
	k.PTwoTraces, k.PDuringWrite = 0, 0
	rep := os.Getenv("TRACE_REPORT")
	if rep != "" {
		rep = strings.TrimSuffix(rep, ".json") + "-writes.json"
	}
	runDifferential(t, "w", k, int64(envInt("TRACE_SEED", 1))+2_000_000, envInt("TRACE_CASES_WRITES", envInt("TRACE_CASES", 200)/5), envInt("TRACE_WORKERS", 4), rep)
}

func runDifferential(t *testing.T, tag string, k Knobs, seed0 int64, n, workers int, report string) {
	if report == "" {
		report = "trace-diff-" + tag + ".json"
	}
	stats := newStats()
	start := time.Now()
	seeds := make(chan int64)
	var wg sync.WaitGroup
	var failMu sync.Mutex
	critical := 0
	for i := 0; i < workers; i++ {
		w := newWorker(t, i, tag)
		defer w.close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				c := Generate(seed, k)
				ds, want, got, ex, err := w.run(c)
				if err != nil {
					stats.mu.Lock()
					stats.Errors = append(stats.Errors, fmt.Sprintf("seed %d: %v", seed, err))
					stats.mu.Unlock()
					continue
				}
				stats.add(c, want, got, ex, ds)
				for _, d := range ds {
					if !Critical(d.Class) && d.Class != IncorrectResponse {
						continue
					}
					min := w.minimize(c, d.Class)
					ds2, _, _, _, _ := w.run(min)
					msg := fmt.Sprintf("seed %d: %s\nminimized counterexample:\n%s%v", seed, d, min, ds2)
					failMu.Lock()
					if Critical(d.Class) {
						critical++
					}
					stats.mu.Lock()
					if len(stats.Counterexamples) < 50 {
						stats.Counterexamples = append(stats.Counterexamples, msg)
					}
					stats.mu.Unlock()
					failMu.Unlock()
					t.Errorf("%s", msg)
					break
				}
			}
		}()
	}
	for s := seed0; s < seed0+int64(n); s++ {
		seeds <- s
	}
	close(seeds)
	wg.Wait()
	stats.Seconds = time.Since(start).Seconds()
	stats.write(report)
	t.Logf("%d cases in %.0fs: oracle %v, BranchMySQL %v, discrepancies %v, errors %d; report %s",
		stats.Cases, stats.Seconds, stats.OracleDecisions, stats.PoCDecisions, stats.Discrepancies, len(stats.Errors), report)
	for _, e := range stats.Errors {
		t.Errorf("%s", e)
	}
	if critical > 0 {
		t.Fatalf("%d critical discrepancies", critical)
	}
}

// TestTraceCase replays one seed verbosely: TRACE_REPLAY=<seed>.
func TestTraceCase(t *testing.T) {
	seed, err := strconv.ParseInt(os.Getenv("TRACE_REPLAY"), 10, 64)
	if err != nil {
		t.Skip("TRACE_REPLAY not set")
	}
	w := newWorker(t, 0, "r")
	defer w.close()
	c := Generate(seed, DefaultKnobs)
	ds, want, got, _, err := w.run(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s", c)
	for oi := range c.Ops {
		for si := range c.Ops[oi].Stmts {
			t.Logf("op %d.%d oracle %s | BranchMySQL %s", oi, si, want.Stmts[oi][si], got.Stmts[oi][si])
		}
	}
	t.Logf("decisions oracle %v %v | BranchMySQL %v %v", want.Decisions, want.AbortReason, got.Decisions, got.AbortReason)
	for _, d := range ds {
		t.Errorf("%s", d)
	}
}
