package disttest

import (
	"fmt"
	"math/rand"
	"strings"
)

// A Case is a deterministic schedule: steps run one at a time, so the
// oracle can interpret it sequentially. Concurrency inside the schedule is
// interleaving: several traces are open at once, ordinary writes and
// observations happen between their operations, and finalizations meet
// faults. True parallelism is covered by the observer test and the model
// checker.
type Case struct {
	Seed  int64
	Steps []Step
}

// Step kinds.
const (
	SBegin    = "begin"    // Trace starts on Target ("f" or "g")
	SOp       = "op"       // a local transaction of Trace on DB: Stmts, then commit or rollback
	SCrashOp  = "crashop"  // Trace's participant on DB dies inside a local transaction
	SOrd      = "ord"      // ordinary autocommit write on Branch ("base", "f", "g") of DB
	SAbort    = "abort"    // the gateway aborts Trace
	SFinalize = "finalize" // finalize Trace with Fault
	SObserve  = "observe"  // read every table of f and g at snapshot W - Back (and latest)
	SRecover  = "recover"  // coordinator recovery and every resolver
)

// Faults at finalization. Crash points are followed by a coordinator
// restart and recovery in the same step; "lose:k" loses every prepare answer
// of k; "unresolved:k" loses resolve and cleanup messages to k (k stays
// committed-but-unmaterialized, or aborted-unresolved, until resolved lazily
// or by a later recover step).
var Faults = []string{"", "", "", "", "",
	"crash:coord.after-freeze", "crash:coord.after-prepare", "crash:coord.decide.before-commit",
	"crash:coord.after-decide", "crash:part.apply.after-first-table", "crash:part.prepare.before-commit",
	"crash:coord.after-resolve", "crash:part.cleanup.before-delete",
	"lose:a", "lose:b", "lose:c", "unresolved:a", "unresolved:b", "unresolved:c", "unresolved:c"}

type Step struct {
	Kind   string
	Trace  int
	Target string
	DB     string
	Branch string
	Stmts  []string
	Commit bool
	Fault  string
	Back   int
}

func (s Step) String() string {
	switch s.Kind {
	case SBegin:
		return fmt.Sprintf("begin t%d on %s", s.Trace, s.Target)
	case SOp:
		end := "ROLLBACK"
		if s.Commit {
			end = "COMMIT"
		}
		return fmt.Sprintf("t%d@%s: %s; %s", s.Trace, s.DB, strings.Join(s.Stmts, "; "), end)
	case SCrashOp:
		return fmt.Sprintf("t%d@%s: participant crash", s.Trace, s.DB)
	case SOrd:
		return fmt.Sprintf("ordinary %s@%s: %s", s.Branch, s.DB, s.Stmts[0])
	case SAbort:
		return fmt.Sprintf("abort t%d", s.Trace)
	case SFinalize:
		return fmt.Sprintf("finalize t%d fault=%q", s.Trace, s.Fault)
	case SObserve:
		return fmt.Sprintf("observe W-%d", s.Back)
	}
	return s.Kind
}

func (c *Case) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "case %d:\n", c.Seed)
	for i, s := range c.Steps {
		fmt.Fprintf(&b, "  %2d %s\n", i, s)
	}
	return b.String()
}

// Variant tunes the generator.
type Variant struct {
	Name      string
	Traces    int     // max traces per case
	WriteFrac float64 // share of write statements in operations
	OrdFrac   float64 // probability of an ordinary write between steps
	FaultFrac float64 // probability that a finalization meets a fault
	SameDBs   bool    // traces concentrate on the same databases (conflicts)
}

var Variants = map[string]Variant{
	"default":  {Name: "default", Traces: 3, WriteFrac: 0.6, OrdFrac: 0.15, FaultFrac: 0.35},
	"conflict": {Name: "conflict", Traces: 4, WriteFrac: 0.7, OrdFrac: 0.25, FaultFrac: 0.2, SameDBs: true},
	"faults":   {Name: "faults", Traces: 3, WriteFrac: 0.6, OrdFrac: 0.1, FaultFrac: 0.9},
}

func pick[T any](r *rand.Rand, xs []T) T { return xs[r.Intn(len(xs))] }

// stmt returns a random statement of database db.
func stmt(r *rand.Rand, db string, write bool) string {
	k := 1 + r.Intn(3)
	nk := 100 + r.Intn(6) // keys traces may insert and delete (seed rows are never deleted)
	switch db {
	case "a":
		if !write {
			return pick(r, []string{
				"SELECT * FROM hotels ORDER BY hotel_id",
				"SELECT COUNT(*), SUM(stars) FROM hotels",
				fmt.Sprintf("SELECT name, stars FROM hotels WHERE hotel_id = %d", k),
				"SELECT stars, COUNT(*) FROM hotels GROUP BY stars ORDER BY stars",
			})
		}
		return pick(r, []string{
			fmt.Sprintf("UPDATE hotels SET stars = stars + 1 WHERE hotel_id = %d", k),
			fmt.Sprintf("UPDATE hotels SET name = 'h%d' WHERE hotel_id = %d", r.Intn(50), k),
			fmt.Sprintf("INSERT INTO hotels VALUES (%d, 'n%d', %d)", nk, r.Intn(9), 1+r.Intn(5)),
			fmt.Sprintf("DELETE FROM hotels WHERE hotel_id = %d", nk),
			fmt.Sprintf("UPDATE hotels SET stars = stars - 1 WHERE stars > %d", 2+r.Intn(4)),
		})
	case "b":
		if !write {
			return pick(r, []string{
				"SELECT * FROM prices ORDER BY hotel_id",
				"SELECT SUM(amount) FROM prices",
				fmt.Sprintf("SELECT amount FROM prices WHERE hotel_id = %d", k),
			})
		}
		return pick(r, []string{
			fmt.Sprintf("UPDATE prices SET amount = amount + %d WHERE hotel_id = %d", 1+r.Intn(20), k),
			fmt.Sprintf("INSERT INTO prices (hotel_id, amount) VALUES (%d, %d)", nk, 10*r.Intn(30)),
			fmt.Sprintf("DELETE FROM prices WHERE hotel_id = %d", nk),
			fmt.Sprintf("UPDATE prices SET currency = '%s' WHERE amount > %d", pick(r, []string{"USD", "EUR", "GBP"}), 50*r.Intn(5)),
		})
	default:
		if !write {
			return pick(r, []string{
				"SELECT * FROM rooms ORDER BY room_id",
				fmt.Sprintf("SELECT COUNT(*) FROM rooms WHERE hotel_id = %d AND booked = 0", k),
				"SELECT hotel_id, SUM(booked) FROM rooms GROUP BY hotel_id ORDER BY hotel_id",
			})
		}
		return pick(r, []string{
			fmt.Sprintf("UPDATE rooms SET booked = booked + 1 WHERE room_id = %d", pick(r, []int{10, 11, 20, 30})),
			fmt.Sprintf("UPDATE rooms SET booked = 0 WHERE hotel_id = %d", k),
			fmt.Sprintf("INSERT INTO rooms (room_id, hotel_id, number) VALUES (%d, %d, %d)", nk, k, 100*k+1+r.Intn(3)),
			fmt.Sprintf("DELETE FROM rooms WHERE room_id = %d", nk),
			fmt.Sprintf("UPDATE rooms SET number = %d WHERE room_id = %d", 100*k+1+r.Intn(3), nk),
		})
	}
}

// ordStmt is an ordinary write: it always changes at least one row (seed
// rows are never deleted), so it always commits a revision.
func ordStmt(r *rand.Rand, db string) string {
	switch db {
	case "a":
		return "UPDATE hotels SET stars = stars + 1"
	case "b":
		return fmt.Sprintf("UPDATE prices SET amount = amount + %d", 1+r.Intn(9))
	}
	return "UPDATE rooms SET booked = booked + 1 WHERE room_id < 100"
}

// Generate builds the case of seed.
func Generate(seed int64, v Variant) *Case {
	r := rand.New(rand.NewSource(seed))
	c := &Case{Seed: seed}
	n := 1 + r.Intn(v.Traces)
	type tst struct {
		target string
		dbs    []string
		ops    int
		done   bool
	}
	ts := make([]*tst, n)
	started := 0
	open := func() []int {
		var out []int
		for i := 0; i < started; i++ {
			if !ts[i].done {
				out = append(out, i)
			}
		}
		return out
	}
	maybeOrd := func() {
		if r.Float64() < v.OrdFrac {
			c.Steps = append(c.Steps, Step{Kind: SOrd, DB: pick(r, DBs), Branch: pick(r, []string{"base", "f", "f", "g"}), Stmts: []string{ordStmt(r, pick(r, DBs))}})
			last := &c.Steps[len(c.Steps)-1]
			last.Stmts[0] = ordStmt(r, last.DB)
		}
	}
	for guard := 0; guard < 200; guard++ {
		live := open()
		if started == n && len(live) == 0 {
			break
		}
		switch {
		case started < n && (len(live) == 0 || r.Float64() < 0.3):
			t := &tst{target: "f"}
			if r.Float64() < 0.25 {
				t.target = "g"
			}
			k := 1 + r.Intn(3)
			if v.SameDBs {
				k = 2 + r.Intn(2)
			}
			for _, i := range r.Perm(3)[:k] {
				t.dbs = append(t.dbs, DBs[i])
			}
			ts[started] = t
			c.Steps = append(c.Steps, Step{Kind: SBegin, Trace: started, Target: t.target})
			started++
		default:
			i := pick(r, live)
			t := ts[i]
			x := r.Float64()
			switch {
			case t.ops >= 2 && x < 0.35 || t.ops >= 6:
				f := ""
				if r.Float64() < v.FaultFrac {
					f = pick(r, Faults[5:])
				}
				if r.Float64() < 0.06 {
					c.Steps = append(c.Steps, Step{Kind: SAbort, Trace: i})
				}
				c.Steps = append(c.Steps, Step{Kind: SFinalize, Trace: i, Fault: f})
				t.done = true
				if r.Float64() < 0.15 { // a late operation after finalization
					db := pick(r, t.dbs)
					c.Steps = append(c.Steps, Step{Kind: SOp, Trace: i, DB: db, Stmts: []string{stmt(r, db, false)}, Commit: true})
				}
			case x < 0.04:
				c.Steps = append(c.Steps, Step{Kind: SCrashOp, Trace: i, DB: pick(r, t.dbs)})
				t.ops++
			default:
				db := pick(r, t.dbs)
				st := Step{Kind: SOp, Trace: i, DB: db, Commit: r.Float64() < 0.85}
				for j := 1 + r.Intn(3); j > 0; j-- {
					st.Stmts = append(st.Stmts, stmt(r, db, r.Float64() < v.WriteFrac))
				}
				c.Steps = append(c.Steps, st)
				t.ops++
			}
		}
		maybeOrd()
		if r.Float64() < 0.12 {
			c.Steps = append(c.Steps, Step{Kind: SObserve, Back: r.Intn(3)})
		}
	}
	c.Steps = append(c.Steps, Step{Kind: SRecover}, Step{Kind: SObserve, Back: 0}, Step{Kind: SObserve, Back: 1 + r.Intn(3)})
	return c
}
