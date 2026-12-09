// Package tracetest validates trace-scoped branching differentially: every
// generated trace runs through BranchMySQL (proxy + coordinator) and through
// an independent oracle made of ordinary MySQL databases, and the two are
// compared. See docs/TRACE_CORRECTNESS.md and REPORT-trace-poc.md.
package tracetest

import (
	"fmt"
	"math/rand"
	"strings"
)

// Schema of the generated workloads (branched in BranchMySQL, plain in the oracle).
var Schema = []string{
	`CREATE TABLE hotels (hotel_id INT PRIMARY KEY, name VARCHAR(20) NOT NULL, price INT NOT NULL)`,
	`CREATE TABLE rooms (room_id INT PRIMARY KEY, hotel_id INT NOT NULL, number INT NOT NULL, price INT NOT NULL,
		available TINYINT NOT NULL DEFAULT 1, UNIQUE KEY hotel_number (hotel_id, number),
		CONSTRAINT rooms_hotel FOREIGN KEY (hotel_id) REFERENCES hotels (hotel_id))`,
	`CREATE TABLE notes (id INT PRIMARY KEY, hotel_id INT NULL, txt VARCHAR(20) NULL,
		CONSTRAINT notes_hotel FOREIGN KEY (hotel_id) REFERENCES hotels (hotel_id) ON DELETE CASCADE)`,
}

// Tables in dependency order (parents first), with their primary keys.
var Tables = []struct{ Name, PK, Cols string }{
	{"hotels", "hotel_id", "hotel_id, name, price"},
	{"rooms", "room_id", "room_id, hotel_id, number, price, available"},
	{"notes", "id", "id, hotel_id, txt"},
}

// Base is the state of shared integration at the start of every case.
var Base = []string{
	`INSERT INTO hotels VALUES (1, 'Grand', 100), (2, 'Budget', 50), (3, 'Inn', 70)`,
	`INSERT INTO rooms VALUES (1, 1, 1, 30, 1), (2, 1, 2, 50, 1), (3, 1, 3, 20, 0), (4, 2, 1, 40, 1), (5, 2, 2, 10, 1), (6, 3, 1, 60, 1)`,
	`INSERT INTO notes VALUES (1, 1, 'view'), (2, 2, 'quiet'), (3, NULL, 'misc')`,
}

// Stmt is one generated statement.
type Stmt struct {
	SQL     string
	Ordered bool // the result order is specified (top-level ORDER BY)
	Read    bool // returns rows
}

// Op is a block run by one participant: a single autocommit statement, or a
// local transaction ending in COMMIT or ROLLBACK.
type Op struct {
	Trace       int // index into Case.Traces
	Participant int // index into the trace's participants
	Stmts       []Stmt
	Tx          bool
	Rollback    bool
}

// TraceSpec is one trace of a case.
type TraceSpec struct {
	Roles []string // per participant: "aware" or "legacy"
}

// Case is one self-contained differential test.
type Case struct {
	Seed         int64
	SharedSetup  []string // ordinary writes to shared integration
	Nested       bool     // the target is a child of a parent feature branch
	ParentSetup  []string // writes to the parent feature branch (nested)
	TargetSetup  []string // writes to the target branch before the traces start
	Traces       []TraceSpec
	Ops          []Op
	DuringWrites []string // ordinary writes to the target branch while the traces run (after DuringAt ops)
	DuringAt     int
	FinalOrder   []int // order in which traces are finalized
}

func (c *Case) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "case seed=%d nested=%v\n", c.Seed, c.Nested)
	for _, s := range c.SharedSetup {
		fmt.Fprintf(&b, "  shared: %s\n", s)
	}
	for _, s := range c.ParentSetup {
		fmt.Fprintf(&b, "  parent: %s\n", s)
	}
	for _, s := range c.TargetSetup {
		fmt.Fprintf(&b, "  target: %s\n", s)
	}
	for i, t := range c.Traces {
		fmt.Fprintf(&b, "  trace %d participants %v\n", i, t.Roles)
	}
	for i, o := range c.Ops {
		if i == c.DuringAt {
			for _, s := range c.DuringWrites {
				fmt.Fprintf(&b, "  ordinary write to target: %s\n", s)
			}
		}
		kind := "stmt"
		if o.Tx {
			kind = "tx/commit"
			if o.Rollback {
				kind = "tx/rollback"
			}
		}
		fmt.Fprintf(&b, "  op %d: trace %d participant %d (%s) %s\n", i, o.Trace, o.Participant, c.Traces[o.Trace].Roles[o.Participant], kind)
		for _, s := range o.Stmts {
			fmt.Fprintf(&b, "      %s\n", s.SQL)
		}
	}
	fmt.Fprintf(&b, "  finalize order %v\n", c.FinalOrder)
	return b.String()
}

// Knobs of the generator.
type Knobs struct {
	MaxOps        int
	MaxTxStmts    int
	PSetupShared  float64 // probability of each extra shared write
	PDiverge      float64 // probability that the target diverges from shared
	PNested       float64
	PTwoTraces    float64
	PDuringWrite  float64
	PLegacy       float64 // probability that a participant is legacy
	PWrite        float64 // probability that a statement writes
	PTx           float64
	PRollback     float64
	NarrowDiverge bool // diverge only rows/tables the workload is unlikely to touch
}

// DefaultKnobs mixes compatible and incompatible workloads.
var DefaultKnobs = Knobs{MaxOps: 8, MaxTxStmts: 3, PSetupShared: 0.5, PDiverge: 0.6, PNested: 0.15,
	PTwoTraces: 0.15, PDuringWrite: 0.08, PLegacy: 0.5, PWrite: 0.45, PTx: 0.3, PRollback: 0.25}

type gen struct{ r *rand.Rand }

func (g gen) pick(xs ...string) string { return xs[g.r.Intn(len(xs))] }
func (g gen) n(lo, hi int) int         { return lo + g.r.Intn(hi-lo+1) }

func (g gen) room() int   { return g.n(1, 8) }
func (g gen) hotel() int  { return g.n(1, 4) }
func (g gen) price() int  { return 10 * g.n(1, 7) }
func (g gen) number() int { return g.n(1, 3) }

func (g gen) read() Stmt {
	switch g.r.Intn(9) {
	case 0:
		return Stmt{SQL: fmt.Sprintf("SELECT room_id, price, available FROM rooms WHERE room_id = %d", g.room()), Read: true}
	case 1:
		return Stmt{SQL: fmt.Sprintf("SELECT room_id, number FROM rooms WHERE hotel_id = %d ORDER BY room_id", g.hotel()), Read: true, Ordered: true}
	case 2:
		return Stmt{SQL: fmt.Sprintf("SELECT room_id FROM rooms WHERE price < %d", g.price()), Read: true}
	case 3:
		return Stmt{SQL: fmt.Sprintf("SELECT hotel_id, COUNT(*), SUM(price) FROM rooms WHERE available = %d GROUP BY hotel_id", g.n(0, 1)), Read: true}
	case 4:
		return Stmt{SQL: fmt.Sprintf("SELECT r.room_id, h.name, r.price + h.price FROM rooms r JOIN hotels h ON h.hotel_id = r.hotel_id WHERE r.price BETWEEN %d AND %d ORDER BY r.room_id", g.price(), g.price()+30), Read: true, Ordered: true}
	case 5:
		return Stmt{SQL: "SELECT available, COUNT(*) FROM rooms GROUP BY available", Read: true}
	case 6:
		return Stmt{SQL: fmt.Sprintf("SELECT name FROM hotels WHERE price >= %d ORDER BY price, hotel_id", g.n(4, 11)*10), Read: true, Ordered: true}
	case 7:
		return Stmt{SQL: fmt.Sprintf("SELECT h.hotel_id, COUNT(n.id) FROM hotels h LEFT JOIN notes n ON n.hotel_id = h.hotel_id WHERE h.hotel_id <= %d GROUP BY h.hotel_id", g.hotel()), Read: true}
	default:
		return Stmt{SQL: fmt.Sprintf("SELECT price FROM rooms WHERE hotel_id = %d", g.hotel()), Read: true} // duplicates possible
	}
}

func (g gen) write() Stmt {
	var s string
	switch g.r.Intn(16) {
	case 0:
		s = fmt.Sprintf("UPDATE rooms SET price = price + %d WHERE room_id = %d", g.n(1, 3)*5, g.room())
	case 1:
		s = fmt.Sprintf("UPDATE rooms SET available = 1 - available WHERE price < %d", g.price())
	case 2:
		s = fmt.Sprintf("UPDATE hotels SET price = price * 2 WHERE hotel_id = %d", g.hotel())
	case 3:
		s = fmt.Sprintf("DELETE FROM rooms WHERE room_id = %d", g.room())
	case 4:
		s = fmt.Sprintf("DELETE FROM rooms WHERE price > %d AND hotel_id = %d", g.price(), g.hotel())
	case 5, 6:
		s = fmt.Sprintf("INSERT INTO rooms VALUES (%d, %d, %d, %d, 1)", g.room(), g.hotel(), g.number(), g.price())
	case 7:
		s = fmt.Sprintf("INSERT INTO hotels VALUES (%d, '%s', %d)", g.hotel(), g.pick("Alpha", "Beta", "Grand"), g.price())
	case 8:
		s = fmt.Sprintf("DELETE FROM hotels WHERE hotel_id = %d", g.hotel())
	case 9:
		s = fmt.Sprintf("UPDATE rooms SET number = %d WHERE room_id = %d", g.number(), g.room())
	case 10:
		s = fmt.Sprintf("UPDATE rooms SET price = %d WHERE room_id = %d", g.price(), g.room())
	case 11:
		s = fmt.Sprintf("INSERT INTO notes VALUES (%d, %d, '%s')", g.n(1, 5), g.hotel(), g.pick("a", "b"))
	case 13:
		// Notes differ between branches by id only (inserted with ids 1-5
		// and texts a/b): identity-only differences.
		s = fmt.Sprintf("UPDATE notes SET txt = 'c' WHERE txt = '%s'", g.pick("a", "b"))
	case 14:
		s = fmt.Sprintf("DELETE FROM notes WHERE hotel_id = %d AND txt = '%s'", g.hotel(), g.pick("a", "b"))
	case 15:
		s = fmt.Sprintf("UPDATE notes SET hotel_id = %d WHERE txt = 'a' AND hotel_id IS NOT NULL", g.hotel())
	default:
		s = fmt.Sprintf("UPDATE hotels SET name = '%s' WHERE price > %d", g.pick("X", "Y"), g.price()+20)
	}
	return Stmt{SQL: s}
}

func (g gen) stmt(pWrite float64) Stmt {
	if g.r.Float64() < pWrite {
		return g.write()
	}
	return g.read()
}

// narrowWrite changes something the workload rarely reads: notes 4/5 or a
// room in hotel 4.
func (g gen) narrowWrite() string {
	if g.r.Intn(2) == 0 {
		return fmt.Sprintf("INSERT INTO notes VALUES (%d, NULL, 'far')", g.n(4, 5))
	}
	return "INSERT INTO hotels VALUES (4, 'Far', 90)"
}

// Generate builds the case of a seed.
func Generate(seed int64, k Knobs) *Case {
	g := gen{rand.New(rand.NewSource(seed))}
	c := &Case{Seed: seed}
	for g.r.Float64() < k.PSetupShared && len(c.SharedSetup) < 3 {
		c.SharedSetup = append(c.SharedSetup, g.write().SQL)
	}
	c.Nested = g.r.Float64() < k.PNested
	if c.Nested {
		for i := g.n(0, 2); i > 0; i-- {
			c.ParentSetup = append(c.ParentSetup, g.write().SQL)
		}
	}
	if g.r.Float64() < k.PDiverge {
		for i := g.n(1, 3); i > 0; i-- {
			if k.NarrowDiverge || g.r.Intn(4) == 0 {
				c.TargetSetup = append(c.TargetSetup, g.narrowWrite())
			} else {
				c.TargetSetup = append(c.TargetSetup, g.write().SQL)
			}
		}
	}
	nTraces := 1
	if g.r.Float64() < k.PTwoTraces {
		nTraces = 2
	}
	for i := 0; i < nTraces; i++ {
		var roles []string
		for j := g.n(1, 3); j > 0; j-- {
			if g.r.Float64() < k.PLegacy {
				roles = append(roles, "legacy")
			} else {
				roles = append(roles, "aware")
			}
		}
		c.Traces = append(c.Traces, TraceSpec{Roles: roles})
	}
	for i := g.n(1, k.MaxOps); i > 0; i-- {
		ti := g.r.Intn(nTraces)
		op := Op{Trace: ti, Participant: g.r.Intn(len(c.Traces[ti].Roles))}
		if g.r.Float64() < k.PTx {
			op.Tx = true
			op.Rollback = g.r.Float64() < k.PRollback
			for j := g.n(1, k.MaxTxStmts); j > 0; j-- {
				op.Stmts = append(op.Stmts, g.stmt(k.PWrite))
			}
		} else {
			op.Stmts = []Stmt{g.stmt(k.PWrite)}
		}
		c.Ops = append(c.Ops, op)
	}
	c.DuringAt = -1
	if g.r.Float64() < k.PDuringWrite {
		c.DuringAt = g.r.Intn(len(c.Ops) + 1)
		// Always a change: the target branch definitely advances.
		c.DuringWrites = []string{"INSERT INTO notes VALUES (9, NULL, 'during')"}
	}
	c.FinalOrder = g.r.Perm(nTraces)
	return c
}
