// Package distmodel is an explicit-state model checker for the distributed
// trace protocol of docs/DIST_PROTOCOL.md. It shares no code with the
// implementation: it models the protocol's rules (§4) over an abstract state
// (one target branch, one or two keys per database, values that record which
// writes they include) and explores every interleaving breadth-first, so a
// violation comes with a shortest counterexample.
//
// Messages are modelled by the freedom of the scheduler: prepare can be
// delivered any number of times, at any time after the freeze, with or
// without its acknowledgement reaching the coordinator (loss, duplication,
// delay, reordering); resolve is a pull and can run any number of times; a
// crashed coordinator or proxy is a step not taken, and recovery is the same
// steps taken later.
package distmodel

import (
	"fmt"
	"strings"
)

const (
	MaxDB  = 3
	MaxT   = 2
	MaxRev = 6
	Unb    = int8(100) // no upper revision bound
)

// Global (coordinator store) trace states.
const (
	TNone int8 = iota
	TActive
	TPreparing
	TCommitted
	TAborted
)

// Local sub-trace states.
const (
	SNone int8 = iota
	SActive
	SPrepared
	SCommitted
	SAborted
)

// Revision kinds.
const (
	RNone int8 = iota
	ROrd
	RTrace
	RHole
)

// Enlistment / vote of a database, as recorded in the coordinator store.
const (
	ENot int8 = iota
	EEnlisted
	EYes
	ENo
)

// Rev is one revision of B@k. K1/K2 are the values of the two keys it writes
// (-1: not written). A value is a bit set of the writes it includes: bit t
// for trace t, bit 2+i for ordinary transaction i (all writes are
// read-modify-write), so lost updates and partial visibility show as
// missing bits.
type Rev struct {
	Kind, ID, K1, K2 int8
	Mat              bool // trace revision: materialized (rows copied into B@k)
}

// Sub is a trace's local sub-trace on one database.
type Sub struct {
	St, Fork, R, WsK1         int8
	Ws, Written, Dead, Failed bool // workspace present, op done, dead crash guard, open refused
}

// DB is one participant database (its view of target branch B).
type DB struct {
	Head, Pending, PendT, Epoch int8
	Revs                        [MaxRev + 1]Rev
	Sub                         [MaxT]Sub
	Cache                       [MaxT]int8 // proxy decision cache: 0 none, else 1 + W at which "undecided" was read
}

// Tr is a trace's global record.
type Tr struct {
	St, G, S0         int8
	AbortReq, Flipped bool
	Enl               [MaxDB]int8
}

// Ord is the ordinary (untraced) writer of B on the configured database.
type Ord struct{ St, Epoch, R1, R2, N int8 }

// Obs is an observer reading every database in turn: a lookup step (branch
// row + decision) then a data step, interleaved with everything else.
type Obs struct {
	Started             bool
	S, Next, Phase      int8
	Mode, Bound, OT, OR int8 // chain of the database being read: 1 bounded, 2 overlay
	Seen                uint8
}

type State struct {
	W      int8
	D      [MaxDB]DB
	T      [MaxT]Tr
	O      Ord
	SO, LO Obs // snapshot observer, latest observer
}

// Config is a scenario.
type Config struct {
	Name      string
	NDB       int
	Touch     []uint8 // per trace: databases it touches
	OrdDB     int     // database of the ordinary writer, -1 none
	NOrd      int
	SnapObs   bool
	LatestObs bool
	Cache     bool // proxies cache "undecided" answers
	Crash     bool // participants may die inside a local transaction
	AbortReq  bool // the gateway may request an abort at any time
	LostAck   bool // prepare acknowledgements may be lost (vote not recorded)
}

// Mut disables (or breaks) one protocol rule each.
type Mut struct {
	NoPendingCheck       bool // a: ordinary writes ignore dist_pending (write refusal and commit check)
	NoCommitPendingCheck bool // a': only the commit-time dist_pending check is dropped
	NoEpochCheck         bool // b: ordinary commit ignores dist_epoch
	ObsLatestDecision    bool // c: snapshot observer ignores S (uses latest decisions)
	StaleCache           bool // d: cached "undecided" reused for any snapshot / latest
	PrematureCleanup     bool // e: workspace deleted once committed, before materialization
	DecideNoVotes        bool // f: commit without every participant's vote
	EnlistAfterFreeze    bool // g: no admission freeze
	Unconditional        bool // h: decision transition not conditional on PREPARING
	TrustPush            bool // i: participant applies a pushed (stale) decision message
	NoValidation         bool // j: prepare skips first-committer validation
	OverlayUnbounded     bool // k: overlay reads B@k without the <= R bound
	NoDoom               bool // l: open does not refuse after a trace with g > S0
	IgnoreDeadGuard      bool // m: prepare ignores a dead crash guard
	ForkAtHead           bool // n: fork includes an undecided reservation
	SnapNoHeadPin        bool // o: snapshot read with no pending reservation is unbounded
}

type Model struct {
	Cfg Config
	Mut Mut
}

func bit(t int) int8  { return 1 << t }
func bitO(i int) int8 { return 1 << (2 + i) }

func min8(a, b int8) int8 {
	if a < b {
		return a
	}
	return b
}

// vis returns the value of key (1 or 2) of B@k read with own revisions
// <= bound: the newest materialized revision writing it; 0 initially.
// Holes and unmaterialized reservations have no rows.
func vis(d *DB, bound int8, key int) int8 {
	top := min8(d.Head, bound)
	for r := top; r >= 1; r-- {
		rv := &d.Revs[r]
		if (rv.Kind == ROrd || rv.Kind == RTrace) && rv.Mat {
			v := rv.K1
			if key == 2 {
				v = rv.K2
			}
			if v >= 0 {
				return v
			}
		}
	}
	return 0
}

func (m *Model) initial() State {
	var s State
	for k := range s.D {
		for r := range s.D[k].Revs {
			s.D[k].Revs[r].K1, s.D[k].Revs[r].K2 = -1, -1
		}
	}
	s.SO.OT, s.LO.OT = -1, -1
	return s
}

func (m *Model) touches(t, k int) bool { return m.Cfg.Touch[t]&(1<<k) != 0 }

// ---------------------------------------------------------------------------
// Actions. Each returns whether it applied and a violation found while
// applying it ("" if none).

func (m *Model) create(s *State, t int) bool {
	if s.T[t].St != TNone {
		return false
	}
	s.T[t].St, s.T[t].S0 = TActive, s.W
	return true
}

// enlist: write-ahead enlistment in K, under the trace lock.
func (m *Model) enlist(s *State, t, k int) bool {
	tr := &s.T[t]
	if !m.touches(t, k) || tr.Enl[k] != ENot || tr.St == TNone {
		return false
	}
	if !m.Mut.EnlistAfterFreeze && (tr.St != TActive || tr.AbortReq) {
		return false
	}
	tr.Enl[k] = EEnlisted
	return true
}

// resolveLocal applies decision dec to the sub-trace of t on k (§4.5).
func (m *Model) resolveLocal(s *State, t, k int, dec int8) string {
	d := &s.D[k]
	sb := &d.Sub[t]
	switch sb.St {
	case SActive:
		if dec == TAborted {
			sb.St = SAborted
		}
	case SPrepared:
		rv := &d.Revs[sb.R]
		viol := ""
		if dec == TCommitted {
			rv.Mat = true
			rv.K1, rv.K2 = -1, -1
			if sb.Written {
				if sb.Ws {
					rv.K1 = sb.WsK1
				} else {
					viol = fmt.Sprintf("db%d: trace %d materialized after its workspace was deleted (committed rows lost)", k, t)
				}
			}
			sb.St = SCommitted
		} else {
			rv.Kind = RHole
			sb.St = SAborted
		}
		if d.Pending == sb.R {
			d.Pending, d.PendT = 0, 0
		}
		d.Epoch++
		return viol
	}
	return ""
}

// open creates the local sub-trace (§4.2.3).
func (m *Model) open(s *State, t, k int) (bool, string) {
	tr := &s.T[t]
	d := &s.D[k]
	sb := &d.Sub[t]
	if tr.Enl[k] == ENot || sb.St != SNone || sb.Failed {
		return false, ""
	}
	viol := ""
	if d.Pending != 0 {
		u := int(d.PendT)
		if st := s.T[u].St; st == TCommitted || st == TAborted {
			viol = m.resolveLocal(s, u, k, st)
		}
	}
	if !m.Mut.NoDoom {
		for r := int8(1); r <= d.Head; r++ {
			rv := &d.Revs[r]
			if rv.Kind == RTrace && rv.Mat && s.T[rv.ID].G > tr.S0 {
				sb.Failed = true
				tr.AbortReq = true // the proxy requests a global abort
				return true, viol
			}
		}
	}
	fork := d.Head
	if d.Pending != 0 && !m.Mut.ForkAtHead {
		fork = d.Pending - 1
	}
	*sb = Sub{St: SActive, Fork: fork, Ws: true}
	// The trace's view of k must contain exactly the traces with g <= S0.
	v := vis(d, fork, 1)
	for u := range m.Cfg.Touch {
		if u == t || !d.Sub[u].Written {
			continue
		}
		exp := s.T[u].St == TCommitted && s.T[u].G <= tr.S0
		if (v&bit(u) != 0) != exp && viol == "" {
			viol = fmt.Sprintf("trace %d's workspace on db%d includes trace %d = %v, expected %v (inconsistent trace snapshot)", t, k, u, !exp, exp)
		}
	}
	return true, viol
}

func (m *Model) op(s *State, t, k int) bool {
	d := &s.D[k]
	sb := &d.Sub[t]
	if sb.St != SActive || sb.Written || sb.Dead {
		return false
	}
	sb.Written = true
	sb.WsK1 = vis(d, sb.Fork, 1) | bit(t)
	return true
}

func (m *Model) crash(s *State, t, k int) bool {
	sb := &s.D[k].Sub[t]
	if !m.Cfg.Crash || sb.St != SActive || sb.Dead || sb.Written {
		return false
	}
	sb.Dead = true
	return true
}

func (m *Model) freeze(s *State, t int) bool {
	tr := &s.T[t]
	if tr.St != TActive {
		return false
	}
	if tr.AbortReq {
		tr.St = TAborted
	} else {
		tr.St = TPreparing
	}
	return true
}

// prepareLocal is the local prepare transaction (§4.3.2); it returns the vote.
func (m *Model) prepareLocal(s *State, t, k int) bool {
	d := &s.D[k]
	sb := &d.Sub[t]
	switch sb.St {
	case SNone:
		sb.St = SAborted // tombstone: the enlisted operation never opened it
		return false
	case SPrepared, SCommitted:
		return true
	case SAborted:
		return false
	}
	if sb.Dead && !m.Mut.IgnoreDeadGuard {
		sb.St = SAborted
		return false
	}
	if d.Pending != 0 {
		sb.St = SAborted
		return false
	}
	if !m.Mut.NoValidation {
		for r := sb.Fork + 1; r <= d.Head; r++ {
			if d.Revs[r].Kind != RHole {
				sb.St = SAborted
				return false
			}
		}
	}
	d.Head++
	if d.Head > MaxRev {
		panic("revision bound exceeded")
	}
	d.Revs[d.Head] = Rev{Kind: RTrace, ID: int8(t), K1: -1, K2: -1}
	d.Pending, d.PendT = d.Head, int8(t)
	d.Epoch++
	sb.R, sb.St = d.Head, SPrepared
	return true
}

// prepare delivers a prepare message after the freeze; rec: the vote reaches K.
func (m *Model) prepare(s *State, t, k int, rec bool) bool {
	tr := &s.T[t]
	if tr.St == TNone || tr.St == TActive || tr.Enl[k] == ENot {
		return false
	}
	before := *s
	yes := m.prepareLocal(s, t, k)
	if rec && tr.Enl[k] == EEnlisted {
		if yes {
			tr.Enl[k] = EYes
		} else {
			tr.Enl[k] = ENo
		}
	}
	return *s != before
}

func (m *Model) decided(st int8) bool { return st == TCommitted || st == TAborted }

func (m *Model) decideCommit(s *State, t int) bool {
	tr := &s.T[t]
	if !(tr.St == TPreparing || m.Mut.Unconditional && m.decided(tr.St)) || tr.AbortReq {
		return false
	}
	for k := 0; k < m.Cfg.NDB; k++ {
		e := tr.Enl[k]
		if e == ENo || e == EEnlisted && !m.Mut.DecideNoVotes {
			return false
		}
	}
	s.W++
	if tr.St == TAborted || tr.St == TCommitted && tr.G != s.W {
		tr.Flipped = true
	}
	tr.St, tr.G = TCommitted, s.W
	return true
}

func (m *Model) decideAbort(s *State, t int) bool {
	tr := &s.T[t]
	if !(tr.St == TPreparing || m.Mut.Unconditional && tr.St == TCommitted) {
		return false
	}
	if tr.St == TCommitted {
		tr.Flipped = true
	}
	tr.St = TAborted
	return true
}

func (m *Model) abortReq(s *State, t int) bool {
	tr := &s.T[t]
	if !m.Cfg.AbortReq || tr.St == TNone || tr.AbortReq {
		return false
	}
	tr.AbortReq = true
	return true
}

func (m *Model) settle(s *State, t int) bool {
	tr := &s.T[t]
	if !tr.AbortReq || (tr.St != TActive && tr.St != TPreparing) {
		return false
	}
	tr.St = TAborted
	return true
}

// resolve: the participant reads d(t) from K and applies it.
func (m *Model) resolve(s *State, t, k int) (bool, string) {
	st := s.T[t].St
	sb := &s.D[k].Sub[t]
	if !(sb.St == SPrepared && m.decided(st) || sb.St == SActive && st == TAborted) {
		return false, ""
	}
	return true, m.resolveLocal(s, t, k, st)
}

// staleAbort: a stale coordinator's ABORT message, trusted (mutant i only).
func (m *Model) staleAbort(s *State, t, k int) (bool, string) {
	if !m.Mut.TrustPush || s.D[k].Sub[t].St != SPrepared {
		return false, ""
	}
	return true, m.resolveLocal(s, t, k, TAborted)
}

func (m *Model) cleanup(s *State, t, k int) bool {
	sb := &s.D[k].Sub[t]
	if !sb.Ws {
		return false
	}
	if !(sb.St == SCommitted || sb.St == SAborted || m.Mut.PrematureCleanup && s.T[t].St == TCommitted && sb.St == SPrepared) {
		return false
	}
	sb.Ws = false
	return true
}

func (m *Model) ordBegin(s *State) bool {
	o := &s.O
	if m.Cfg.OrdDB < 0 || o.St != 0 || int(o.N) >= m.Cfg.NOrd {
		return false
	}
	d := &s.D[m.Cfg.OrdDB]
	if d.Pending != 0 && !m.Mut.NoPendingCheck { // a write statement while a reservation is pending is refused
		return false
	}
	o.St, o.Epoch = 1, d.Epoch
	o.R1, o.R2 = vis(d, Unb, 1), vis(d, Unb, 2)
	return true
}

func (m *Model) ordCommit(s *State) bool {
	o := &s.O
	if m.Cfg.OrdDB < 0 || o.St != 1 {
		return false
	}
	d := &s.D[m.Cfg.OrdDB]
	ok := (m.Mut.NoPendingCheck || m.Mut.NoCommitPendingCheck || d.Pending == 0) && (m.Mut.NoEpochCheck || d.Epoch == o.Epoch)
	if ok {
		d.Head++
		if d.Head > MaxRev {
			panic("revision bound exceeded")
		}
		d.Revs[d.Head] = Rev{Kind: ROrd, ID: o.N, K1: o.R1 | bitO(int(o.N)), K2: o.R2 | bitO(int(o.N)), Mat: true}
	}
	o.St = 0
	o.N++
	return true
}

// lookup: read B@k's branch row and, if needed, the decision (§4.4).
func (m *Model) lookup(s *State, o *Obs, k int, snap bool) {
	d := &s.D[k]
	bound := Unb
	if snap && !m.Mut.SnapNoHeadPin {
		bound = d.Head
	}
	o.Mode, o.OT, o.OR = 1, -1, 0
	if d.Pending != 0 {
		u, R := int(d.PendT), d.Pending
		dec := TActive
		use := false
		if c := d.Cache[u]; c != 0 && m.Cfg.Cache {
			use = m.Mut.StaleCache || snap && o.S <= c-1
		}
		if !use {
			dec = s.T[u].St
			if !m.decided(dec) && m.Cfg.Cache {
				d.Cache[u] = s.W + 1
			}
		}
		visible := dec == TCommitted
		if visible && snap && !m.Mut.ObsLatestDecision && s.T[u].G > o.S {
			visible = false
		}
		if visible {
			o.Mode, o.OT, o.OR = 2, int8(u), R
			bound = min8(bound, R)
		} else {
			bound = min8(bound, R-1)
		}
	}
	if snap && !m.Mut.ObsLatestDecision {
		for r := int8(1); r <= d.Head; r++ {
			rv := &d.Revs[r]
			if rv.Kind == RTrace && rv.Mat && s.T[rv.ID].G > o.S {
				bound = min8(bound, r-1)
				break
			}
		}
	}
	o.Bound, o.Phase = bound, 1
}

// data: read both keys with the chain chosen by lookup, and check.
func (m *Model) data(s *State, o *Obs, k int, snap bool) string {
	d := &s.D[k]
	var k1, k2 int8
	if o.Mode == 2 {
		b := o.OR
		if m.Mut.OverlayUnbounded {
			b = Unb
		}
		sb := &d.Sub[o.OT]
		if sb.Ws && sb.Written {
			k1 = sb.WsK1
		} else {
			k1 = vis(d, b, 1)
		}
		k2 = vis(d, b, 2)
	} else {
		k1, k2 = vis(d, o.Bound, 1), vis(d, o.Bound, 2)
	}
	o.Next++
	o.Phase = 0
	who := "latest reader"
	if snap {
		who = fmt.Sprintf("snapshot observer (S=%d)", o.S)
	}
	for u := range m.Cfg.Touch {
		if !d.Sub[u].Written {
			continue
		}
		seen := k1&bit(u) != 0
		tr := &s.T[u]
		if snap {
			if exp := tr.St == TCommitted && tr.G <= o.S; seen != exp {
				return fmt.Sprintf("%s reads db%d: trace %d visible=%v, expected %v (atomic visibility / snapshot)", who, k, u, seen, exp)
			}
		} else {
			if seen && tr.St != TCommitted {
				return fmt.Sprintf("%s sees uncommitted trace %d on db%d", who, u, k)
			}
			if !seen && o.Seen&(1<<u) != 0 {
				return fmt.Sprintf("%s saw trace %d on an earlier database but not on db%d (partial visibility)", who, u, k)
			}
			if seen {
				o.Seen |= 1 << u
			}
		}
	}
	if k == m.Cfg.OrdDB {
		for i := 0; i < m.Cfg.NOrd; i++ {
			if (k1&bitO(i) != 0) != (k2&bitO(i) != 0) {
				return fmt.Sprintf("%s reads db%d: ordinary transaction %d partially visible (key1 %v, key2 %v)", who, k, i, k1&bitO(i) != 0, k2&bitO(i) != 0)
			}
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Invariants of every state.

func (m *Model) check(s *State) string {
	for t := range m.Cfg.Touch {
		tr := &s.T[t]
		if tr.Flipped {
			return fmt.Sprintf("trace %d: decision changed after it was recorded (irrevocable commit)", t)
		}
		for k := 0; k < m.Cfg.NDB; k++ {
			sb := &s.D[k].Sub[t]
			if tr.St == TCommitted && (tr.Enl[k] != ENot || sb.Written) && sb.St != SPrepared && sb.St != SCommitted {
				return fmt.Sprintf("trace %d committed but its participant db%d is not prepared (state %d): incomplete preparation", t, k, sb.St)
			}
			if tr.St == TCommitted && sb.Dead {
				return fmt.Sprintf("trace %d committed although its participant on db%d died inside a local transaction (the client saw a failure)", t, k)
			}
			if sb.St == SCommitted && tr.St != TCommitted {
				return fmt.Sprintf("db%d applied COMMITTED for trace %d whose decision is %d", k, t, tr.St)
			}
			if sb.St == SAborted && sb.R != 0 && tr.St == TCommitted {
				return fmt.Sprintf("db%d resolved prepared trace %d as ABORTED, but the decision is COMMITTED", k, t)
			}
		}
	}
	for k := 0; k < m.Cfg.NDB; k++ {
		d := &s.D[k]
		if d.Pending != 0 && d.Pending != d.Head {
			return fmt.Sprintf("db%d: a revision was committed above the pending reservation %d (J1)", k, d.Pending)
		}
		var p1, p2 int8
		var mats [MaxT]int
		for r := int8(1); r <= d.Head; r++ {
			rv := &d.Revs[r]
			if !rv.Mat {
				continue
			}
			if rv.Kind == RTrace {
				if mats[rv.ID]++; mats[rv.ID] > 1 {
					return fmt.Sprintf("db%d: trace %d materialized twice", k, rv.ID)
				}
				if s.T[rv.ID].St != TCommitted {
					return fmt.Sprintf("db%d: trace %d materialized but not committed", k, rv.ID)
				}
			}
			if rv.K1 >= 0 {
				if rv.K1&p1 != p1 {
					return fmt.Sprintf("db%d: revision %d (key1=%04b) lost writes of an earlier revision (key1=%04b): lost update", k, r, rv.K1, p1)
				}
				p1 = rv.K1
			}
			if rv.K2 >= 0 {
				if rv.K2&p2 != p2 {
					return fmt.Sprintf("db%d: revision %d lost writes of key2: lost update", k, r)
				}
				p2 = rv.K2
			}
		}
	}
	return ""
}

// drive runs the protocol's recovery to completion from s (no new work, no
// faults) and checks that it ends resolved: no stuck state.
func (m *Model) drive(s State) string {
	nt := len(m.Cfg.Touch)
	for round := 0; round < 12; round++ {
		if m.Cfg.OrdDB >= 0 && s.O.St == 1 {
			m.ordCommit(&s)
		}
		for t := 0; t < nt; t++ {
			if s.T[t].St == TNone {
				continue
			}
			m.settle(&s, t)
			m.freeze(&s, t)
			if s.T[t].St == TPreparing {
				for k := 0; k < m.Cfg.NDB; k++ {
					if s.T[t].Enl[k] != ENot {
						m.prepare(&s, t, k, true)
					}
				}
				if !m.decideCommit(&s, t) {
					m.decideAbort(&s, t)
				}
			}
			for k := 0; k < m.Cfg.NDB; k++ {
				if _, v := m.resolve(&s, t, k); v != "" {
					return "during recovery: " + v
				}
				m.cleanup(&s, t, k)
			}
		}
	}
	if v := m.check(&s); v != "" {
		return "after recovery: " + v
	}
	for t := 0; t < nt; t++ {
		if st := s.T[t].St; st != TNone && !m.decided(st) {
			return fmt.Sprintf("stuck: trace %d undecided after recovery", t)
		}
		for k := 0; k < m.Cfg.NDB; k++ {
			sb := &s.D[k].Sub[t]
			if sb.St == SActive || sb.St == SPrepared || sb.Ws {
				return fmt.Sprintf("stuck: trace %d on db%d not resolved and cleaned after recovery", t, k)
			}
		}
	}
	for k := 0; k < m.Cfg.NDB; k++ {
		if s.D[k].Pending != 0 {
			return fmt.Sprintf("stuck: db%d keeps a pending reservation after recovery", k)
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Exploration.

const (
	aCreate = iota
	aEnlist
	aOpen
	aOp
	aCrash
	aFreeze
	aPrep
	aPrepLostAck
	aDecideCommit
	aDecideAbort
	aAbortReq
	aSettle
	aResolve
	aStaleAbort
	aCleanup
	aOrdBegin
	aOrdCommit
	aSnapStart
	aSnapLookup
	aSnapData
	aLatLookup
	aLatData
)

var actNames = []string{"create", "enlist", "open", "op", "crash", "freeze", "prepare", "prepare(ack lost)",
	"decide-commit", "decide-abort", "abort-request", "settle-abort", "resolve", "stale-abort-msg", "cleanup",
	"ordinary-begin", "ordinary-commit", "snapshot", "snap-lookup", "snap-read", "latest-lookup", "latest-read"}

type act struct{ op, t, k int8 }

func (a act) String() string {
	n := actNames[a.op]
	switch a.op {
	case aCreate, aFreeze, aDecideCommit, aDecideAbort, aAbortReq, aSettle:
		return fmt.Sprintf("%s(X%d)", n, a.t)
	case aOrdBegin, aOrdCommit, aSnapStart:
		return n
	case aSnapLookup, aSnapData, aLatLookup, aLatData:
		return fmt.Sprintf("%s(db%d)", n, a.k)
	}
	return fmt.Sprintf("%s(X%d,db%d)", n, a.t, a.k)
}

func (m *Model) succ(s *State, emit func(act, State, string) bool) {
	nt := len(m.Cfg.Touch)
	try := func(a act, f func(*State) (bool, string)) bool {
		n := *s
		ok, v := f(&n)
		if !ok {
			return true
		}
		return emit(a, n, v)
	}
	b := func(f func(*State) bool) func(*State) (bool, string) {
		return func(n *State) (bool, string) { return f(n), "" }
	}
	for t := 0; t < nt; t++ {
		t := t
		T := int8(t)
		if !try(act{aCreate, T, 0}, b(func(n *State) bool { return m.create(n, t) })) ||
			!try(act{aFreeze, T, 0}, b(func(n *State) bool { return m.freeze(n, t) })) ||
			!try(act{aDecideCommit, T, 0}, b(func(n *State) bool { return m.decideCommit(n, t) })) ||
			!try(act{aDecideAbort, T, 0}, b(func(n *State) bool { return m.decideAbort(n, t) })) ||
			!try(act{aAbortReq, T, 0}, b(func(n *State) bool { return m.abortReq(n, t) })) ||
			!try(act{aSettle, T, 0}, b(func(n *State) bool { return m.settle(n, t) })) {
			return
		}
		for k := 0; k < m.Cfg.NDB; k++ {
			k := k
			K := int8(k)
			if !try(act{aEnlist, T, K}, b(func(n *State) bool { return m.enlist(n, t, k) })) ||
				!try(act{aOpen, T, K}, func(n *State) (bool, string) { return m.open(n, t, k) }) ||
				!try(act{aOp, T, K}, b(func(n *State) bool { return m.op(n, t, k) })) ||
				!try(act{aCrash, T, K}, b(func(n *State) bool { return m.crash(n, t, k) })) ||
				!try(act{aPrep, T, K}, b(func(n *State) bool { return m.prepare(n, t, k, true) })) ||
				!try(act{aPrepLostAck, T, K}, b(func(n *State) bool { return m.Cfg.LostAck && m.prepare(n, t, k, false) })) ||
				!try(act{aResolve, T, K}, func(n *State) (bool, string) { return m.resolve(n, t, k) }) ||
				!try(act{aStaleAbort, T, K}, func(n *State) (bool, string) { return m.staleAbort(n, t, k) }) ||
				!try(act{aCleanup, T, K}, b(func(n *State) bool { return m.cleanup(n, t, k) })) {
				return
			}
		}
	}
	if !try(act{aOrdBegin, 0, 0}, b(m.ordBegin)) || !try(act{aOrdCommit, 0, 0}, b(m.ordCommit)) {
		return
	}
	if m.Cfg.SnapObs {
		o := s.SO
		switch {
		case !o.Started:
			if !try(act{aSnapStart, 0, 0}, b(func(n *State) bool { n.SO.Started, n.SO.S = true, n.W; return true })) {
				return
			}
		case int(o.Next) < m.Cfg.NDB && o.Phase == 0:
			if !try(act{aSnapLookup, 0, o.Next}, b(func(n *State) bool { m.lookup(n, &n.SO, int(o.Next), true); return true })) {
				return
			}
		case int(o.Next) < m.Cfg.NDB:
			if !try(act{aSnapData, 0, o.Next}, func(n *State) (bool, string) { return true, m.data(n, &n.SO, int(o.Next), true) }) {
				return
			}
		}
	}
	if m.Cfg.LatestObs {
		o := s.LO
		switch {
		case int(o.Next) < m.Cfg.NDB && o.Phase == 0:
			if !try(act{aLatLookup, 0, o.Next}, b(func(n *State) bool { m.lookup(n, &n.LO, int(o.Next), false); return true })) {
				return
			}
		case int(o.Next) < m.Cfg.NDB:
			if !try(act{aLatData, 0, o.Next}, func(n *State) (bool, string) { return true, m.data(n, &n.LO, int(o.Next), false) }) {
				return
			}
		}
	}
}

// Result of an exploration.
type Result struct {
	States    int
	Terminals int // states with no successor
	Violation string
	Path      []act
}

func (r Result) PathString() string {
	var b []string
	for _, a := range r.Path {
		b = append(b, a.String())
	}
	return strings.Join(b, " → ")
}

// Run explores every reachable state breadth-first (limit bounds the state
// count; 0 = unlimited) and stops at the first violation.
func (m *Model) Run(limit int) Result {
	type node struct {
		parent int32
		a      act
	}
	init := m.initial()
	seen := map[State]int32{init: 0}
	states := []State{init}
	nodes := []node{{-1, act{}}}
	path := func(i int32, last *act) []act {
		var p []act
		if last != nil {
			p = append(p, *last)
		}
		for ; i > 0; i = nodes[i].parent {
			p = append(p, nodes[i].a)
		}
		for l, r := 0, len(p)-1; l < r; l, r = l+1, r-1 {
			p[l], p[r] = p[r], p[l]
		}
		return p
	}
	res := Result{}
	for i := 0; i < len(states); i++ {
		s := states[i]
		if v := m.check(&s); v != "" {
			return Result{States: len(states), Violation: v, Path: path(int32(i), nil)}
		}
		if v := m.drive(s); v != "" {
			return Result{States: len(states), Violation: v, Path: path(int32(i), nil)}
		}
		succs := 0
		stop := false
		m.succ(&s, func(a act, n State, v string) bool {
			succs++
			if v != "" {
				res = Result{States: len(states), Violation: v, Path: path(int32(i), &a)}
				stop = true
				return false
			}
			if _, ok := seen[n]; !ok {
				seen[n] = int32(len(states))
				states = append(states, n)
				nodes = append(nodes, node{int32(i), a})
			}
			return true
		})
		if stop {
			return res
		}
		if succs == 0 {
			res.Terminals++
		}
		if limit > 0 && len(states) > limit {
			res.Violation = fmt.Sprintf("state limit %d exceeded", limit)
			break
		}
	}
	res.States = len(states)
	return res
}
