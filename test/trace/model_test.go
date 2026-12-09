package tracetest

import (
	"fmt"
	"strings"
	"testing"
)

// A bounded explicit-state model of the trace protocol (spec §17). It
// enumerates every interleaving of: participants (acquire the trace lock,
// record a crash guard, write, commit with a pre-commit check, release,
// acknowledge; or roll back, crash, time out), a gateway abort, the
// coordinator's prepare/publish/settle steps (each one InnoDB transaction,
// so atomic; a coordinator crash is simply a step not taken, and recovery
// repeats the steps), and an ordinary writer advancing the target branch.
// Every reachable state is checked against the invariants below.
//
// The model abstracts data to "which participants' committed work is in the
// target workspace" and the target head to a counter. It checks the
// protocol, not the SQL; the differential tests check the SQL.

const (
	mActive = iota
	mPreparing
	mCommitted
	mAborted
)

// participant phases
const (
	pIdle = iota
	pPre           // crash guard recorded and locked by its owner; waiting for the trace lock
	pGuarded       // holds the trace lock
	pWrote         // wrote (uncommitted)
	pLocalCommit   // workspace commit done, hold not yet released
	pReleased      // hold released, acknowledgement not yet sent
	pDone
)

type mPart struct {
	Phase       uint8
	Guard       bool // a committed crash guard row exists
	WSCommitted bool // its write is committed in the target workspace
	Acked       bool // its commit was acknowledged
	Failed      bool // an operation failed (or crashed) before the trace ended
	AckLost     bool // crashed after its commit, before the acknowledgement
	LateCommit  bool // committed although an abort was already pending
}

type mState struct {
	State      uint8
	Lock       int8 // participant holding the trace lock, -1 none
	Requests   bool // an abort request (gateway, timeout, late arrival)
	Head       uint8
	WriterDone bool
	GWDone     bool
	AbortAcked bool // someone was told "ABORTED" before any COMMITTED
	Published  uint8
	PubHead    uint8 // the head seen by the publication
	P          [3]mPart
	N          uint8
}

// mFlags disables protocol rules (model mutants).
type mFlags struct {
	NoGuard, NoCommitCheck, PrepareIgnoresLock, NoHeadCheck, PublishIgnoresRequests, NoLateAbort bool
}

// deadGuards: guards whose owner is gone. A live owner keeps its guard row
// locked; readers holding the trace lock skip locked guards.
func (s *mState) deadGuards(except int) bool {
	for i := 0; i < int(s.N); i++ {
		if i != except && s.P[i].Guard && s.P[i].Phase == pDone {
			return true
		}
	}
	return false
}

// pending is what a reader holding the trace lock sees.
func (s *mState) pending() bool { return s.Requests || s.deadGuards(-1) }

func (s *mState) terminal() bool { return s.State == mCommitted || s.State == mAborted }

type mStep struct {
	name string
	next mState
}

func successors(s mState, f mFlags) []mStep {
	var out []mStep
	add := func(name string, n mState) { out = append(out, mStep{name, n}) }
	live := !s.terminal()

	for i := 0; i < int(s.N); i++ {
		p := s.P[i]
		set := func(n *mState, q mPart) { n.P[i] = q }
		fail := func(n *mState) {
			q := n.P[i]
			if !n.terminal() {
				q.Failed = true
			}
			q.Phase = pDone
			n.P[i] = q
		}
		switch p.Phase {
		case pIdle:
			n := s
			q := p
			q.Phase = pPre
			q.Guard = !f.NoGuard
			set(&n, q)
			add(fmt.Sprintf("p%d guard", i), n)
		case pPre:
			if s.Lock == -1 {
				n := s
				switch {
				case s.State == mActive && s.pending():
					n.State = mAborted // the gate aborts durably
					fail(&n)
				case s.State == mActive:
					n.Lock = int8(i)
					q := p
					q.Phase = pGuarded
					set(&n, q)
				case s.State == mPreparing && !f.NoLateAbort:
					n.Requests = true // late arrival invalidates the trace
					fail(&n)
				default:
					fail(&n) // refused: trace terminal; the guard is removed
					q := n.P[i]
					q.Guard = false
					n.P[i] = q
				}
				add(fmt.Sprintf("p%d acquire", i), n)
			} else if live {
				n := s // lock wait timeout: request an abort, fail
				n.Requests = true
				fail(&n)
				add(fmt.Sprintf("p%d lock timeout", i), n)
			}
		case pGuarded:
			n := s
			q := p
			q.Phase = pWrote
			set(&n, q)
			add(fmt.Sprintf("p%d write", i), n)
		}
		if p.Phase == pGuarded || p.Phase == pWrote {
			// commit: check under the hold first
			n := s
			q := p
			if !f.NoCommitCheck && (s.Requests || s.deadGuards(i)) {
				n.State = mAborted
				n.Lock = -1
				q.Guard = false
				q.Phase = pDone
				q.Failed = true
			} else {
				if p.Phase == pWrote {
					q.WSCommitted = true
				}
				q.LateCommit = s.Requests || s.deadGuards(i) || s.State == mAborted
				q.Phase = pLocalCommit
			}
			set(&n, q)
			add(fmt.Sprintf("p%d commit", i), n)
			// rollback: the hold ends cleanly
			n = s
			q = p
			q.Phase = pDone
			q.Guard = false
			n.Lock = -1
			set(&n, q)
			add(fmt.Sprintf("p%d rollback", i), n)
		}
		if p.Phase == pLocalCommit {
			n := s
			q := p
			q.Phase = pReleased
			q.Guard = false // the hold's commit makes the guard's deletion durable
			n.Lock = -1
			set(&n, q)
			add(fmt.Sprintf("p%d release", i), n)
		}
		if p.Phase == pReleased {
			n := s
			q := p
			q.Acked = true
			q.Phase = pDone
			set(&n, q)
			add(fmt.Sprintf("p%d ack", i), n)
			n = s
			q = p
			q.AckLost = true
			q.Phase = pDone
			set(&n, q)
			add(fmt.Sprintf("p%d crash after release", i), n)
		}
		if p.Phase >= pPre && p.Phase <= pLocalCommit {
			// crash: the hold's transaction rolls back (the guard stays,
			// now unlocked), uncommitted writes vanish
			n := s
			q := p
			if p.Phase != pPre {
				n.Lock = -1
			}
			q.Phase = pDone
			if !n.terminal() {
				q.Failed = true
			}
			set(&n, q)
			add(fmt.Sprintf("p%d crash", i), n)
		}
	}

	if !s.GWDone {
		n := s
		n.GWDone = true
		if live {
			n.Requests = true
			n.AbortAcked = true
		}
		add("gateway abort", n)
	}
	if !s.WriterDone {
		n := s
		n.WriterDone = true
		n.Head++
		add("ordinary write to target", n)
	}
	lockFree := s.Lock == -1 || f.PrepareIgnoresLock
	if s.State == mActive && lockFree {
		n := s
		if s.pending() {
			n.State = mAborted
		} else {
			n.State = mPreparing
		}
		add("prepare", n)
	}
	if s.State == mActive && !lockFree {
		n := s
		n.Requests = true // finalization timed out waiting
		add("prepare timeout", n)
	}
	if s.State == mPreparing && (s.Lock == -1 || f.PrepareIgnoresLock) {
		n := s
		switch {
		case s.pending() && !f.PublishIgnoresRequests:
			n.State = mAborted
		case s.Head != 0 && !f.NoHeadCheck:
			n.State = mAborted
		default:
			n.State = mCommitted
			n.PubHead = s.Head
			n.Head++
			for i := 0; i < int(s.N); i++ {
				if s.P[i].WSCommitted {
					n.Published |= 1 << i
				}
			}
		}
		add("publish", n)
	}
	return out
}

// violations returns the invariants a state breaks.
func violations(s mState) []string {
	var v []string
	if s.State == mCommitted {
		if s.AbortAcked {
			v = append(v, "committed after an abort was acknowledged")
		}
		if s.PubHead != 0 {
			v = append(v, "published over a moved target head")
		}
		for i := 0; i < int(s.N); i++ {
			p := s.P[i]
			if p.Failed {
				v = append(v, fmt.Sprintf("committed although p%d saw a failure (swallowed error)", i))
			}
			if p.Acked && p.WSCommitted && s.Published&(1<<i) == 0 {
				v = append(v, fmt.Sprintf("p%d's acknowledged commit is not published", i))
			}
			if s.Published&(1<<i) != 0 && !p.WSCommitted {
				v = append(v, fmt.Sprintf("p%d's uncommitted work published", i))
			}
			if p.Phase >= pGuarded && p.Phase <= pLocalCommit {
				v = append(v, fmt.Sprintf("committed while p%d is inside a local transaction", i))
			}
		}
	}
	for i := 0; i < int(s.N); i++ {
		if s.P[i].Acked && s.P[i].LateCommit {
			v = append(v, fmt.Sprintf("p%d's commit acknowledged although the trace was already aborted", i))
		}
	}
	if s.State == mAborted && s.Published != 0 {
		v = append(v, "aborted trace published")
	}
	return v
}

type mResult struct {
	states, terminalC, terminalA int
	violation               string
	trail                   []string
}

func explore(n int, f mFlags) mResult {
	init := mState{Lock: -1, N: uint8(n)}
	type node struct {
		parent *node
		step   string
	}
	seen := map[mState]*node{init: {}}
	queue := []mState{init}
	var r mResult
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		r.states++
		if v := violations(s); len(v) > 0 {
			r.violation = strings.Join(v, "; ")
			for nd := seen[s]; nd != nil && nd.step != ""; nd = nd.parent {
				r.trail = append([]string{nd.step}, r.trail...)
			}
			return r
		}
		succ := successors(s, f)
		if len(succ) == 0 {
			switch {
			case s.State == mCommitted:
				r.terminalC++
			case s.State == mAborted:
				r.terminalA++
			default:
				r.violation = "stuck in a non-terminal state"
				return r
			}
		}
		for _, st := range succ {
			if s.terminal() && st.next.State != s.State {
				r.violation = "terminal state changed by " + st.name
				return r
			}
			if _, ok := seen[st.next]; !ok {
				seen[st.next] = &node{seen[s], st.name}
				queue = append(queue, st.next)
			}
		}
	}
	return r
}

func TestTraceModel(t *testing.T) {
	for n := 1; n <= 3; n++ {
		r := explore(n, mFlags{})
		if r.violation != "" {
			t.Fatalf("%d participants: %s\n  trail: %s", n, r.violation, strings.Join(r.trail, " -> "))
		}
		if r.terminalC == 0 || r.terminalA == 0 {
			t.Fatalf("%d participants: degenerate model (%d committed, %d aborted end states)", n, r.terminalC, r.terminalA)
		}
		t.Logf("%d participants: %d states, %d committed and %d aborted end states, no violation", n, r.states, r.terminalC, r.terminalA)
	}
}

// TestTraceModelMutants: removing any one protocol rule must let the model
// checker find a violating interleaving.
func TestTraceModelMutants(t *testing.T) {
	for _, m := range []struct {
		name string
		f    mFlags
	}{
		{"no crash guard", mFlags{NoGuard: true}},
		{"no check before commit", mFlags{NoCommitCheck: true}},
		{"prepare ignores a running participant", mFlags{PrepareIgnoresLock: true}},
		{"no head check", mFlags{NoHeadCheck: true}},
		{"publish ignores abort requests", mFlags{PublishIgnoresRequests: true}},
		{"late arrival does not abort", mFlags{NoLateAbort: true}},
	} {
		r := explore(2, m.f)
		if r.violation == "" {
			t.Errorf("%s: no violation found (%d states)", m.name, r.states)
			continue
		}
		t.Logf("%s: %s\n    after %s", m.name, r.violation, strings.Join(r.trail, " -> "))
	}
}
