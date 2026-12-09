package tracetest

import (
	"fmt"
	"strings"
)

// Discrepancy classes (spec §15). The first three are critical.
const (
	UnsafeAcceptance     = "unsafe-acceptance"
	IncorrectPublication = "incorrect-publication"
	IsolationViolation   = "isolation-violation"
	IncorrectResponse    = "incorrect-response"
	FalsePositiveAbort   = "false-positive-abort"
	Unsupported          = "unsupported"
	OracleLimitation     = "oracle-limitation"
)

// Critical reports whether a class is a correctness failure.
func Critical(class string) bool {
	return class == UnsafeAcceptance || class == IncorrectPublication || class == IsolationViolation
}

// Discrepancy is one difference between BranchMySQL and the oracle.
type Discrepancy struct {
	Class  string
	Detail string
}

func (d Discrepancy) String() string { return d.Class + ": " + d.Detail }

// Compare classifies every difference between the oracle's and
// BranchMySQL's outcomes of a case.
func Compare(c *Case, want, got *Outcome, ex *PoCExtra) []Discrepancy {
	var ds []Discrepancy
	add := func(class, f string, args ...any) { ds = append(ds, Discrepancy{class, fmt.Sprintf(f, args...)}) }

	for i := range want.Setup {
		if i < len(got.Setup) && !sameRes(want.Setup[i], got.Setup[i]) {
			add(IncorrectResponse, "setup statement %d (ordinary, outside traces): oracle %s, BranchMySQL %s", i, want.Setup[i], got.Setup[i])
		}
	}
	if !want.SharedStart.Equal(got.SharedStart) {
		add(IncorrectResponse, "shared integration differs before the traces (ordinary path):\noracle:\n%sBranchMySQL:\n%s", want.SharedStart, got.SharedStart)
	}
	if !want.TargetStart.Equal(got.TargetStart) {
		add(IncorrectResponse, "target branch differs before the traces (ordinary path):\noracle:\n%sBranchMySQL:\n%s", want.TargetStart, got.TargetStart)
	}
	if len(ds) > 0 {
		// The traces start from different states: comparing them is moot.
		return ds
	}
	fpTrace := map[int]bool{}
	for oi, op := range c.Ops {
		for si := range op.Stmts {
			w, g := want.Stmts[oi][si], got.Stmts[oi][si]
			where := fmt.Sprintf("op %d stmt %d (trace %d, %s) %q", oi, si, op.Trace, c.Traces[op.Trace].Roles[op.Participant], op.Stmts[si].SQL)
			switch {
			case g.Kind == "unsupported":
				add(Unsupported, "%s: %s", where, g.Note)
			case fpTrace[op.Trace]:
				// BranchMySQL already aborted this trace; later statements fail there.
			case w.Kind == "abort" || w.Kind == "skipped":
				// Only a successful statement is an acceptance; any error
				// (abort, inactive trace, refusal) is not.
				if g.Kind == "ok" {
					add(UnsafeAcceptance, "%s: oracle %s, BranchMySQL accepted (%s)", where, w, g)
				}
			case g.Kind == "abort" || g.Kind == "inactive":
				add(FalsePositiveAbort, "%s: oracle %s, BranchMySQL %s", where, w, g)
				fpTrace[op.Trace] = true
			case !sameRes(w, g):
				add(IncorrectResponse, "%s:\n  oracle      %s\n  BranchMySQL %s", where, w, g)
			}
		}
	}
	for i := range c.Traces {
		wd, gd := want.Decisions[i], got.Decisions[i]
		switch {
		case wd == gd:
		case wd == "ABORTED" && gd == "COMMITTED":
			add(UnsafeAcceptance, "trace %d committed; the oracle aborts it (%s)", i, want.AbortReason[i])
		case wd == "COMMITTED" && gd == "ABORTED" && !fpTrace[i]:
			add(FalsePositiveAbort, "trace %d aborted at finalization (%s); the oracle commits it", i, got.AbortReason[i])
		}
	}
	if !want.Shared.Equal(got.Shared) || !got.SharedStart.Equal(got.Shared) {
		add(IsolationViolation, "shared integration changed:\nbefore:\n%safter:\n%s", got.SharedStart, got.Shared)
	}
	if ex != nil {
		if ex.RootHeadBefore != ex.RootHeadAfter || ex.RootRowsBefore != ex.RootRowsAfter {
			add(IsolationViolation, "shared integration physically changed: head %d -> %d, rows %s -> %s", ex.RootHeadBefore, ex.RootHeadAfter, ex.RootRowsBefore, ex.RootRowsAfter)
		}
		if ex.Historical != nil && !ex.Historical.Equal(want.TargetStart) {
			add(IncorrectPublication, "target branch history: AT its starting revision it shows\n%swant\n%s", ex.Historical, want.TargetStart)
		}
		if ex.WorkspacesLeft != 0 {
			add(IncorrectPublication, "%d workspace branches left after cleanup", ex.WorkspacesLeft)
		}
	}
	sameDecisions := true
	for i := range c.Traces {
		if want.Decisions[i] != got.Decisions[i] {
			sameDecisions = false
		}
	}
	if sameDecisions {
		if !want.Target.Equal(got.Target) {
			add(IncorrectPublication, "final target branch differs:\noracle:\n%sBranchMySQL:\n%s", want.Target, got.Target)
		}
	} else {
		// Decisions differ (already classified). An aborting BranchMySQL must
		// leave the target as the ordinary writes left it: all or nothing.
		allAborted := true
		for _, d := range got.Decisions {
			if d == "COMMITTED" {
				allAborted = false
			}
		}
		if allAborted && len(c.DuringWrites) == 0 && !got.Target.Equal(got.TargetStart) {
			add(IncorrectPublication, "every trace aborted but the target branch changed:\n%s", got.Target)
		}
	}
	return ds
}

// sameRes compares results as the client observes them. Messages are not
// compared (BranchMySQL words some of its own errors); codes are.
func sameRes(w, g Res) bool {
	if w.Kind != g.Kind || w.Code != g.Code {
		return false
	}
	if w.Kind != "ok" {
		return true
	}
	if w.Cols != nil || g.Cols != nil {
		return strings.Join(w.Cols, "|") == strings.Join(g.Cols, "|") && strings.Join(w.Rows, "|") == strings.Join(g.Rows, "|")
	}
	return w.Affected == g.Affected && w.InsertID == g.InsertID
}
