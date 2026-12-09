package distmodel

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Configs explored by TestDistModel (and tried, in order, by each mutant).
var configs = []Config{
	{Name: "2db, 1 trace, ordinary writer, snapshot+latest observers, cache, crash, abort",
		NDB: 2, Touch: []uint8{0b11}, OrdDB: 0, NOrd: 1, SnapObs: true, LatestObs: true, Cache: true, Crash: true, AbortReq: true, LostAck: true},
	{Name: "2db, 2 traces on both dbs, snapshot observer",
		NDB: 2, Touch: []uint8{0b11, 0b11}, OrdDB: -1, SnapObs: true},
	{Name: "3db, 2 traces {0,1} {1,2}, snapshot observer",
		NDB: 3, Touch: []uint8{0b011, 0b110}, OrdDB: -1, SnapObs: true},
	{Name: "2db, 2 traces {0,1} {1}, ordinary writer on db1, snapshot observer",
		NDB: 2, Touch: []uint8{0b11, 0b10}, OrdDB: 1, NOrd: 1, SnapObs: true, LostAck: true},
}

func TestDistModel(t *testing.T) {
	var rows []string
	for _, c := range configs {
		start := time.Now()
		m := &Model{Cfg: c}
		r := m.Run(20_000_000)
		rows = append(rows, fmt.Sprintf("| %s | %d | %d | %s | %.1fs |", c.Name, r.States, r.Terminals, orNone(r.Violation), time.Since(start).Seconds()))
		if r.Violation != "" {
			t.Errorf("%s: %s\n  counterexample: %s", c.Name, r.Violation, r.PathString())
		}
	}
	t.Log("\n| Configuration | States | Terminal states | Violations | Time |\n|---|---|---|---|---|\n" + strings.Join(rows, "\n"))
}

func orNone(s string) string {
	if s == "" {
		return "0"
	}
	return s
}

var mutants = []struct {
	name string
	set  func(*Mut)
}{
	{"a no-pending-check (ordinary writes ignore the reservation)", func(m *Mut) { m.NoPendingCheck = true }},
	{"b no-epoch-check (ordinary commit ignores dist_epoch)", func(m *Mut) { m.NoEpochCheck = true }},
	{"c observer-latest-decision (snapshot read ignores S)", func(m *Mut) { m.ObsLatestDecision = true }},
	{"d stale-undecided-cache (reused for S > W / latest)", func(m *Mut) { m.StaleCache = true }},
	{"e premature-cleanup (workspace deleted before materialization)", func(m *Mut) { m.PrematureCleanup = true }},
	{"f decide-without-all-votes (incomplete preparation)", func(m *Mut) { m.DecideNoVotes = true }},
	{"g enlist-after-freeze (no admission freeze)", func(m *Mut) { m.EnlistAfterFreeze = true }},
	{"h unconditional-decision (stale coordinator, no fencing)", func(m *Mut) { m.Unconditional = true }},
	{"i trust-pushed-decision (stale message applied)", func(m *Mut) { m.TrustPush = true }},
	{"j no-first-committer-validation at prepare", func(m *Mut) { m.NoValidation = true }},
	{"k overlay-without-R-bound", func(m *Mut) { m.OverlayUnbounded = true }},
	{"l no-doom-check at open", func(m *Mut) { m.NoDoom = true }},
	{"m prepare-ignores-dead-guard", func(m *Mut) { m.IgnoreDeadGuard = true }},
	{"n fork-at-head (includes undecided reservation)", func(m *Mut) { m.ForkAtHead = true }},
	{"o snapshot-read-not-pinned-to-head (no pending case)", func(m *Mut) { m.SnapNoHeadPin = true }},
}

// redundant lists rules that are defence in depth: each is expected to
// survive alone because another rule already enforces the same property.
var redundant = []struct {
	name, why string
	set       func(*Mut)
}{
	{"a' commit-time dist_pending check only", "a write statement is already refused while a reservation is pending, so the epoch recorded at the first write predates every reservation and the epoch check refuses the commit", func(m *Mut) { m.NoCommitPendingCheck = true }},
}

func TestDistModelRedundant(t *testing.T) {
	for _, r := range redundant {
		var mut Mut
		r.set(&mut)
		for _, c := range configs {
			if res := (&Model{Cfg: c, Mut: mut}).Run(20_000_000); res.Violation != "" {
				t.Logf("%s: killed in %s (%s): %s", r.name, c.Name, res.Violation, res.PathString())
				goto next
			}
		}
		t.Logf("%s: survives, as expected (%s)", r.name, r.why)
	next:
	}
}

func TestDistModelMutants(t *testing.T) {
	only := os.Getenv("DIST_MUTANT")
	var rows []string
	for _, mu := range mutants {
		if only != "" && !strings.HasPrefix(mu.name, only) {
			continue
		}
		var mut Mut
		mu.set(&mut)
		killed := false
		for _, c := range configs {
			r := (&Model{Cfg: c, Mut: mut}).Run(20_000_000)
			if r.Violation != "" && !strings.HasPrefix(r.Violation, "state limit") {
				rows = append(rows, fmt.Sprintf("| %s | killed | %s | %s | %s |", mu.name, c.Name, r.Violation, r.PathString()))
				killed = true
				break
			}
		}
		if !killed {
			rows = append(rows, fmt.Sprintf("| %s | SURVIVED | | | |", mu.name))
			t.Errorf("mutant %s survived", mu.name)
		}
	}
	t.Log("\n| Mutant | Result | Config | Violation | Counterexample |\n|---|---|---|---|---|\n" + strings.Join(rows, "\n"))
}
