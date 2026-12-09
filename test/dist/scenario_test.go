package disttest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/givia/branchmysql/internal/dtrace"
)

func newCluster(t *testing.T) *Cluster {
	t.Helper()
	name := "dt_" + strings.ToLower(strings.NewReplacer("/", "_", "-", "_", ".", "_").Replace(t.Name()))
	if len(name) > 48 {
		name = name[:48]
	}
	c, err := NewCluster(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if err := c.CreateBranch("feature", "integration"); err != nil {
		t.Fatal(err)
	}
	return c
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func exec(t *testing.T, c *Cluster, db, usr, branch, q string) {
	t.Helper()
	if _, err := c.Pool(db, usr, branch).Exec(q); err != nil {
		t.Fatalf("%s: %s: %v", db, q, err)
	}
}

func dump(t *testing.T, c *Cluster, table, branch string) string {
	t.Helper()
	r, err := c.Dump(table, branch)
	if err != nil {
		t.Fatalf("dump %s@%s: %v", table, branch, err)
	}
	return strings.Join(r, ";")
}

// booking is the canonical three-database trace: rename a hotel (a),
// reprice it (b), book a room (c).
func booking(t *testing.T, c *Cluster, tr *Trace) {
	t.Helper()
	exec(t, c, "a", "svc", "", tr.Ctx()+"UPDATE hotels SET name = 'Alpha2' WHERE hotel_id = 1")
	exec(t, c, "b", "svc", "", tr.Ctx()+"UPDATE prices SET amount = 111 WHERE hotel_id = 1")
	exec(t, c, "c", "svc", "", tr.Ctx()+"UPDATE rooms SET booked = 1 WHERE room_id = 10")
}

const (
	hotelsBefore = "1|Alpha|3;2|Beta|4;3|Gamma|5"
	hotelsAfter  = "1|Alpha2|3;2|Beta|4;3|Gamma|5"
	pricesBefore = "1|100|EUR;2|150|EUR;3|200|EUR"
	pricesAfter  = "1|111|EUR;2|150|EUR;3|200|EUR"
	roomsBefore  = "10|1|101|0;11|1|102|0;20|2|201|0;30|3|301|0"
	roomsAfter   = "10|1|101|1;11|1|102|0;20|2|201|0;30|3|301|0"
)

func expectState(t *testing.T, c *Cluster, branch string, after bool) {
	t.Helper()
	want := map[string]string{"hotels": hotelsBefore, "prices": pricesBefore, "rooms": roomsBefore}
	if after {
		want = map[string]string{"hotels": hotelsAfter, "prices": pricesAfter, "rooms": roomsAfter}
	}
	for tb, w := range want {
		if got := dump(t, c, tb, branch); got != w {
			t.Errorf("%s@%s = %s, want %s", tb, branch, got, w)
		}
	}
}

func TestDistCommitAndAbort(t *testing.T) {
	c := newCluster(t)
	tr, err := c.Begin("feature")
	must(t, err)
	booking(t, c, tr)
	// Read-your-own-writes inside the trace, from another connection.
	var name string
	must(t, c.Pool("a", "svc", "").QueryRow(tr.Ctx()+"SELECT name FROM hotels WHERE hotel_id = 1").Scan(&name))
	if name != "Alpha2" {
		t.Fatalf("trace reads %q, want its own write", name)
	}
	expectState(t, c, "feature", false) // private until the decision
	d, err := c.Finalize(tr)
	must(t, err)
	if d.State != dtrace.Committed || d.G == 0 {
		t.Fatalf("decision %+v", d)
	}
	expectState(t, c, "feature", true)
	expectState(t, c, "", false) // shared integration untouched
	for _, db := range DBs {
		s, err := c.Proxies[db].Participant().Sub(tr.GID)
		must(t, err)
		if s == nil || s.State != dtrace.SubCommitted || s.G != d.G {
			t.Errorf("%s: sub-trace %+v", db, s)
		}
	}

	// An aborted trace leaves nothing.
	tr2, err := c.Begin("feature")
	must(t, err)
	exec(t, c, "a", "svc", "", tr2.Ctx()+"UPDATE hotels SET stars = 1")
	exec(t, c, "c", "svc", "", tr2.Ctx()+"DELETE FROM rooms WHERE room_id = 30")
	_, err = c.Coord.Abort(context.Background(), tr2.GID, "gateway")
	must(t, err)
	d2, err := c.Finalize(tr2)
	must(t, err)
	if d2.State != dtrace.Aborted {
		t.Fatalf("decision %+v", d2)
	}
	expectState(t, c, "feature", true)
	// Statements after the abort are refused.
	if _, err := c.Pool("b", "svc", "").Exec(tr2.Ctx() + "UPDATE prices SET amount = 1"); err == nil {
		t.Fatal("statement after abort accepted")
	}
	// Snapshot before the first commit still shows the old state everywhere.
	snap, err := c.SnapshotDump("feature", d.G-1)
	must(t, err)
	if fmt.Sprint(snap) != fmt.Sprint(map[string][]string{"hotels": strings.Split(hotelsBefore, ";"), "prices": strings.Split(pricesBefore, ";"), "rooms": strings.Split(roomsBefore, ";")}) {
		t.Errorf("snapshot %d = %v", d.G-1, snap)
	}
}
