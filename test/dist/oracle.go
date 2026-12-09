package disttest

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// Oracle is the independent reference: all databases of the cluster as ONE
// logical transactional state on one plain MySQL server, with a full copy
// per branch, per trace (its private state) and per committed trace
// (the state just before it, for snapshot reads). It shares no code with
// BranchMySQL and uses another client library (go-mysql) than the runner
// (go-sql-driver).
//
// It decides every outcome from the declared contract (DIST_PROTOCOL.md
// §3), never from the implementation:
//   - a trace sees each database's target state as of its first operation
//     there; it is doomed at that operation if a trace committed after it
//     started already changed the target there (G10);
//   - it commits iff nothing failed or aborted it, no participant's answer
//     was lost, and on every database it touched nothing (ordinary or
//     trace) committed to the target after its first operation there;
//   - a commit is one atomic step on the single state; g counts commits;
//   - a read at snapshot S sees, per database, the state just before the
//     first trace with g > S that touched it (or the current state).
type Oracle struct {
	conn   *client.Conn
	prefix string
	w      int64 // commits so far in this case
	now    int   // logical time
	// events: (branch, db) -> times of commits (ordinary or trace)
	events map[string][]int
	traces []*otrace
	ck     map[int64]map[string]bool // g -> databases checkpointed
}

type otrace struct {
	target string
	s0     int64
	state  string // active, requested (abort requested), aborted, committed
	sub    map[string]string
	first  map[string]int
	parts  map[string]bool
	g      int64
}

const (
	oActive    = "active"
	oRequested = "requested"
	oAborted   = "aborted"
	oCommitted = "committed"
)

// NewOracle connects to the oracle server.
func NewOracle(prefix string) (*Oracle, error) {
	if pf := os.Getenv("DIST_PREFIX"); pf != "" {
		prefix = pf + prefix
	}
	c, err := client.Connect(OracleAddr(), user, pass, "")
	if err != nil {
		return nil, err
	}
	return &Oracle{conn: c, prefix: prefix}, nil
}

func (o *Oracle) Close() { o.conn.Close() }

func (o *Oracle) db(name string) string { return o.prefix + "_" + name }

func (o *Oracle) exec(q string) (*mysql.Result, error) { return o.conn.Execute(q) }

func (o *Oracle) must(q string) error {
	_, err := o.conn.Execute(q)
	if err != nil {
		return fmt.Errorf("oracle: %s: %w", q, err)
	}
	return nil
}

func tablesOf(db string) []string {
	var out []string
	for t, d := range TableOf {
		if d == db {
			out = append(out, t)
		}
	}
	sort.Strings(out)
	return out
}

// Reset starts a case: base = seed data, f and g forked from it.
func (o *Oracle) Reset() error {
	r, err := o.exec(fmt.Sprintf("SELECT schema_name FROM information_schema.schemata WHERE schema_name LIKE '%s\\_%%'", o.prefix))
	if err != nil {
		return err
	}
	for i := 0; i < r.RowNumber(); i++ {
		n, _ := r.GetString(i, 0)
		if err := o.must("DROP DATABASE `" + n + "`"); err != nil {
			return err
		}
	}
	o.w, o.now, o.events, o.traces, o.ck = 0, 0, map[string][]int{}, nil, map[int64]map[string]bool{}
	if err := o.must("CREATE DATABASE " + o.db("base")); err != nil {
		return err
	}
	if err := o.must("USE " + o.db("base")); err != nil {
		return err
	}
	for _, db := range DBs {
		for _, s := range append(append([]string{}, Tables[db]...), Seed[db]...) {
			if err := o.must(s); err != nil {
				return err
			}
		}
	}
	for _, b := range []string{"f", "g"} {
		if err := o.copyDB("base", b, DBs, true); err != nil {
			return err
		}
	}
	return nil
}

// copyDB copies the tables of databases dbs from oracle database src to dst.
func (o *Oracle) copyDB(src, dst string, dbs []string, create bool) error {
	if create {
		if err := o.must("CREATE DATABASE IF NOT EXISTS " + o.db(dst)); err != nil {
			return err
		}
	}
	for _, db := range dbs {
		for _, t := range tablesOf(db) {
			if r, _ := o.exec(fmt.Sprintf("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '%s' AND table_name = '%s'", o.db(dst), t)); r != nil {
				if n, _ := r.GetInt(0, 0); n == 0 {
					if err := o.must(fmt.Sprintf("CREATE TABLE %s.%s LIKE %s.%s", o.db(dst), t, o.db(src), t)); err != nil {
						return err
					}
				}
			}
			if err := o.must(fmt.Sprintf("DELETE FROM %s.%s", o.db(dst), t)); err != nil {
				return err
			}
			if err := o.must(fmt.Sprintf("INSERT INTO %s.%s SELECT * FROM %s.%s", o.db(dst), t, o.db(src), t)); err != nil {
				return err
			}
		}
	}
	return nil
}

// run executes statements in database dbName inside one transaction and
// returns the result of each, then commits or rolls back.
func (o *Oracle) run(dbName string, stmts []string, commit bool, autocommit bool) ([]string, error) {
	if err := o.must("USE " + o.db(dbName)); err != nil {
		return nil, err
	}
	if !autocommit {
		if err := o.must("BEGIN"); err != nil {
			return nil, err
		}
	}
	var out []string
	for _, s := range stmts {
		out = append(out, resultOf(o.conn.Execute(s)))
	}
	if !autocommit {
		end := "ROLLBACK"
		if commit {
			end = "COMMIT"
		}
		if err := o.must(end); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func resultOf(r *mysql.Result, err error) string {
	if err != nil {
		var me *mysql.MyError
		if errors.As(err, &me) {
			return fmt.Sprintf("err:%d", me.Code)
		}
		return "err:" + err.Error()
	}
	if r.Resultset != nil && len(r.Fields) > 0 {
		var rows []string
		for i := 0; i < r.RowNumber(); i++ {
			var vals []string
			for j := range r.Fields {
				v, _ := r.GetString(i, j)
				if isNull, _ := r.IsNull(i, j); isNull {
					v = "NULL"
				}
				vals = append(vals, v)
			}
			rows = append(rows, strings.Join(vals, "|"))
		}
		sort.Strings(rows)
		return "rows:" + strings.Join(rows, ";")
	}
	return fmt.Sprintf("ok:%d", r.AffectedRows)
}

func key(branch, db string) string { return branch + "@" + db }

func (o *Oracle) trace(i int) *otrace { return o.traces[i] }

// Begin starts trace i on target.
func (o *Oracle) Begin(target string) {
	o.traces = append(o.traces, &otrace{target: target, s0: o.w, state: oActive, sub: map[string]string{}, first: map[string]int{}, parts: map[string]bool{}})
}

// Refused is the expected result of an operation the trace cannot run.
const Refused = "refused"

// admit decides whether trace t can run an operation on db, opening its
// private state there if needed. It returns false if refused.
func (o *Oracle) admit(i int, db string) (bool, error) {
	t := o.trace(i)
	if t.state == oAborted || t.state == oCommitted || t.state == "finalized" {
		return false, nil
	}
	switch t.sub[db] {
	case "":
		if t.state == oRequested {
			return false, nil // enlistment refused: an abort was requested
		}
		t.parts[db] = true // enlisted before opening
		for _, y := range o.traces {
			if y != t && y.state == oCommitted && y.target == t.target && y.parts[db] && y.g > t.s0 {
				t.state = oRequested // doomed
				return false, nil
			}
		}
		o.now++
		t.sub[db], t.first[db] = "active", o.now
		return true, o.copyDB(t.target, fmt.Sprintf("t%d", i), []string{db}, true)
	case "active":
		return true, nil
	case "dead":
		t.sub[db] = "aborted"
		if t.state == oActive {
			t.state = oRequested
		}
		return false, nil
	}
	if t.state == oActive {
		t.state = oRequested
	}
	return false, nil // locally aborted
}

// Op is a local transaction of trace i on db.
func (o *Oracle) Op(i int, db string, stmts []string, commit bool) ([]string, error) {
	ok, err := o.admit(i, db)
	if err != nil || !ok {
		return []string{Refused}, err
	}
	return o.run(fmt.Sprintf("t%d", i), stmts, commit, false)
}

// CrashOp: the participant dies inside a local transaction on db.
func (o *Oracle) CrashOp(i int, db string) (string, error) {
	if o.trace(i).sub[db] == "dead" {
		// The participant dies again at the same point, before it reads
		// the guard the first death left: nothing changes.
		return "crashed", nil
	}
	ok, err := o.admit(i, db)
	if err != nil || !ok {
		return Refused, err
	}
	o.trace(i).sub[db] = "dead"
	return "crashed", nil
}

// Ord is an ordinary autocommit write on branch's db.
func (o *Oracle) Ord(branch, db, stmt string) (string, error) {
	res, err := o.run(branch, []string{stmt}, true, true)
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(res[0], "ok:") {
		o.now++
		o.events[key(branch, db)] = append(o.events[key(branch, db)], o.now)
	}
	return res[0], nil
}

// Abort is the gateway's abort.
func (o *Oracle) Abort(i int) {
	t := o.trace(i)
	if t.state != oCommitted {
		t.state = oAborted
	}
}

// Settle mirrors coordinator recovery: requested aborts become aborts.
func (o *Oracle) Settle() {
	for _, t := range o.traces {
		if t.state == oRequested {
			t.state = oAborted
		}
	}
}

// Finalize decides trace i. lost is the database whose prepare answers are
// lost ("" if none). It returns the decision and, when committed, g.
func (o *Oracle) Finalize(i int, lost string) (string, int64, error) {
	t := o.trace(i)
	switch t.state {
	case oCommitted:
		return "COMMITTED", t.g, nil
	case oAborted, oRequested:
		t.state = oAborted
		return "ABORTED", 0, nil
	}
	commit := true
	for db := range t.parts {
		if t.sub[db] != "active" || db == lost {
			commit = false
		}
		for _, at := range o.events[key(t.target, db)] {
			if at > t.first[db] {
				commit = false
			}
		}
	}
	if !commit {
		t.state = oAborted
		return "ABORTED", 0, nil
	}
	o.w++
	t.g, t.state = o.w, oCommitted
	o.now++
	var dbs []string
	for db := range t.parts {
		dbs = append(dbs, db)
		o.events[key(t.target, db)] = append(o.events[key(t.target, db)], o.now)
	}
	sort.Strings(dbs)
	// The state just before the commit, for snapshot reads.
	if err := o.copyDB(t.target, fmt.Sprintf("ck%d", t.g), dbs, true); err != nil {
		return "", 0, err
	}
	o.ck[t.g] = map[string]bool{}
	for _, db := range dbs {
		o.ck[t.g][db] = true
	}
	// The commit: one atomic step on the single logical state.
	if err := o.must("BEGIN"); err != nil {
		return "", 0, err
	}
	if err := o.copyDB(fmt.Sprintf("t%d", i), t.target, dbs, false); err != nil {
		return "", 0, err
	}
	return "COMMITTED", t.g, o.must("COMMIT")
}

// W is the number of commits so far.
func (o *Oracle) W() int64 { return o.w }

// Dump returns every table of branch as the oracle sees it, at snapshot s
// (relative to the case; -1: latest).
func (o *Oracle) Dump(branch string, s int64) (map[string][]string, error) {
	out := map[string][]string{}
	for _, db := range DBs {
		src := branch
		if s >= 0 {
			best := int64(0)
			for _, t := range o.traces {
				if t.state == oCommitted && t.target == branch && t.parts[db] && t.g > s && (best == 0 || t.g < best) {
					best = t.g
				}
			}
			if best > 0 {
				src = fmt.Sprintf("ck%d", best)
			}
		}
		for _, t := range tablesOf(db) {
			res := resultOf(o.conn.Execute(fmt.Sprintf("SELECT * FROM %s.%s", o.db(src), t)))
			if !strings.HasPrefix(res, "rows:") {
				return nil, fmt.Errorf("oracle dump %s.%s: %s", src, t, res)
			}
			rows := strings.TrimPrefix(res, "rows:")
			if rows == "" {
				out[t] = nil
			} else {
				out[t] = strings.Split(rows, ";")
			}
		}
	}
	return out, nil
}
