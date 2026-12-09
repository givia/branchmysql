package tracetest

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// The oracle: the specification of trace semantics executed on ordinary
// MySQL databases holding full copies, written independently of BranchMySQL
// (no proxy, rewriter, visibility, conflict or publication code):
//
//   - shared integration, the parent branch (nested cases) and the target
//     branch are plain databases;
//   - a trace's workspaces are full copies made at trace start: L from
//     shared, T from the target branch;
//   - an aware statement runs on T; a legacy statement runs on L and on T and
//     is accepted only if the two executions are equivalent: same error code,
//     or same affected rows, insert id, statement info, warnings, result
//     columns and rows (in order if the generator emitted ORDER BY, as a
//     multiset otherwise), and same write set, where the write set is derived
//     from complete before/after states of every table;
//   - a trace is aborted by the first non-equivalent legacy statement; its
//     later statements fail;
//   - finalization commits a trace iff it is not aborted and the target branch
//     has not changed since the trace started (first committer wins); commit
//     replaces the target's content with T's.

// Res is the observable result of one statement.
type Res struct {
	Kind     string // "ok", "error", "abort" (the statement aborted its trace), "skipped" (trace already aborted)
	Code     uint16
	Cols     []string
	Rows     []string // canonical; sorted unless ordered
	Affected uint64
	InsertID uint64
	Note     string
}

func (r Res) String() string {
	switch r.Kind {
	case "ok":
		if r.Cols != nil {
			return fmt.Sprintf("ok cols=%v rows=%v", r.Cols, r.Rows)
		}
		return fmt.Sprintf("ok affected=%d insert_id=%d", r.Affected, r.InsertID)
	case "error":
		return fmt.Sprintf("error %d %s", r.Code, r.Note)
	}
	return r.Kind + " " + r.Note
}

// Outcome is everything a run of a case produced.
type Outcome struct {
	Setup       []Res        // results of setup statements (shared, parent, target, during)
	Stmts       [][]Res      // per op, per statement
	Decisions   []string     // per trace: COMMITTED / ABORTED
	AbortReason []string     // per trace
	Shared      State        // shared integration after the case
	SharedStart State        // shared integration at trace start
	Target      State        // target branch after finalization
	TargetStart State        // target branch at trace start
	Unsupported bool
}

// State is a logical database state: table -> canonical rows sorted.
type State map[string][]string

func (s State) String() string {
	var b strings.Builder
	for _, t := range Tables {
		fmt.Fprintf(&b, "%s: %v\n", t.Name, s[t.Name])
	}
	return b.String()
}

func (s State) Equal(o State) bool { return fmt.Sprint(s) == fmt.Sprint(o) }

// Oracle runs cases on plain databases <prefix>_shared, _parent, _tb, _L0, _T0, _L1, _T1.
type Oracle struct {
	Addr, User, Pass, Prefix string
	admin                    *client.Conn
}

func (o *Oracle) db(name string) string { return o.Prefix + "_" + name }

var oracleDBs = []string{"shared", "parent", "tb", "L0", "T0", "L1", "T1"}

// Setup creates the oracle databases.
func (o *Oracle) Setup() error {
	c, err := client.Connect(o.Addr, o.User, o.Pass, "")
	if err != nil {
		return err
	}
	o.admin = c
	for _, d := range oracleDBs {
		if _, err := c.Execute("DROP DATABASE IF EXISTS " + o.db(d)); err != nil {
			return err
		}
		if _, err := c.Execute("CREATE DATABASE " + o.db(d)); err != nil {
			return err
		}
		if _, err := c.Execute("USE " + o.db(d)); err != nil {
			return err
		}
		for _, s := range Schema {
			if _, err := c.Execute(s); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *Oracle) Close() {
	if o.admin != nil {
		o.admin.Close()
	}
}

func (o *Oracle) conn(db string) (*client.Conn, error) {
	return client.Connect(o.Addr, o.User, o.Pass, o.db(db))
}

// clone makes dst a full copy of src.
func (o *Oracle) clone(src, dst string) error {
	stmts := []string{"SET FOREIGN_KEY_CHECKS = 0"}
	for _, t := range Tables {
		stmts = append(stmts, fmt.Sprintf("DELETE FROM %s.%s", o.db(dst), t.Name),
			fmt.Sprintf("INSERT INTO %s.%s SELECT * FROM %s.%s", o.db(dst), t.Name, o.db(src), t.Name))
	}
	stmts = append(stmts, "SET FOREIGN_KEY_CHECKS = 1")
	for _, s := range stmts {
		if _, err := o.admin.Execute(s); err != nil {
			return err
		}
	}
	return nil
}

func (o *Oracle) state(db string) (State, error) {
	return readState(o.admin, o.db(db)+".")
}

func readState(c *client.Conn, prefix string) (State, error) {
	st := State{}
	for _, t := range Tables {
		r, err := c.Execute(fmt.Sprintf("SELECT * FROM %s%s ORDER BY %s", prefix, t.Name, t.PK))
		if err != nil {
			return nil, err
		}
		rows := canonRows(r)
		st[t.Name] = rows
	}
	return st, nil
}

func canonRows(r *mysql.Result) []string {
	out := []string{}
	if r.Resultset == nil {
		return out
	}
	for i := 0; i < r.RowNumber(); i++ {
		var vals []string
		for j := 0; j < r.ColumnNumber(); j++ {
			v, _ := r.GetValue(i, j)
			if v == nil {
				vals = append(vals, "NULL")
			} else {
				s, _ := r.GetString(i, j)
				vals = append(vals, "'"+s+"'")
			}
		}
		out = append(out, strings.Join(vals, ","))
	}
	return out
}

func errCode(err error) uint16 {
	var me *mysql.MyError
	if errors.As(err, &me) {
		return me.Code
	}
	return 0xffff
}

// exec runs one statement and captures everything observable.
func exec(c *client.Conn, st Stmt) (Res, [][]string) {
	r, err := c.Execute(st.SQL)
	if err != nil {
		return Res{Kind: "error", Code: errCode(err), Note: err.Error()}, nil
	}
	res := Res{Kind: "ok", Affected: r.AffectedRows, InsertID: r.InsertId, Note: r.StatusMessage}
	if r.Resultset != nil && len(r.Fields) > 0 {
		for _, f := range r.Fields {
			res.Cols = append(res.Cols, string(f.Name)+":"+typeName(f.Type))
		}
		res.Rows = canonRows(r)
		if !st.Ordered {
			sort.Strings(res.Rows)
		}
	}
	var warns [][]string
	if r.Warnings > 0 {
		w, err := c.Execute("SHOW WARNINGS")
		if err == nil {
			for i := 0; i < w.RowNumber(); i++ {
				lv, _ := w.GetString(i, 0)
				code, _ := w.GetString(i, 1)
				msg, _ := w.GetString(i, 2)
				warns = append(warns, []string{lv, code, msg})
			}
		}
	}
	return res, warns
}

// typeName maps protocol type codes to the names database/sql reports.
func typeName(t uint8) string {
	switch t {
	case mysql.MYSQL_TYPE_TINY:
		return "TINYINT"
	case mysql.MYSQL_TYPE_SHORT:
		return "SMALLINT"
	case mysql.MYSQL_TYPE_LONG:
		return "INT"
	case mysql.MYSQL_TYPE_LONGLONG:
		return "BIGINT"
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		return "DECIMAL"
	case mysql.MYSQL_TYPE_VAR_STRING, mysql.MYSQL_TYPE_VARCHAR:
		return "VARCHAR"
	case mysql.MYSQL_TYPE_STRING:
		return "CHAR"
	case mysql.MYSQL_TYPE_DOUBLE:
		return "DOUBLE"
	}
	return fmt.Sprintf("T%d", t)
}

// writeSet: table -> key -> before/after, from complete states.
func writeSet(before, after State) string {
	var out []string
	for _, t := range Tables {
		b, a := keyed(before[t.Name]), keyed(after[t.Name])
		var keys []string
		for k := range b {
			keys = append(keys, k)
		}
		for k := range a {
			if _, ok := b[k]; !ok {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			if b[k] != a[k] {
				out = append(out, fmt.Sprintf("%s[%s]: %q -> %q", t.Name, k, b[k], a[k]))
			}
		}
	}
	return strings.Join(out, "; ")
}

func keyed(rows []string) map[string]string {
	m := map[string]string{}
	for _, r := range rows {
		k, _, _ := strings.Cut(r, ",")
		m[k] = r
	}
	return m
}

type oracleParticipant struct {
	role string
	l, t *client.Conn // l: legacy only
}

// Run executes a case.
func (o *Oracle) Run(c *Case) (*Outcome, error) {
	out := &Outcome{}
	setup := func(db string, stmts []string) error {
		cn, err := o.conn(db)
		if err != nil {
			return err
		}
		defer cn.Close()
		for _, s := range stmts {
			r, _ := exec(cn, Stmt{SQL: s})
			out.Setup = append(out.Setup, r)
		}
		return nil
	}
	// Shared integration starts from the base state.
	if _, err := o.admin.Execute("SET FOREIGN_KEY_CHECKS = 0"); err != nil {
		return nil, err
	}
	for i := len(Tables) - 1; i >= 0; i-- {
		if _, err := o.admin.Execute(fmt.Sprintf("DELETE FROM %s.%s", o.db("shared"), Tables[i].Name)); err != nil {
			return nil, err
		}
	}
	if _, err := o.admin.Execute("SET FOREIGN_KEY_CHECKS = 1"); err != nil {
		return nil, err
	}
	if err := setup("shared", append(append([]string{}, Base...), c.SharedSetup...)); err != nil {
		return nil, err
	}
	out.Setup = out.Setup[len(Base):]
	base := "shared"
	if c.Nested {
		if err := o.clone("shared", "parent"); err != nil {
			return nil, err
		}
		if err := setup("parent", c.ParentSetup); err != nil {
			return nil, err
		}
		base = "parent"
	}
	if err := o.clone(base, "tb"); err != nil {
		return nil, err
	}
	if err := setup("tb", c.TargetSetup); err != nil {
		return nil, err
	}
	var err error
	if out.SharedStart, err = o.state("shared"); err != nil {
		return nil, err
	}
	if out.TargetStart, err = o.state("tb"); err != nil {
		return nil, err
	}
	// Workspaces: full copies at trace start.
	parts := make([][]*oracleParticipant, len(c.Traces))
	for i, tr := range c.Traces {
		if err := o.clone("shared", fmt.Sprintf("L%d", i)); err != nil {
			return nil, err
		}
		if err := o.clone("tb", fmt.Sprintf("T%d", i)); err != nil {
			return nil, err
		}
		for _, role := range tr.Roles {
			p := &oracleParticipant{role: role}
			if p.t, err = o.conn(fmt.Sprintf("T%d", i)); err != nil {
				return nil, err
			}
			if role == "legacy" {
				if p.l, err = o.conn(fmt.Sprintf("L%d", i)); err != nil {
					return nil, err
				}
			}
			parts[i] = append(parts[i], p)
		}
	}
	defer func() {
		for _, ps := range parts {
			for _, p := range ps {
				p.t.Close()
				if p.l != nil {
					p.l.Close()
				}
			}
		}
	}()
	aborted := make([]string, len(c.Traces))
	targetChanged := false
	during := func() error {
		if len(c.DuringWrites) == 0 {
			return nil
		}
		n := len(out.Setup)
		if err := setup("tb", c.DuringWrites); err != nil {
			return err
		}
		for _, r := range out.Setup[n:] {
			if r.Kind == "ok" {
				targetChanged = true
			}
		}
		return nil
	}
	for oi, op := range c.Ops {
		if oi == c.DuringAt {
			if err := during(); err != nil {
				return nil, err
			}
		}
		p := parts[op.Trace][op.Participant]
		var results []Res
		if aborted[op.Trace] != "" {
			for range op.Stmts {
				results = append(results, Res{Kind: "skipped"})
			}
			out.Stmts = append(out.Stmts, results)
			continue
		}
		conns := []*client.Conn{p.t}
		if p.role == "legacy" {
			conns = []*client.Conn{p.l, p.t}
		}
		if op.Tx {
			for _, cn := range conns {
				if _, err := cn.Execute("BEGIN"); err != nil {
					return nil, err
				}
			}
		}
		for si, st := range op.Stmts {
			if aborted[op.Trace] != "" {
				results = append(results, Res{Kind: "skipped"})
				continue
			}
			if p.role == "aware" {
				r, _ := exec(p.t, st)
				results = append(results, r)
				continue
			}
			r, why, err := legacyStmt(p.l, p.t, st)
			if err != nil {
				return nil, err
			}
			if why != "" {
				aborted[op.Trace] = fmt.Sprintf("op %d stmt %d: %s", oi, si, why)
				results = append(results, Res{Kind: "abort", Note: why})
				for _, cn := range conns {
					_, _ = cn.Execute("ROLLBACK")
				}
				continue
			}
			results = append(results, r)
		}
		if op.Tx && aborted[op.Trace] == "" {
			end := "COMMIT"
			if op.Rollback {
				end = "ROLLBACK"
			}
			for _, cn := range conns {
				if _, err := cn.Execute(end); err != nil {
					return nil, err
				}
			}
		}
		out.Stmts = append(out.Stmts, results)
	}
	if c.DuringAt == len(c.Ops) {
		if err := during(); err != nil {
			return nil, err
		}
	}
	out.Decisions = make([]string, len(c.Traces))
	out.AbortReason = aborted
	for _, i := range c.FinalOrder {
		switch {
		case aborted[i] != "":
			out.Decisions[i] = "ABORTED"
		case targetChanged:
			out.Decisions[i] = "ABORTED"
			out.AbortReason[i] = "target changed since the trace started"
		default:
			out.Decisions[i] = "COMMITTED"
			if err := o.clone(fmt.Sprintf("T%d", i), "tb"); err != nil {
				return nil, err
			}
			targetChanged = true
		}
	}
	if out.Shared, err = o.state("shared"); err != nil {
		return nil, err
	}
	if out.Target, err = o.state("tb"); err != nil {
		return nil, err
	}
	return out, nil
}

// legacyStmt runs a legacy statement on L and T and decides equivalence.
// why is "" when equivalent.
func legacyStmt(l, t *client.Conn, st Stmt) (Res, string, error) {
	var before, after [2]State
	var res [2]Res
	var warns [2][][]string
	for i, c := range []*client.Conn{l, t} {
		var err error
		if !st.Read {
			if before[i], err = readState(c, ""); err != nil {
				return Res{}, "", err
			}
		}
		res[i], warns[i] = exec(c, st)
		if !st.Read && res[i].Kind == "ok" {
			if after[i], err = readState(c, ""); err != nil {
				return Res{}, "", err
			}
		}
	}
	a, b := res[0], res[1]
	switch {
	case a.Kind != b.Kind || a.Code != b.Code:
		return b, fmt.Sprintf("outcome differs (%s / %s)", a, b), nil
	case a.Kind == "error":
		return b, "", nil
	case a.Affected != b.Affected:
		return b, "affected rows differ", nil
	case a.InsertID != b.InsertID:
		return b, "insert id differs", nil
	case a.Note != b.Note:
		return b, "statement info differs", nil
	case fmt.Sprint(a.Cols) != fmt.Sprint(b.Cols):
		return b, "columns differ", nil
	case fmt.Sprint(a.Rows) != fmt.Sprint(b.Rows):
		return b, "rows differ", nil
	case fmt.Sprint(warns[0]) != fmt.Sprint(warns[1]):
		return b, "warnings differ", nil
	}
	if !st.Read {
		wa, wb := writeSet(before[0], after[0]), writeSet(before[1], after[1])
		if wa != wb {
			return b, fmt.Sprintf("write sets differ (%s / %s)", wa, wb), nil
		}
	}
	return b, "", nil
}
