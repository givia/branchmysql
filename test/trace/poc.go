package tracetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/rewrite"
	"github.com/givia/branchmysql/internal/trace"
)

// PoC runs cases through BranchMySQL: an in-process proxy on database DB
// (users app, aware, legacy) and an in-process coordinator. Its clients use
// database/sql with go-sql-driver (not the oracle's client library).
type PoC struct {
	Addr, User, Pass, DB string
	Verbose              bool

	proxyAddr string
	ln        net.Listener
	Coord     *trace.Coordinator
	cconn     *client.Conn
	app       *sql.DB
	pools     map[string]*sql.DB
	backend   *sql.DB
}

// Setup creates the database, branches its tables and starts the proxy.
func (p *PoC) Setup() error {
	root, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/", p.User, p.Pass, p.Addr))
	if err != nil {
		return err
	}
	defer root.Close()
	for _, s := range []string{"DROP DATABASE IF EXISTS " + p.DB, "CREATE DATABASE " + p.DB} {
		if _, err := root.Exec(s); err != nil {
			return err
		}
	}
	if p.backend, err = sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s", p.User, p.Pass, p.Addr, p.DB)); err != nil {
		return err
	}
	for _, s := range Schema {
		if _, err := p.backend.Exec(s); err != nil {
			return err
		}
	}
	px, err := proxy.New(proxy.Config{
		BackendAddr: p.Addr, BackendUser: p.User, BackendPassword: p.Pass, BackendDB: p.DB,
		Users:      map[string]string{"app": "secret", "aware": "secret", "legacy": "secret"},
		TraceRoles: map[string]string{"aware": proxy.RoleAware, "legacy": proxy.RoleLegacy},
		Rewrite:    rewrite.Options{Strategy: rewrite.Latest, PointLookups: true},
		Verbose:    p.Verbose, TraceLockWait: 5, TLSOff: true,
	})
	if err != nil {
		return err
	}
	if p.ln, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
		return err
	}
	go px.Serve(p.ln)
	p.proxyAddr = p.ln.Addr().String()
	p.pools = map[string]*sql.DB{}
	if p.app, err = p.open("app", ""); err != nil {
		return err
	}
	if _, err := p.app.Exec("BRANCH MANAGE hotels rooms notes"); err != nil {
		return err
	}
	if p.cconn, err = client.Connect(p.Addr, p.User, p.Pass, p.DB); err != nil {
		return err
	}
	cat := catalog.New(p.DB, "integration", "")
	if err := cat.Load(p.cconn); err != nil {
		return err
	}
	p.Coord = &trace.Coordinator{Cat: cat, LockWait: 5}
	return nil
}

func (p *PoC) Close() {
	if p.ln != nil {
		p.ln.Close()
	}
	for _, d := range p.pools {
		d.Close()
	}
	if p.cconn != nil {
		p.cconn.Close()
	}
	if p.backend != nil {
		p.backend.Close()
	}
}

func (p *PoC) open(user, branch string) (*sql.DB, error) {
	name := user
	if branch != "" {
		name += "+" + branch
	}
	if d := p.pools[name]; d != nil {
		return d, nil
	}
	d, err := sql.Open("mysql", fmt.Sprintf("%s:secret@tcp(%s)/%s?timeout=10s", name, p.proxyAddr, p.DB))
	if err != nil {
		return nil, err
	}
	p.pools[name] = d
	return d, nil
}

// pocExec runs a statement through database/sql and captures its result in
// the oracle's canonical form.
func pocExec(ctx context.Context, c *sql.Conn, prefix string, st Stmt) Res {
	if st.Read {
		rows, err := c.QueryContext(ctx, prefix+st.SQL)
		if err != nil {
			return errRes(err)
		}
		defer rows.Close()
		cts, err := rows.ColumnTypes()
		if err != nil {
			return errRes(err)
		}
		res := Res{Kind: "ok"}
		for _, ct := range cts {
			res.Cols = append(res.Cols, ct.Name()+":"+ct.DatabaseTypeName())
		}
		res.Rows = []string{}
		vals := make([]sql.RawBytes, len(cts))
		ptrs := make([]any, len(cts))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				return errRes(err)
			}
			var vs []string
			for _, v := range vals {
				if v == nil {
					vs = append(vs, "NULL")
				} else {
					vs = append(vs, "'"+string(v)+"'")
				}
			}
			res.Rows = append(res.Rows, strings.Join(vs, ","))
		}
		if err := rows.Err(); err != nil {
			return errRes(err)
		}
		if !st.Ordered {
			sort.Strings(res.Rows)
		}
		return res
	}
	r, err := c.ExecContext(ctx, prefix+st.SQL)
	if err != nil {
		return errRes(err)
	}
	n, _ := r.RowsAffected()
	id, _ := r.LastInsertId()
	return Res{Kind: "ok", Affected: uint64(n), InsertID: uint64(id)}
}

func errRes(err error) Res {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		msg := me.Message
		switch {
		case strings.Contains(msg, "unsupported in a trace"):
			return Res{Kind: "unsupported", Code: me.Number, Note: msg}
		case strings.Contains(msg, " aborted"):
			return Res{Kind: "abort", Code: me.Number, Note: msg}
		case strings.Contains(msg, "BranchMySQL: trace ") && strings.Contains(msg, " is "):
			return Res{Kind: "inactive", Code: me.Number, Note: msg}
		}
		return Res{Kind: "error", Code: me.Number, Note: msg}
	}
	return Res{Kind: "error", Code: 0xffff, Note: err.Error()}
}

func comment(t *trace.Trace) string {
	return fmt.Sprintf("/*traceparent='00-%s-%016x-01',tracestate='bm%%3D%s'*/ ", t.TraceID, time.Now().UnixNano()&0xffffffffffff|1, t.Token)
}

// PoCExtra is what only the BranchMySQL run can show.
type PoCExtra struct {
	Historical      State  // target branch AT its starting revision, after finalization
	RootHeadBefore  int64  // physical: shared integration's head revision before the traces
	RootHeadAfter   int64  // ... and after
	RootRowsBefore  string // physical checksum of shared integration's rows
	RootRowsAfter   string
	PublishedRows   int64
	WorkspacesLeft  int
	FinalizeLatency []time.Duration
}

// Run executes a case.
func (p *PoC) Run(c *Case) (*Outcome, *PoCExtra, error) {
	ctx := context.Background()
	out := &Outcome{}
	ex := &PoCExtra{}
	app, err := p.app.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer app.Close()
	run := func(stmts []string) {
		for _, s := range stmts {
			out.Setup = append(out.Setup, pocExec(ctx, app, "", Stmt{SQL: s}))
		}
	}
	must := func(s string) error {
		_, err := app.ExecContext(ctx, s)
		return err
	}
	// Shared integration back to the base state, then the case's writes.
	if err := must("BRANCH USE integration"); err != nil {
		return nil, nil, err
	}
	for i := len(Tables) - 1; i >= 0; i-- {
		if err := must("DELETE FROM " + Tables[i].Name); err != nil {
			return nil, nil, err
		}
	}
	for _, s := range Base {
		if err := must(s); err != nil {
			return nil, nil, err
		}
	}
	run(c.SharedSetup)
	target := fmt.Sprintf("t%d", c.Seed)
	parent := fmt.Sprintf("p%d", c.Seed)
	for _, b := range []string{target, parent} {
		_ = must("BRANCH DELETE " + b)
	}
	if c.Nested {
		if err := must("BRANCH CREATE " + parent + " FROM integration"); err != nil {
			return nil, nil, err
		}
		if err := must("BRANCH USE " + parent); err != nil {
			return nil, nil, err
		}
		run(c.ParentSetup)
		if err := must("BRANCH CREATE " + target + " FROM " + parent); err != nil {
			return nil, nil, err
		}
	} else if err := must("BRANCH CREATE " + target + " FROM integration"); err != nil {
		return nil, nil, err
	}
	if err := must("BRANCH USE " + target); err != nil {
		return nil, nil, err
	}
	run(c.TargetSetup)
	readState := func(branch string, at int64) (State, error) {
		if branch != "" {
			use := "BRANCH USE " + branch
			if at >= 0 {
				use += fmt.Sprintf(" AT %d", at)
			}
			if err := must(use); err != nil {
				return nil, err
			}
		}
		st := State{}
		for _, t := range Tables {
			r := pocExec(ctx, app, "", Stmt{SQL: fmt.Sprintf("SELECT * FROM %s ORDER BY %s", t.Name, t.PK), Read: true, Ordered: true})
			if r.Kind != "ok" {
				return nil, fmt.Errorf("reading %s: %s", t.Name, r)
			}
			st[t.Name] = r.Rows
		}
		return st, nil
	}
	if out.SharedStart, err = readState("integration", -1); err != nil {
		return nil, nil, err
	}
	if out.TargetStart, err = readState(target, -1); err != nil {
		return nil, nil, err
	}
	physical := func() (int64, string, error) {
		var head int64
		if err := p.backend.QueryRow("SELECT head_revision FROM _bm_branches WHERE id = 1").Scan(&head); err != nil {
			return 0, "", err
		}
		var sum []string
		for _, t := range Tables {
			var s sql.NullString
			if err := p.backend.QueryRow(fmt.Sprintf("SELECT CONCAT(COUNT(*), '/', IFNULL(SUM(CRC32(CONCAT_WS('|', %s, revision, is_deleted, superseded_at, IFNULL(hotel_id, 'N')))), 0)) FROM %s WHERE branch_id = 1", t.Cols, t.Name)).Scan(&s); err != nil {
				return 0, "", err
			}
			sum = append(sum, s.String)
		}
		return head, strings.Join(sum, " "), nil
	}
	if ex.RootHeadBefore, ex.RootRowsBefore, err = physical(); err != nil {
		return nil, nil, err
	}
	// Traces.
	traces := make([]*trace.Trace, len(c.Traces))
	conns := make([][]*sql.Conn, len(c.Traces))
	for i, tr := range c.Traces {
		if traces[i], err = p.Coord.Create(p.cconn, target, "", time.Minute); err != nil {
			return nil, nil, err
		}
		for _, role := range tr.Roles {
			d, err := p.open(role, "")
			if err != nil {
				return nil, nil, err
			}
			cn, err := d.Conn(ctx)
			if err != nil {
				return nil, nil, err
			}
			defer cn.Close()
			conns[i] = append(conns[i], cn)
		}
	}
	during := func() error {
		if len(c.DuringWrites) == 0 {
			return nil
		}
		if err := must("BRANCH USE " + target); err != nil {
			return err
		}
		run(c.DuringWrites)
		return nil
	}
	for oi, op := range c.Ops {
		if oi == c.DuringAt {
			if err := during(); err != nil {
				return nil, nil, err
			}
		}
		cn := conns[op.Trace][op.Participant]
		pre := comment(traces[op.Trace])
		var results []Res
		if op.Tx {
			if _, err := cn.ExecContext(ctx, "BEGIN"); err != nil {
				return nil, nil, err
			}
		}
		for _, st := range op.Stmts {
			results = append(results, pocExec(ctx, cn, pre, st))
		}
		if op.Tx {
			end := "COMMIT"
			if op.Rollback {
				end = "ROLLBACK"
			}
			// Without context, as database/sql's Tx.Commit sends it. After an
			// abort the session is no longer in a traced transaction; the
			// end statement then is an ordinary no-op.
			_, _ = cn.ExecContext(ctx, end)
		}
		out.Stmts = append(out.Stmts, results)
	}
	if c.DuringAt == len(c.Ops) {
		if err := during(); err != nil {
			return nil, nil, err
		}
	}
	out.Decisions = make([]string, len(c.Traces))
	out.AbortReason = make([]string, len(c.Traces))
	for _, i := range c.FinalOrder {
		t0 := time.Now()
		f, err := p.Coord.Finalize(p.cconn, traces[i].TraceID)
		if err != nil {
			return nil, nil, fmt.Errorf("finalize: %w", err)
		}
		ex.FinalizeLatency = append(ex.FinalizeLatency, time.Since(t0))
		out.Decisions[i] = f.Effective()
		out.AbortReason[i] = f.Reason
		if err := p.Coord.Cleanup(p.cconn, traces[i].TraceID); err != nil {
			return nil, nil, fmt.Errorf("cleanup: %w", err)
		}
	}
	if out.Shared, err = readState("integration", -1); err != nil {
		return nil, nil, err
	}
	if out.Target, err = readState(target, -1); err != nil {
		return nil, nil, err
	}
	// The target's history: as of its starting revision it still shows the
	// state the traces started from.
	if len(traces) > 0 {
		if ex.Historical, err = readState(target, traces[0].TargetStart); err != nil {
			return nil, nil, err
		}
	}
	if ex.RootHeadAfter, ex.RootRowsAfter, err = physical(); err != nil {
		return nil, nil, err
	}
	if err := p.backend.QueryRow("SELECT COUNT(*) FROM _bm_branches WHERE name LIKE '~%'").Scan(&ex.WorkspacesLeft); err != nil {
		return nil, nil, err
	}
	_ = must("BRANCH USE integration")
	for _, b := range []string{target, parent} {
		_ = must("BRANCH DELETE " + b)
	}
	return out, ex, nil
}
