package proxy

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
	"github.com/givia/branchmysql/internal/trace"
)

// Trace participation (docs/TRACE_ARCHITECTURE.md).
//
// A statement carries trace context in a sqlcommenter-style comment:
//
//	/*traceparent='00-<trace-id>-<span-id>-01',tracestate='bm=<token>'*/ SELECT ...
//
// The proxy user's configured role decides how it runs: "aware" sessions run
// it in the trace's target workspace; "legacy" sessions run it in the legacy
// reference workspace and in the target workspace and accept it only if both
// executions are equivalent. The trace's lock (trace.Gate) is held from the
// first traced statement of a local transaction until it ends.

// Trace roles.
const (
	RoleAware  = "aware"
	RoleLegacy = "legacy"
)

// traceContext is the context of one statement.
type traceContext struct {
	traceID, token string
}

var (
	reTraceparent = regexp.MustCompile(`traceparent\s*=\s*'([^']*)'`)
	reTracestate  = regexp.MustCompile(`tracestate\s*=\s*'([^']*)'`)
	reW3C         = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)
)

// parseTraceContext extracts the context from the statement's comments. It
// returns nil when the statement has none, and an error when it has a
// malformed one (which is never treated as "no context").
func parseTraceContext(sql string) (*traceContext, error) {
	if !strings.Contains(sql, "traceparent") {
		return nil, nil
	}
	// Only comments count: the context must not come from string literals.
	var comments []string
	for i := 0; i < len(sql); {
		switch {
		case strings.HasPrefix(sql[i:], "/*"):
			j := strings.Index(sql[i+2:], "*/")
			if j < 0 {
				return nil, traceErr(mysql.ER_PARSE_ERROR, "unterminated comment")
			}
			comments = append(comments, sql[i+2:i+2+j])
			i += j + 4
		case sql[i] == '\'' || sql[i] == '"' || sql[i] == '`':
			qc := sql[i]
			i++
			for i < len(sql) && sql[i] != qc {
				if sql[i] == '\\' && qc != '`' {
					i++
				}
				i++
			}
			i++
		default:
			i++
		}
	}
	var tc *traceContext
	for _, c := range comments {
		m := reTraceparent.FindStringSubmatch(c)
		if m == nil {
			continue
		}
		if tc != nil {
			return nil, traceErr(mysql.ER_PARSE_ERROR, "more than one trace context in the statement")
		}
		tp, err := url.QueryUnescape(m[1])
		if err != nil {
			return nil, traceErr(mysql.ER_PARSE_ERROR, "malformed traceparent")
		}
		w := reW3C.FindStringSubmatch(tp)
		if w == nil || w[1] == "ff" || !trace.ValidTraceID(w[2]) {
			return nil, traceErr(mysql.ER_PARSE_ERROR, fmt.Sprintf("malformed traceparent %q", tp))
		}
		tc = &traceContext{traceID: w[2]}
		if ms := reTracestate.FindStringSubmatch(c); ms != nil {
			st, err := url.QueryUnescape(ms[1])
			if err != nil {
				return nil, traceErr(mysql.ER_PARSE_ERROR, "malformed tracestate")
			}
			for _, member := range strings.Split(st, ",") {
				k, v, ok := strings.Cut(strings.TrimSpace(member), "=")
				if ok && k == "bm" {
					tc.token = v
				}
			}
		}
		if tc.token == "" {
			return nil, traceErr(mysql.ER_ACCESS_DENIED_ERROR, "trace context without a BranchMySQL token (tracestate bm=...)")
		}
	}
	return tc, nil
}

func traceErr(code uint16, msg string) error {
	return mysql.NewError(code, "BranchMySQL: "+msg)
}

// traceState is a session's participation.
type traceState struct {
	ctx      *traceContext // trace of the open local transaction (gate held)
	gate     traceGate
	gateConn *client.Conn
	home     *catalog.Branch // the session's own branch, for statements without context
	shadow   *Session        // legacy: the session's twin in the reference workspace
}

func (s *Session) role() string {
	user, _ := splitUser(s.conn.GetUser())
	return s.p.cfg.TraceRoles[user]
}

func (s *Session) participant() string {
	user, _ := splitUser(s.conn.GetUser())
	return fmt.Sprintf("%s/%d", user, s.beConnID)
}

// txControl: statements allowed without context inside a traced local
// transaction (database/sql and most drivers send them without comments).
func txControl(st ast.StmtNode) bool {
	switch st.(type) {
	case *ast.CommitStmt, *ast.RollbackStmt, *ast.SavepointStmt, *ast.ReleaseSavepointStmt:
		return true
	}
	return false
}

// traceRoute decides how a statement runs. It returns traced = false for an
// ordinary statement. Errors are returned to the client; when the statement
// belonged to (or broke) a traced transaction the trace is aborted first.
func (s *Session) traceRoute(sql string) (traced bool, err error) {
	tc, perr := parseTraceContext(sql)
	bound := s.tr != nil && s.tr.gate != nil
	if perr != nil {
		if bound {
			return false, s.traceAbort("malformed trace context: " + perr.Error())
		}
		return false, perr
	}
	if bound {
		if tc == nil {
			if st, err := s.parser.ParseOneStmt(sql, "", ""); err == nil && txControl(st) {
				return true, nil
			}
			return false, s.traceAbort("statement without trace context inside a traced local transaction")
		}
		if tc.traceID != s.tr.ctx.traceID || tc.token != s.tr.ctx.token {
			return false, s.traceAbort("statement of another trace inside a traced local transaction")
		}
		return true, nil
	}
	role := s.role()
	if tc == nil {
		if role != "" && s.p.cfg.TraceRequired {
			return false, traceErr(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "this user must send trace context with every statement")
		}
		return false, s.traceHome()
	}
	if role == "" {
		return false, traceErr(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "this user has no trace role (aware or legacy) configured")
	}
	if isAdmin(sql) {
		return false, traceErr(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "BRANCH commands cannot run in a trace")
	}
	if s.inTx && (s.txStmts > 0 || s.tableLocks != nil) {
		return false, traceErr(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "a traced statement cannot join a local transaction that already ran untraced statements")
	}
	return true, s.traceBind(tc, role)
}

// traceSensitive reports whether a query must go through statement routing:
// the session is bound to a trace, or the query carries trace context.
func (s *Session) traceSensitive(query string) bool {
	if s.tr != nil && s.tr.gate != nil {
		return true
	}
	tc, err := parseTraceContext(query)
	return tc != nil || err != nil
}

// traceHome puts an untraced statement back on the session's own branch.
func (s *Session) traceHome() error {
	if s.tr == nil || s.tr.home == nil || s.branch == s.tr.home {
		return nil
	}
	return s.setBranch(s.tr.home, -1)
}

// traceBind acquires the trace's lock for a new local transaction and moves
// the session (and its legacy twin) into the workspaces.
func (s *Session) traceBind(tc *traceContext, role string) error {
	if s.tr == nil {
		s.tr = &traceState{}
	}
	if s.tr.home == nil || !trace.IsWorkspace(s.branch.Name) {
		s.tr.home = s.branch
	}
	if s.asOf >= 0 {
		return traceErr(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "a historical (AT) session cannot join a trace")
	}
	if s.p.dist != nil {
		return s.distBind(tc, role)
	}
	if s.tr.gateConn == nil {
		c, err := client.Connect(s.p.cfg.BackendAddr, s.p.cfg.BackendUser, s.p.cfg.BackendPassword, "")
		if err != nil {
			return err
		}
		s.tr.gateConn = c
	}
	g, err := trace.Acquire(s.tr.gateConn, s.p.cat, tc.traceID, tc.token, s.participant(), role, s.p.cfg.TraceLockWait)
	if err != nil {
		var ge *trace.GateError
		if errors.As(err, &ge) {
			return mysql.NewError(ge.Code, ge.Msg)
		}
		s.tr.gateConn.Close()
		s.tr.gateConn = nil
		return err
	}
	s.tr.gate, s.tr.ctx = g, tc
	fail := func(err error) error { return s.traceAbort(err.Error()) }
	tws, err := s.p.cat.BranchByID(s.be, g.Trace.TargetWS)
	if err != nil || tws == nil {
		return fail(fmt.Errorf("target workspace %d not found", g.Trace.TargetWS))
	}
	if err := s.setBranch(tws, -1); err != nil {
		return fail(err)
	}
	if role != RoleLegacy {
		return nil
	}
	lws, err := s.p.cat.BranchByID(s.be, g.Trace.LegacyWS)
	if err != nil || lws == nil {
		return fail(fmt.Errorf("legacy workspace %d not found", g.Trace.LegacyWS))
	}
	if s.tr.shadow == nil {
		sh, err := s.newShadow()
		if err != nil {
			return fail(err)
		}
		s.tr.shadow = sh
	}
	if err := s.tr.shadow.setBranch(lws, -1); err != nil {
		return fail(err)
	}
	if err := s.syncShadow(); err != nil {
		return fail(err)
	}
	return nil
}

// traceRelease ends the hold when the local transaction has ended.
func (s *Session) traceRelease() {
	if s.tr == nil || s.tr.gate == nil || s.inTx {
		return
	}
	if sh := s.tr.shadow; sh != nil && sh.inTx {
		_ = s.traceAbort("the legacy reference workspace still has an open transaction after the target workspace's ended")
		return
	}
	if err := s.tr.gate.Release(); err != nil {
		s.tr.gateConn.Close()
		s.tr.gateConn = nil
	}
	s.tr.gate, s.tr.ctx = nil, nil
}

// traceAbort durably aborts the bound trace, rolls back the local
// transactions in both workspaces and returns the error for the client.
func (s *Session) traceAbort(reason string) error {
	if s.tr == nil || s.tr.gate == nil {
		return traceErr(mysql.ER_UNKNOWN_ERROR, reason)
	}
	id := s.tr.ctx.traceID
	s.logf("trace %s aborted: %s", id, reason)
	if err := s.tr.gate.Abort(fmt.Sprintf("%s: %s", s.participant(), reason)); err != nil {
		s.tr.gateConn.Close()
		s.tr.gateConn = nil
	}
	s.tr.gate, s.tr.ctx = nil, nil
	if s.inTx {
		_, _ = s.rollbackTx()
	}
	if sh := s.tr.shadow; sh != nil && sh.inTx {
		_, _ = sh.rollbackTx()
	}
	s.distAbortGlobal(id, reason)
	return mysql.NewError(trace.ErrTraceAborted, fmt.Sprintf("BranchMySQL: trace %s aborted: %s", id, reason))
}

func (s *Session) traceClose() {
	if s.tr == nil {
		return
	}
	if s.tr.gate != nil {
		// Disconnect inside a traced local transaction: its work is rolled
		// back; the trace itself can continue (the transaction never
		// committed into the workspace).
		_ = s.tr.gate.Release()
	}
	if s.tr.gateConn != nil {
		s.tr.gateConn.Close()
	}
	if sh := s.tr.shadow; sh != nil {
		sh.close()
	}
}

// ---------------------------------------------------------------------------
// Statement admission

// traceAdmit refuses statements whose effects could leave the workspaces or
// whose equivalence cannot be established. Nil means admitted.
func (s *Session) traceAdmit(x *rewrite.Ctx, st ast.StmtNode, legacy bool) string {
	switch n := st.(type) {
	case *ast.SelectStmt:
		if n.SelectIntoOpt != nil && n.SelectIntoOpt.Tp != ast.SelectIntoVars {
			return "SELECT ... INTO OUTFILE/DUMPFILE"
		}
	case *ast.SetOprStmt, *ast.ShowStmt, *ast.UseStmt, *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt,
		*ast.SavepointStmt, *ast.ReleaseSavepointStmt, *ast.DoStmt:
	case *ast.ExplainStmt:
		if legacy {
			return "EXPLAIN in a legacy statement (plans differ between workspaces)"
		}
	case *ast.SetStmt:
		for _, v := range n.Variables {
			if v.IsGlobal {
				return "SET GLOBAL"
			}
		}
	case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt:
		for _, tn := range dmlTargets(st) {
			if x.ManagedTable(tn) == nil {
				return fmt.Sprintf("writing table %s, which is not branched (its changes would not be private)", tn.Name.O)
			}
		}
	default:
		return fmt.Sprintf("statement %T", st)
	}
	if legacy {
		if f := nondeterministic(st); f != "" {
			return fmt.Sprintf("function %s() in a legacy statement (its result differs between the two executions)", f)
		}
	}
	return ""
}

// dmlTargets lists the tables a DML statement may write (all tables of an
// UPDATE's or DELETE's table references, conservatively).
func dmlTargets(st ast.StmtNode) []*ast.TableName {
	var refs *ast.TableRefsClause
	switch n := st.(type) {
	case *ast.InsertStmt:
		refs = n.Table
	case *ast.UpdateStmt:
		refs = n.TableRefs
	case *ast.DeleteStmt:
		if n.IsMultiTable && n.Tables != nil {
			return n.Tables.Tables
		}
		refs = n.TableRefs
	}
	if refs == nil || refs.TableRefs == nil {
		return nil
	}
	var out []*ast.TableName
	var walk func(r ast.ResultSetNode)
	walk = func(r ast.ResultSetNode) {
		switch v := r.(type) {
		case *ast.Join:
			walk(v.Left)
			if v.Right != nil {
				walk(v.Right)
			}
		case *ast.TableSource:
			if tn, ok := v.Source.(*ast.TableName); ok {
				out = append(out, tn)
			}
		}
	}
	walk(refs.TableRefs)
	return out
}

var nondetFuncs = map[string]bool{
	"uuid": true, "uuid_short": true, "sysdate": true, "connection_id": true,
	"get_lock": true, "release_lock": true, "release_all_locks": true, "is_free_lock": true, "is_used_lock": true,
	"benchmark": true, "load_file": true, "random_bytes": true, "row_count": true, "found_rows": true,
	"ps_current_thread_id": true, "ps_thread_id": true, "sleep": true, "source_pos_wait": true, "master_pos_wait": true,
}

type nondetFinder struct{ found string }

func (f *nondetFinder) Enter(n ast.Node) (ast.Node, bool) {
	if c, ok := n.(*ast.FuncCallExpr); ok {
		name := c.FnName.L
		if nondetFuncs[name] || (name == "rand" && len(c.Args) == 0) {
			if f.found == "" {
				f.found = strings.ToUpper(name)
			}
		}
		if c.Schema.L != "" && f.found == "" {
			f.found = c.Schema.O + "." + c.FnName.O
		}
	}
	return n, false
}
func (f *nondetFinder) Leave(n ast.Node) (ast.Node, bool) { return n, true }

func nondeterministic(st ast.StmtNode) string {
	f := &nondetFinder{}
	st.Accept(f)
	if sel, ok := st.(*ast.SelectStmt); ok && sel.SelectStmtOpts != nil && sel.SelectStmtOpts.CalcFoundRows {
		return "SQL_CALC_FOUND_ROWS"
	}
	return f.found
}

// ---------------------------------------------------------------------------
// Legacy dual execution

// newShadow opens the session's twin: a session without a client, on its own
// backend connection, used to run legacy statements in the reference
// workspace.
func (s *Session) newShadow() (*Session, error) {
	sh := newSession(s.p)
	sh.db = s.db
	foundRows := s.conn.HasCapability(mysql.CLIENT_FOUND_ROWS)
	be, err := client.Connect(s.p.cfg.BackendAddr, s.p.cfg.BackendUser, s.p.cfg.BackendPassword, s.db, func(bc *client.Conn) error {
		if foundRows {
			return bc.SetCapability(mysql.CLIENT_FOUND_ROWS)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sh.be = be
	r, err := be.Execute("SELECT CONNECTION_ID()")
	if err != nil {
		be.Close()
		return nil, err
	}
	sh.beConnID, _ = r.GetInt(0, 0)
	sh.isShadow = true
	return sh, nil
}

// Session variables not copied to the twin: per-connection identity, the
// pinned timestamp, replication state, and what the proxy manages itself.
var shadowSkip = map[string]bool{
	"pseudo_thread_id": true, "timestamp": true, "rand_seed1": true, "rand_seed2": true,
	"original_commit_timestamp": true, "original_server_version": true, "immediate_server_version": true,
	"gtid_next": true, "transaction_isolation": true, "transaction_read_only": true, "autocommit": true,
	"warning_count": true, "error_count": true, "statement_id": true,
}

func sessionVars(be *client.Conn) (map[string]string, error) {
	r, err := be.Execute("SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.variables_by_thread WHERE THREAD_ID = PS_CURRENT_THREAD_ID()")
	if err != nil {
		return nil, err
	}
	m := map[string]string{}
	for i := 0; i < r.RowNumber(); i++ {
		k, _ := r.GetString(i, 0)
		v, _ := r.GetString(i, 1)
		m[k] = v
	}
	return m, nil
}

func userVars(be *client.Conn) (map[string]string, error) {
	r, err := be.Execute("SELECT VARIABLE_NAME, IFNULL(HEX(VARIABLE_VALUE), 'NULL') FROM performance_schema.user_variables_by_thread WHERE THREAD_ID = PS_CURRENT_THREAD_ID()")
	if err != nil {
		return nil, err
	}
	m := map[string]string{}
	for i := 0; i < r.RowNumber(); i++ {
		k, _ := r.GetString(i, 0)
		v, _ := r.GetString(i, 1)
		m[k] = v
	}
	return m, nil
}

var reNumber = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)

// syncShadow gives the twin the session's settings before a local
// transaction. A setting that cannot be made equal refuses the operation:
// the reference execution would not be the one the legacy service would get.
func (s *Session) syncShadow() error {
	sh := s.tr.shadow
	if sh.db != s.db {
		if err := sh.UseDB(s.db); err != nil {
			return err
		}
	}
	pv, err := sessionVars(s.be)
	if err != nil {
		return err
	}
	sv, err := sessionVars(sh.be)
	if err != nil {
		return err
	}
	// SET NAMES first: it also sets the collation carried by
	// character_set_results (used in result metadata), which reading the
	// variable back does not show.
	if _, err := sh.be.Execute(fmt.Sprintf("SET NAMES %s COLLATE %s",
		catalog.QuoteString(pv["character_set_connection"], false), catalog.QuoteString(pv["collation_connection"], false))); err != nil {
		return err
	}
	if sv, err = sessionVars(sh.be); err != nil {
		return err
	}
	var sets []string
	for k, v := range pv {
		if shadowSkip[k] || sv[k] == v {
			continue
		}
		lit := catalog.QuoteString(v, false)
		if reNumber.MatchString(v) {
			lit = v
		}
		sets = append(sets, fmt.Sprintf("@@SESSION.%s = %s", catalog.QuoteIdent(k), lit))
	}
	sort.Strings(sets)
	for _, set := range sets {
		_, _ = sh.be.Execute("SET " + set) // verified below
	}
	if len(sets) > 0 {
		if sv, err = sessionVars(sh.be); err != nil {
			return err
		}
		for k, v := range pv {
			if !shadowSkip[k] && sv[k] != v {
				return fmt.Errorf("session variable %s cannot be reproduced in the reference workspace (%q vs %q)", k, v, sv[k])
			}
		}
	}
	pu, err := userVars(s.be)
	if err != nil {
		return err
	}
	su, err := userVars(sh.be)
	if err != nil {
		return err
	}
	if fmt.Sprint(pu) != fmt.Sprint(su) {
		return fmt.Errorf("user variables set outside traced statements differ from the reference workspace's (unsupported)")
	}
	sh.autocommit, sh.sessIso, sh.nextIso = s.autocommit, s.sessIso, s.nextIso
	sh.opts = s.opts
	if err := sh.refreshSQLMode(); err != nil {
		return err
	}
	if s.inTx && !sh.inTx {
		// BEGIN arrived (untraced) before the first traced statement.
		if _, err := sh.handle("BEGIN", nil, false); err != nil {
			return err
		}
	}
	return nil
}

// outcome is everything observable about one execution.
type outcome struct {
	err      error
	res      *mysql.Result
	warnings [][]string
	writes   map[string]map[string][2]string // table -> key -> before, after
}

func (o *outcome) code() uint16 {
	var me *mysql.MyError
	if errors.As(o.err, &me) {
		return me.Code
	}
	if o.err != nil {
		return 0xffff
	}
	return 0
}

// legacyExec runs a legacy statement in the reference workspace and in the
// target workspace and returns the target's result if they are equivalent.
func (s *Session) legacyExec(sql string, args []any, binary bool) (*mysql.Result, error) {
	sh := s.tr.shadow
	st, err := s.parser.ParseOneStmt(sql, "", "")
	if err != nil {
		return nil, s.traceAbort("statement could not be parsed, so its equivalence cannot be established")
	}
	x := s.ctx()
	if why := s.traceAdmit(x, st, true); why != "" {
		return nil, s.traceAbort("unsupported in a trace: " + why)
	}
	if _, ok := st.(*ast.CommitStmt); ok {
		return s.legacyCommit(sql)
	}
	// An autocommit write gets an explicit transaction in both workspaces,
	// so that its two commits go through legacyCommit.
	auto := false
	switch st.(type) {
	case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt:
		if !s.inTx && !sh.inTx {
			auto = true
			if _, err := sh.handle("BEGIN", nil, false); err != nil {
				return nil, s.traceAbort(err.Error())
			}
			if _, err := s.handle0("BEGIN", nil, false); err != nil {
				return nil, s.traceAbort(err.Error())
			}
		}
	}
	r, err := s.legacyStmt(st, x, sql, args, binary)
	if err != nil || !auto {
		if err != nil && auto && s.tr.gate != nil {
			// The same error in both workspaces: end the wrapping
			// transactions as autocommit would have (the failed statement
			// changed nothing).
			if _, cerr := s.legacyCommit("COMMIT"); cerr != nil {
				return nil, cerr
			}
		}
		return r, err
	}
	if _, err := s.legacyCommit("COMMIT"); err != nil {
		return nil, err
	}
	return r, nil
}

// traceCheck aborts the local transaction (and confirms the trace's abort)
// if an abort was requested meanwhile, before a commit is acknowledged.
func (s *Session) traceCheck() error {
	reason, err := s.tr.gate.Check()
	if err != nil {
		return s.traceAbort("checking the trace before commit: " + err.Error())
	}
	if reason != "" {
		return s.traceAbort(reason)
	}
	return nil
}

// legacyCommit commits the participant's local transaction in the reference
// and then the target workspace. The gate is still held: a crash between the
// two commits leaves the participant's MarkStopped request, which aborts the
// trace.
func (s *Session) legacyCommit(sql string) (*mysql.Result, error) {
	sh := s.tr.shadow
	if err := s.traceCheck(); err != nil {
		return nil, err
	}
	_, errL := sh.handle(sql, nil, false)
	if err := TestHook("legacy.between-commits"); err != nil {
		s.simulateCrash()
		return nil, err
	}
	r, errT := s.handle0(sql, nil, false)
	if errL != nil || errT != nil {
		return nil, s.traceAbort(fmt.Sprintf("commit failed in one workspace (reference: %s, target: %s)", errText(errL), errText(errT)))
	}
	return r, nil
}

// simulateCrash drops every backend connection of the session without a
// further statement, as if the proxy process had died: InnoDB rolls back what
// is uncommitted and releases the trace lock.
func (s *Session) simulateCrash() {
	if s.tr != nil {
		if s.tr.gateConn != nil {
			s.tr.gateConn.Close()
			s.tr.gateConn = nil
		}
		s.tr.gate, s.tr.ctx = nil, nil
		if sh := s.tr.shadow; sh != nil {
			sh.be.Close()
			s.tr.shadow = nil
		}
	}
	s.be.Close()
	s.broken = true
}

// TestHook lets tests inject failures in the proxy (nil in production). An
// error simulates the proxy dying at that point: the session's connections
// are closed without further statements.
var TestHook = func(point string) error { return nil }

// legacyStmt executes one statement in both workspaces and compares.
func (s *Session) legacyStmt(st ast.StmtNode, x *rewrite.Ctx, sql string, args []any, binary bool) (*mysql.Result, error) {
	sh := s.tr.shadow
	var err error
	// Same NOW() / CURRENT_TIMESTAMP in both executions.
	ts := fmt.Sprintf("SET timestamp = %.6f", float64(time.Now().UnixMicro())/1e6)
	if _, err := s.be.Execute(ts); err != nil {
		return nil, s.traceAbort(err.Error())
	}
	if _, err := sh.be.Execute(ts); err != nil {
		return nil, s.traceAbort(err.Error())
	}
	defer func() {
		_, _ = s.be.Execute("SET timestamp = DEFAULT")
		if sh.be != nil {
			_, _ = sh.be.Execute("SET timestamp = DEFAULT")
		}
	}()
	var tables []*catalog.Table
	isDML := false
	switch st.(type) {
	case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt:
		isDML = true
		tables = s.footprint(x, st)
	}
	inject, why := s.autoIncPlan(x, st, sql)
	if why != "" {
		return nil, s.traceAbort("unsupported in a trace: " + why)
	}
	var before [2]map[string]map[string]string
	if isDML {
		for i, w := range []*Session{sh, s} {
			if before[i], err = w.tableStates(tables); err != nil {
				return nil, s.traceAbort("capturing the state before the write: " + err.Error())
			}
		}
	}
	// Reference execution first: it decides generated ids.
	var outs [2]*outcome
	outs[0] = &outcome{}
	outs[0].res, outs[0].err = sh.handle(sql, args, binary)
	sqlT, argsT := sql, args
	if inject != nil && outs[0].err == nil && outs[0].res != nil && outs[0].res.InsertId != 0 {
		if sqlT, err = inject(outs[0].res.InsertId, args); err != nil {
			return nil, s.traceAbort("supplying the generated id to the target workspace: " + err.Error())
		}
		argsT = nil
	}
	if err := TestHook("legacy.between-executions"); err != nil {
		s.simulateCrash()
		return nil, err
	}
	outs[1] = &outcome{}
	if argsT == nil && args != nil {
		outs[1].res, outs[1].err = s.handle0(sqlT, nil, false)
	} else {
		outs[1].res, outs[1].err = s.handle0(sqlT, argsT, binary)
	}
	if outs[1].err != nil {
		outs[1].err = unwrapMyError(outs[1].err)
	}
	if outs[1].err == nil && inject != nil && outs[0].res != nil && outs[0].res.InsertId != 0 {
		// LAST_INSERT_ID() as in the reference execution.
		s.captureWarnings(outs[1].res)
		if _, err := s.be.Execute(fmt.Sprintf("SELECT LAST_INSERT_ID(%d)", outs[0].res.InsertId)); err != nil {
			return nil, s.traceAbort(err.Error())
		}
		outs[1].res.InsertId = outs[0].res.InsertId
	}
	for i, w := range []*Session{sh, s} {
		o := outs[i]
		if o.err == nil {
			o.warnings = w.statementWarnings(o.res)
		}
	}
	if isDML {
		for i, w := range []*Session{sh, s} {
			if outs[i].err != nil {
				continue
			}
			after, err := w.tableStates(tables)
			if err != nil {
				return nil, s.traceAbort("capturing the state after the write: " + err.Error())
			}
			outs[i].writes = diffStates(before[i], after)
		}
	}
	if err := TestHook("legacy.before-compare"); err != nil {
		s.simulateCrash()
		return nil, err
	}
	if why := equivalent(st, outs[0], outs[1]); why != "" {
		return nil, s.traceAbort("legacy statement not equivalent in the reference and target workspaces: " + why)
	}
	if sh.inTx != s.inTx {
		return nil, s.traceAbort("transaction state differs between the reference and target workspaces")
	}
	if outs[1].err != nil {
		return nil, outs[1].err
	}
	return outs[1].res, nil
}

// statementWarnings returns the statement's warnings and keeps them for the
// client's SHOW WARNINGS (the proxy runs statements of its own afterwards).
func (s *Session) statementWarnings(r *mysql.Result) [][]string {
	if r == nil || r.Warnings == 0 {
		return nil
	}
	w := s.lastWarnings
	if w == nil {
		if w2, err := s.be.Execute("SHOW WARNINGS"); err == nil {
			w = w2
		}
	}
	if w == nil {
		return [][]string{{"unavailable"}}
	}
	s.lastWarnings = w
	s.keepWarnings = true
	var out [][]string
	for i := 0; i < w.RowNumber(); i++ {
		var row []string
		for j := 0; j < w.ColumnNumber(); j++ {
			v, _ := w.GetString(i, j)
			row = append(row, v)
		}
		out = append(out, row)
	}
	return out
}

// footprint: the branched tables a write statement can change, with the
// tables reachable from them through foreign keys (cascades).
func (s *Session) footprint(x *rewrite.Ctx, st ast.StmtNode) []*catalog.Table {
	seen := map[string]bool{}
	var out []*catalog.Table
	var add func(t *catalog.Table)
	add = func(t *catalog.Table) {
		if t == nil || seen[t.Name] {
			return
		}
		seen[t.Name] = true
		out = append(out, t)
		for _, c := range s.p.cat.Children(t.Name) {
			add(c.Child)
		}
	}
	for _, tn := range rewrite.TableNames(st) {
		add(x.ManagedTable(tn))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// tableStates reads the logical content of tables as this session sees it
// (its branch, its own uncommitted rows): table -> key -> row.
func (s *Session) tableStates(tables []*catalog.Table) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	for _, t := range tables {
		cols := append([]string{}, t.Columns...)
		if t.HiddenKey() {
			cols = append(cols, catalog.HiddenPK)
		}
		var qc []string
		for _, c := range cols {
			qc = append(qc, catalog.QuoteIdent(c))
		}
		x := s.ctx()
		st, err := x.ParseOne(fmt.Sprintf("SELECT %s FROM %s.%s", strings.Join(qc, ", "), catalog.QuoteIdent(s.p.cat.DB), catalog.QuoteIdent(t.Name)))
		if err != nil {
			return nil, err
		}
		if _, err := x.Rewrite(st); err != nil {
			return nil, err
		}
		sql, err := x.Restore(st)
		if err != nil {
			return nil, err
		}
		r, err := s.be.Execute(sql)
		if err != nil {
			return nil, err
		}
		pkIdx := []int{}
		for _, p := range t.PK {
			for i, c := range cols {
				if c == p {
					pkIdx = append(pkIdx, i)
				}
			}
		}
		rows := map[string]string{}
		for i := 0; i < r.RowNumber(); i++ {
			vals := rowStrings(r, i)
			var k []string
			for _, j := range pkIdx {
				k = append(k, vals[j])
			}
			rows[strings.Join(k, "\x00")] = strings.Join(vals, "\x00")
		}
		out[t.Name] = rows
	}
	return out, nil
}

// rowStrings renders row i with NULL distinguished from every string.
func rowStrings(r *mysql.Result, i int) []string {
	out := make([]string, r.ColumnNumber())
	for j := range out {
		v, _ := r.GetValue(i, j)
		if v == nil {
			out[j] = "\x01NULL"
			continue
		}
		switch b := v.(type) {
		case []byte:
			out[j] = "s:" + string(b)
		case string:
			out[j] = "s:" + b
		default:
			out[j] = fmt.Sprintf("%T:%v", v, v)
		}
	}
	return out
}

func diffStates(before, after map[string]map[string]string) map[string]map[string][2]string {
	out := map[string]map[string][2]string{}
	for t, a := range after {
		b := before[t]
		ch := map[string][2]string{}
		for k, v := range a {
			if b[k] != v {
				ch[k] = [2]string{b[k], v}
			}
		}
		for k, v := range b {
			if _, ok := a[k]; !ok {
				ch[k] = [2]string{v, ""}
			}
		}
		if len(ch) > 0 {
			out[t] = ch
		}
	}
	return out
}

// equivalent compares two executions; "" when they are equivalent.
func equivalent(st ast.StmtNode, a, b *outcome) string {
	if a.code() != b.code() {
		return fmt.Sprintf("outcome differs (reference: %s, target: %s)", errText(a.err), errText(b.err))
	}
	if a.err != nil {
		return "" // the same error in both: nothing happened in either
	}
	ra, rb := a.res, b.res
	if (ra == nil) != (rb == nil) {
		return "result differs"
	}
	if ra != nil {
		if ra.AffectedRows != rb.AffectedRows {
			return fmt.Sprintf("affected rows differ (%d vs %d)", ra.AffectedRows, rb.AffectedRows)
		}
		if ra.InsertId != rb.InsertId {
			return fmt.Sprintf("insert id differs (%d vs %d)", ra.InsertId, rb.InsertId)
		}
		if ra.StatusMessage != rb.StatusMessage {
			return fmt.Sprintf("statement info differs (%q vs %q)", ra.StatusMessage, rb.StatusMessage)
		}
		if why := sameResultset(st, ra.Resultset, rb.Resultset); why != "" {
			return why
		}
	}
	if fmt.Sprint(a.warnings) != fmt.Sprint(b.warnings) {
		return fmt.Sprintf("warnings differ (%v vs %v)", a.warnings, b.warnings)
	}
	if why := sameWrites(a.writes, b.writes); why != "" {
		return why
	}
	return ""
}

func errText(err error) string {
	if err == nil {
		return "success"
	}
	return err.Error()
}

func sameWrites(a, b map[string]map[string][2]string) string {
	var tables []string
	for t := range a {
		tables = append(tables, t)
	}
	for t := range b {
		if _, ok := a[t]; !ok {
			tables = append(tables, t)
		}
	}
	sort.Strings(tables)
	for _, t := range tables {
		wa, wb := a[t], b[t]
		if len(wa) != len(wb) {
			return fmt.Sprintf("write set of %s differs (%d vs %d rows changed)", t, len(wa), len(wb))
		}
		for k, va := range wa {
			vb, ok := wb[k]
			if !ok {
				return fmt.Sprintf("write set of %s differs: row %s changed only in the reference workspace", t, showKey(k))
			}
			if va[0] != vb[0] {
				return fmt.Sprintf("write set of %s differs: row %s had different values before the write", t, showKey(k))
			}
			if va[1] != vb[1] {
				return fmt.Sprintf("write set of %s differs: row %s has different values after the write", t, showKey(k))
			}
		}
	}
	return ""
}

func showKey(k string) string {
	return strings.NewReplacer("\x00", ",", "s:", "", "\x01NULL", "NULL").Replace(k)
}

// sameResultset compares column metadata and rows: as a sequence when the
// statement orders its result, as a multiset otherwise.
func sameResultset(st ast.StmtNode, a, b *mysql.Resultset) string {
	if (a == nil) != (b == nil) {
		return "one execution returned rows, the other did not"
	}
	if a == nil {
		return ""
	}
	if len(a.Fields) != len(b.Fields) {
		return "column count differs"
	}
	for i := range a.Fields {
		fa, fb := a.Fields[i], b.Fields[i]
		if string(fa.Name) != string(fb.Name) || fa.Type != fb.Type || fa.Decimal != fb.Decimal || fa.Charset != fb.Charset ||
			fa.Flag != fb.Flag {
			return fmt.Sprintf("column %d metadata differs (%s %d/%d/%d/%d vs %s %d/%d/%d/%d)", i+1,
				fa.Name, fa.Type, fa.Flag, fa.Decimal, fa.Charset, fb.Name, fb.Type, fb.Flag, fb.Decimal, fb.Charset)
		}
	}
	ra, rb := resultRows(a), resultRows(b)
	if len(ra) != len(rb) {
		return fmt.Sprintf("row count differs (%d vs %d)", len(ra), len(rb))
	}
	if !ordered(st) {
		sort.Strings(ra)
		sort.Strings(rb)
	}
	for i := range ra {
		if ra[i] != rb[i] {
			if ordered(st) {
				return fmt.Sprintf("rows differ (ordered result, row %d)", i+1)
			}
			return "rows differ"
		}
	}
	return ""
}

func resultRows(rs *mysql.Resultset) []string {
	r := &mysql.Result{Resultset: rs}
	out := make([]string, rs.RowNumber())
	for i := range out {
		out[i] = strings.Join(rowStrings(r, i), "\x00")
	}
	return out
}

// ordered: the statement's result order is specified by a top-level ORDER BY.
func ordered(st ast.StmtNode) bool {
	switch n := st.(type) {
	case *ast.SelectStmt:
		return n.OrderBy != nil
	case *ast.SetOprStmt:
		return n.OrderBy != nil
	}
	return false
}

// autoIncPlan: legacy writes to tables with AUTO_INCREMENT. The counter is
// shared by all branches, so the two executions would generate different
// ids. A single-row INSERT ... VALUES that generates one is supported: the
// reference execution's id is supplied explicitly to the target execution.
// Other statements that may generate ids are refused; explicit ids are fine.
func (s *Session) autoIncPlan(x *rewrite.Ctx, st ast.StmtNode, text string) (func(id uint64, args []any) (string, error), string) {
	ins, ok := st.(*ast.InsertStmt)
	if !ok {
		return nil, ""
	}
	_, tn := tableSourceOf(ins.Table)
	if tn == nil {
		return nil, ""
	}
	t := x.ManagedTable(tn)
	if t == nil || t.AutoInc == "" {
		return nil, ""
	}
	col := -1
	for i, c := range ins.Columns {
		if strings.EqualFold(c.Name.O, t.AutoInc) {
			col = i
		}
	}
	generates := func(e ast.ExprNode) bool {
		if _, ok := e.(*ast.DefaultExpr); ok {
			return true
		}
		v, ok := rewrite.ConstValue(e)
		if !ok {
			return true // an expression or a parameter: may be NULL or 0
		}
		switch n := v.(type) {
		case nil:
			return true
		case int64:
			return n == 0
		case uint64:
			return n == 0
		}
		return true
	}
	if ins.Select != nil {
		return nil, fmt.Sprintf("INSERT ... SELECT into %s, which has an AUTO_INCREMENT column", t.Name)
	}
	if len(ins.Columns) == 0 {
		// Values for every column in definition order.
		for i, c := range t.Columns {
			if c == t.AutoInc {
				col = i
			}
		}
	}
	gen := 0
	for _, row := range ins.Lists {
		if col < 0 || col >= len(row) || generates(row[col]) {
			gen++
		}
	}
	if gen == 0 {
		return nil, ""
	}
	if gen > 1 || len(ins.Lists) != 1 || ins.IsReplace || len(ins.OnDuplicate) > 0 || ins.IgnoreErr {
		return nil, fmt.Sprintf("a statement generating AUTO_INCREMENT ids in %s (only single-row INSERT ... VALUES is supported)", t.Name)
	}
	return func(id uint64, args []any) (string, error) {
		st2, err := x.ParseOne(text)
		if err != nil {
			return "", err
		}
		in := st2.(*ast.InsertStmt)
		if args != nil {
			if err := rewrite.BindParams(in, args); err != nil {
				return "", err
			}
		}
		lit := ast.NewValueExpr(id, "", "")
		switch {
		case len(in.Columns) == 0:
			in.Lists[0][col] = lit
		case col >= 0:
			in.Lists[0][col] = lit
		default:
			in.Columns = append(in.Columns, &ast.ColumnName{Name: ast.NewCIStr(t.AutoInc)})
			in.Lists[0] = append(in.Lists[0], lit)
		}
		return x.Restore(in)
	}, ""
}


// tracedExec runs a statement of a bound trace.
func (s *Session) tracedExec(sql string, args []any, binary bool) (*mysql.Result, error) {
	defer s.traceRelease()
	if s.tr.shadow != nil && s.role() == RoleLegacy {
		return s.legacyExec(sql, args, binary)
	}
	st, err := s.parser.ParseOneStmt(sql, "", "")
	if err != nil {
		return nil, s.traceAbort("statement could not be parsed, so its effects cannot be confined to the workspace")
	}
	if why := s.traceAdmit(s.ctx(), st, false); why != "" {
		return nil, s.traceAbort("unsupported in a trace: " + why)
	}
	if _, ok := st.(*ast.CommitStmt); ok {
		if err := s.traceCheck(); err != nil {
			return nil, err
		}
	}
	return s.handleRetry(sql, args, binary)
}

// dispatch routes a statement: traced (workspaces) or ordinary.
func (s *Session) dispatch(sql string, args []any, binary bool) (*mysql.Result, error) {
	if s.conn != nil && !s.isShadow {
		traced, err := s.traceRoute(sql)
		if err != nil {
			return nil, err
		}
		if traced {
			return s.tracedExec(sql, args, binary)
		}
	}
	return s.handleRetry(sql, args, binary)
}

// resetTrace ends a binding on COM_RESET_CONNECTION (the local transaction
// was rolled back).
func (s *Session) resetTrace() {
	if s.tr == nil {
		return
	}
	if sh := s.tr.shadow; sh != nil {
		if sh.inTx {
			_, _ = sh.rollbackTx()
		}
		sh.close()
		s.tr.shadow = nil
	}
	if s.tr.gate != nil {
		_ = s.tr.gate.Release()
		s.tr.gate, s.tr.ctx = nil, nil
	}
	_ = s.traceHome()
}
