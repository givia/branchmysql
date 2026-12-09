package proxy

import (
	"errors"
	"fmt"
	"log"
	"regexp"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/go-mysql-org/go-mysql/stmt"
	pkgerrors "github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	pmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// Session is one client connection. Each session owns exactly one backend
// connection for its whole life, so transactions, session variables, temporary
// tables and LAST_INSERT_ID() are naturally pinned.
type Session struct {
	p    *Proxy
	conn *server.Conn
	be   *client.Conn

	db     string
	branch *catalog.Branch
	asOf   int64 // -1: live; otherwise read-only view of the branch at that revision
	chain  []catalog.Level
	opts   rewrite.Options

	parser      *parser.Parser
	noBackslash bool

	autocommit bool
	inTx       bool
	txSeq      int64
	txTemp     int64
	txWrites   map[string]*catalog.Table
	beConnID   int64

	multiStmts   bool
	multiResults bool                // client accepts several results per query (CALL)
	pendingMulti *server.MultiResult // results of a prepared CALL // client enabled multi-statement queries
	sqlPrep      map[string]*sqlPrepared
	sqlMode      string // session sql_mode as text
	fkChecks     bool   // @@foreign_key_checks
	safeUpdates  bool   // @@sql_safe_updates

	// Isolation as the application set it. The backend transaction always
	// runs at READ COMMITTED (the proxy's own reads need the latest committed
	// state); REPEATABLE READ is provided for branched tables by pinning a
	// snapshot revision at the transaction's first consistent read.
	sessIso string // session level, e.g. "REPEATABLE-READ"
	nextIso string // one-shot SET TRANSACTION ISOLATION LEVEL
	txIso   string // level of the open transaction
	snapRev int64  // pinned snapshot revision of the own branch, -1 = none

	// Distributed mode (dist.go): pinned global snapshot (-1: latest), the
	// branch epoch at the transaction's first write (-1: none yet), and the
	// visible chain pinned for a REPEATABLE READ transaction.
	distSnap    int64
	distEpoch   int64
	distTxChain []catalog.Level

	lockWaitTimeout int64             // @@innodb_lock_wait_timeout, for predicate-lock waits
	serialLocked    map[string]bool   // SERIALIZABLE: tables range-locked by this transaction
	writeDepth      int               // nesting of writeTx (statements built from others)
	ignoreErrs      bool              // running UPDATE/DELETE IGNORE
	tableLocks      map[string]string // LOCK TABLES in effect: table -> READ/WRITE
	weights         map[string]string // collation weights of string key values
	tempTables      map[string]bool   // the session's temporary tables ("db.name", lower case)
	extraWarnings   []warning         // warnings of the proxy's own steps (rows IGNOREd, INSERT's SELECT)

	// Warnings of the user's statement when the proxy ran statements of its
	// own after it (COMMIT, checks, ALTER for auto-manage): MySQL's
	// SHOW WARNINGS would describe those instead.
	pendingWarnings *mysql.Result
	lastWarnings    *mysql.Result
	keepWarnings    bool
	broken          bool         // backend connection lost: close the client too
	tr              *traceState  // trace participation (trace.go)
	isShadow        bool         // the legacy twin of a session (no client)
	txStmts         int          // statements run in the open transaction
	busy            atomic.Bool  // a command is being handled
	lastActive      atomic.Int64 // unix nanos of the last command
	waitTimeout     atomic.Int64 // session wait_timeout in seconds
}

// reapIdle closes the client connection after wait_timeout seconds of
// inactivity, like MySQL does.
func (s *Session) reapIdle(c *server.Conn, done <-chan struct{}) {
	t := time.NewTicker(250 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-t.C:
			wt := s.waitTimeout.Load()
			idle := time.Since(time.Unix(0, s.lastActive.Load()))
			if wt > 0 && !s.busy.Load() && idle > time.Duration(wt)*time.Second {
				s.logf("closing connection idle for %v (wait_timeout %ds)", idle.Round(time.Second), wt)
				c.Close()
				return
			}
		}
	}
}

func (s *Session) touch() { s.lastActive.Store(time.Now().UnixNano()) }

func newSession(p *Proxy) *Session {
	return &Session{p: p, parser: parser.New(), asOf: -1, opts: p.cfg.Rewrite, autocommit: true, snapRev: -1, distSnap: -1, distEpoch: -1}
}

func (s *Session) logf(format string, args ...any) {
	if s.p.cfg.Verbose {
		log.Printf("[conn %d] "+format, append([]any{s.beConnID}, args...)...)
	}
}

// init runs after successful authentication, before the client gets OK.
func (s *Session) init(c *server.Conn) error {
	s.conn = c
	_, branchName := splitUser(c.GetUser())
	if branchName == "" {
		branchName = s.p.cfg.DefaultBranch
	}
	s.touch()
	s.multiStmts = c.HasCapability(mysql.CLIENT_MULTI_STATEMENTS)
	foundRows := c.HasCapability(mysql.CLIENT_FOUND_ROWS)
	s.multiResults = c.HasCapability(mysql.CLIENT_MULTI_RESULTS)
	clientTLS := c.HasCapability(mysql.CLIENT_SSL)
	attrs := c.Attributes()
	be, err := client.Connect(s.p.cfg.BackendAddr, s.p.cfg.BackendUser, s.p.cfg.BackendPassword, s.db, func(bc *client.Conn) error {
		// Pass the application's connection attributes on (visible in
		// performance_schema.session_connect_attrs on the backend).
		bc.SetAttributes(attrs)
		if clientTLS {
			// Encrypted client => encrypted backend leg too. The backend's
			// certificate is not verified (MySQL's auto-generated ones are
			// self-signed); deployments should configure a CA.
			bc.UseSSL(true)
		}
		if foundRows {
			if err := bc.SetCapability(mysql.CLIENT_FOUND_ROWS); err != nil {
				return err
			}
		}
		if s.multiResults {
			// CALL of procedures returning result sets (read with
			// ExecuteMultiple, see callMulti).
			return bc.SetCapability(mysql.CLIENT_MULTI_RESULTS)
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.be = be
	if r, err := be.Execute("SELECT @@SESSION.transaction_isolation"); err == nil {
		s.sessIso, _ = r.GetString(0, 0)
	}

	if err := s.sessionDefaults(); err != nil {
		return err
	}
	r, err := be.Execute("SELECT CONNECTION_ID()")
	if err != nil {
		return err
	}
	s.beConnID, _ = r.GetInt(0, 0)
	if err := s.refreshSQLMode(); err != nil {
		return err
	}
	b, err := s.publicBranch(branchName)
	if err != nil {
		return err
	}
	if err := s.setBranch(b, -1); err != nil {
		return err
	}
	s.updateStatus()
	return nil
}

// sessionDefaults applies what MySQL derives from the client's handshake to
// the backend session (at connect and after COM_RESET_CONNECTION).
func (s *Session) sessionDefaults() error {
	// The connection collation the client asked for in its handshake.
	if coll, err := charset.GetCollationByID(int(s.conn.Charset())); err == nil {
		if _, err := s.be.Execute(fmt.Sprintf("SET NAMES %s COLLATE %s", coll.CharsetName, coll.Name)); err != nil {
			return err
		}
	}
	// Interactive clients get interactive_timeout as wait_timeout, as in MySQL.
	if s.conn.HasCapability(mysql.CLIENT_INTERACTIVE) {
		if _, err := s.be.Execute("SET SESSION wait_timeout = @@GLOBAL.interactive_timeout"); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) close() {
	s.traceClose()
	s.p.preds.release(s)
	if s.branch != nil {
		s.p.useBranch(s.branch.ID, 0)
	}
	if s.be != nil {
		if s.inTx && s.tableLocks != nil && s.autocommit {
			// Under LOCK TABLES with autocommit MySQL had committed each statement.
			_, _ = s.commitTx()
		}
		if s.inTx {
			_, _ = s.be.Execute("ROLLBACK")
		}
		_ = s.be.Close()
	}
}

func (s *Session) setBranch(b *catalog.Branch, asOf int64) error {
	bound := catalog.Unbounded
	if asOf >= 0 {
		bound = asOf
	}
	chain, err := s.p.cat.Chain(b, bound)
	if err != nil {
		return err
	}
	old := int64(0)
	if s.branch != nil {
		old = s.branch.ID
	}
	s.p.useBranch(old, b.ID)
	s.branch, s.asOf, s.chain = b, asOf, chain
	return nil
}

func (s *Session) refreshSQLMode() error {
	r, err := s.be.Execute("SELECT @@SESSION.sql_mode, @@SESSION.wait_timeout, @@SESSION.foreign_key_checks, @@SESSION.innodb_lock_wait_timeout, @@SESSION.sql_safe_updates")
	if err != nil {
		return err
	}
	su, _ := r.GetInt(0, 4)
	s.safeUpdates = su != 0
	s.lockWaitTimeout, _ = r.GetInt(0, 3)
	fkc, _ := r.GetInt(0, 2)
	s.fkChecks = fkc != 0
	modeStr, _ := r.GetString(0, 0)
	s.sqlMode = modeStr
	wt, _ := r.GetInt(0, 1)
	s.waitTimeout.Store(wt)
	var mode pmysql.SQLMode
	s.noBackslash = false
	for _, m := range strings.Split(modeStr, ",") {
		if m == "" {
			continue
		}
		if m == "NO_BACKSLASH_ESCAPES" {
			s.noBackslash = true
		}
		if v, err := pmysql.GetSQLMode(m); err == nil {
			mode |= v
		}
	}
	s.parser.SetSQLMode(mode)
	return nil
}

func (s *Session) ctx() *rewrite.Ctx {
	return &rewrite.Ctx{Cat: s.p.cat, CurrentDB: s.db, Chain: s.chain, Opts: s.opts, Parser: s.parser, NoBackslash: s.noBackslash, InfoSchema: s.infoSchema, Shadowed: s.tempTables, ColumnNames: s.columnNames}
}

func (s *Session) updateStatus() {
	if s.conn == nil {
		return
	}
	if s.autocommit {
		s.conn.SetStatus(mysql.SERVER_STATUS_AUTOCOMMIT)
	} else {
		s.conn.UnsetStatus(mysql.SERVER_STATUS_AUTOCOMMIT)
	}
	if s.inTx {
		s.conn.SetStatus(mysql.SERVER_STATUS_IN_TRANS)
	} else {
		s.conn.UnsetStatus(mysql.SERVER_STATUS_IN_TRANS)
	}
	// Drivers that escape parameters themselves read this flag.
	if s.noBackslash {
		s.conn.SetStatus(mysql.SERVER_STATUS_NO_BACKSLASH_ESCAPED)
	} else {
		s.conn.UnsetStatus(mysql.SERVER_STATUS_NO_BACKSLASH_ESCAPED)
	}
}

// ---------------------------------------------------------------------------
// server.Handler

func (s *Session) UseDB(db string) error {
	if s.be == nil { // during handshake, before the backend exists
		s.db = db
		return nil
	}
	if err := s.be.UseDB(db); err != nil {
		return err
	}
	s.db = db
	return nil
}

func (s *Session) HandleQuery(query string) (*mysql.Result, error) {
	return s.handle(query, nil, false)
}

// HandleMultiQuery answers COM_QUERY. With multi-statements enabled by the
// client, each statement runs through the normal path in order; execution
// stops at the first error, whose packet follows the results so far (as in
// MySQL).
func (s *Session) HandleMultiQuery(query string) any {
	single := func() any {
		r, err := s.HandleQuery(query)
		if err != nil {
			return err
		}
		return r
	}
	if isAdmin(query) {
		return single()
	}
	stmts, _, err := s.parser.Parse(query, "", "")
	if err != nil && s.multiStmts && strings.Contains(query, ";") && !s.mentionsManaged(query) {
		// Not parseable (stored program bodies, ...) and touching no
		// branched table: let MySQL split and run it.
		return s.rawMulti(query)
	}
	if err != nil || len(stmts) == 0 || (len(stmts) > 1 && !s.multiStmts) {
		return single()
	}
	// CALL's multi-result path bypasses statement routing: in a trace it
	// takes the ordinary path, where it is refused.
	multiCall := s.multiResults && !s.traceSensitive(query)
	if len(stmts) == 1 {
		if _, ok := stmts[0].(*ast.CallStmt); !ok || !multiCall {
			return single()
		}
	}
	m := &server.MultiResult{}
	for _, st := range stmts {
		if _, ok := st.(*ast.CallStmt); ok && multiCall {
			rs, err := s.callMulti(st.Text())
			m.Results = append(m.Results, rs...)
			if err != nil {
				m.Err = err
				break
			}
			continue
		}
		r, err := s.handle(st.Text(), nil, false)
		if err != nil {
			m.Err = err
			break
		}
		r.Status = s.statusFlags()
		m.Results = append(m.Results, r)
		if s.broken {
			break
		}
	}
	if len(m.Results) == 0 {
		return m.Err
	}
	return m
}

// rawMulti runs a multi-statement text natively on the backend.
func (s *Session) rawMulti(query string) any {
	s.busy.Store(true)
	defer func() { s.touch(); s.busy.Store(false) }()
	s.pendingWarnings, s.keepWarnings = nil, false
	if s.inTx {
		// Statements inside may commit implicitly: publish first.
		if _, err := s.commitTx(); err != nil {
			return err
		}
	}
	if err := s.be.SetMultiStatements(true); err != nil {
		return err
	}
	defer func() {
		if err := s.be.SetMultiStatements(false); err != nil {
			s.logf("multi-statements off: %v", err)
			s.broken = true
		}
	}()
	m := &server.MultiResult{}
	s.logf("SQL %s", query)
	_, err := s.be.ExecuteMultiple(query, func(r *mysql.Result, err error) {
		if err != nil {
			m.Err = unwrapMyError(err)
			return
		}
		m.Results = append(m.Results, r) // (Status still drives ExecuteMultiple's loop)
	})
	if err != nil && m.Err == nil {
		m.Err = err
	}
	for _, r := range m.Results {
		r.Status = s.statusFlags()
	}
	s.updateStatus()
	if len(m.Results) == 0 {
		return m.Err
	}
	return m
}

// TakePendingMulti hands the results of a prepared CALL to the server.
func (s *Session) TakePendingMulti() *server.MultiResult {
	m := s.pendingMulti
	s.pendingMulti = nil
	return m
}

// callBinary runs a prepared CALL, whose procedure may return several
// result sets (binary rows), followed by a final OK.
func (s *Session) callBinary(sql string) (*mysql.Result, error) {
	if err := s.implicitBegin(); err != nil {
		return nil, err
	}
	st, err := s.be.Prepare(sql)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	m := &server.MultiResult{}
	err = st.ExecuteProcedureMultiResults(func(r *mysql.Result, err error) error {
		if err != nil {
			m.Err = unwrapMyError(err)
			return nil
		}
		m.Results = append(m.Results, r)
		return nil
	})
	if err == nil {
		err = m.Err
	}
	if len(m.Results) == 0 {
		if err != nil {
			return nil, unwrapMyError(err)
		}
		return &mysql.Result{}, nil
	}
	m.Err = err
	for _, r := range m.Results {
		r.Status = s.statusFlags()
	}
	if len(m.Results) > 1 || m.Err != nil {
		s.pendingMulti = m
	}
	return m.Results[0], nil
}

// callMulti runs CALL, whose procedure may return several result sets
// followed by a final OK; each is passed on to the client.
func (s *Session) callMulti(sql string) ([]*mysql.Result, error) {
	s.busy.Store(true)
	defer func() { s.touch(); s.busy.Store(false) }()
	s.pendingWarnings, s.keepWarnings = nil, false
	if err := s.implicitBegin(); err != nil {
		return nil, err
	}
	x := s.ctx()
	if st, err := x.ParseOne(sql); err == nil && s.touchesManaged(x, st) {
		return nil, rewrite.Unsupported("CALL with branched tables in its arguments")
	}
	var out []*mysql.Result
	var cerr error
	s.logf("SQL %s", sql)
	_, err := s.be.ExecuteMultiple(sql, func(r *mysql.Result, err error) {
		if err != nil {
			cerr = err
			return
		}
		out = append(out, r)
	})
	if err == nil {
		err = cerr
	}
	if err != nil {
		err = unwrapMyError(err)
		var me *mysql.MyError
		if !errors.As(err, &me) && s.backendDead(err) {
			s.broken = true
		}
		s.afterError(err)
	}
	for _, r := range out {
		r.Status = s.statusFlags()
	}
	s.updateStatus()
	return out, err
}

func (s *Session) statusFlags() uint16 {
	var f uint16
	if s.autocommit {
		f |= mysql.SERVER_STATUS_AUTOCOMMIT
	}
	if s.inTx {
		f |= mysql.SERVER_STATUS_IN_TRANS
	}
	if s.noBackslash {
		f |= mysql.SERVER_STATUS_NO_BACKSLASH_ESCAPED
	}
	return f
}

func (s *Session) HandleFieldList(table, wildcard string) ([]*mysql.Field, error) {
	fs, err := s.be.FieldList(table, wildcard)
	if err != nil {
		return nil, err
	}
	if s.db == s.p.cat.DB && s.p.cat.Table(table) != nil {
		var out []*mysql.Field
		for _, f := range fs {
			if !catalog.IsMetaColumn(string(f.Name)) {
				out = append(out, f)
			}
		}
		fs = out
	}
	return fs, nil
}

type prepared struct{ params int }

func (s *Session) HandleStmtPrepare(query string) (int, int, any, error) {
	if isAdmin(query) {
		return 0, 0, nil, rewrite.Unsupported("BRANCH commands as prepared statements")
	}
	stmts, _, err := s.parser.Parse(query, "", "")
	if err != nil {
		return 0, 0, nil, mysql.NewError(mysql.ER_PARSE_ERROR, fmt.Sprintf("BranchMySQL could not parse statement: %v", err))
	}
	if len(stmts) != 1 {
		return 0, 0, nil, rewrite.Unsupported("multiple statements in one prepared statement")
	}
	n := rewrite.CountParams(stmts[0])
	// Result-set statements: prepare them on MySQL (rewritten if they read
	// branched tables, ? markers kept) to report the real column and
	// parameter definitions; some drivers (JDBC) need them before executing.
	switch stmts[0].(type) {
	case *ast.SelectStmt, *ast.SetOprStmt:
		if ps := s.describePrepared(stmts[0], query, n); ps != nil {
			return ps.Params, ps.Columns, ps, nil
		}
	}
	return n, 0, &prepared{params: n}, nil
}

func (s *Session) describePrepared(st ast.StmtNode, query string, params int) *stmt.PreparedStmt {
	x := s.ctx()
	text := query
	var res *rewrite.Result
	if s.touchesManaged(x, st) {
		rewrite.PreserveFieldNames(st)
		var err error
		if res, err = x.Rewrite(st); err != nil {
			return nil
		}
		if text, err = x.Restore(st); err != nil {
			return nil
		}
	}
	bs, err := s.be.Prepare(text)
	if err != nil {
		return nil
	}
	defer bs.Close()
	if bs.Params != params {
		return nil
	}
	ps := &stmt.PreparedStmt{Params: params, Columns: bs.Columns, RawParamFields: bs.RawParamFields, RawColumnFields: bs.RawColumnFields}
	if res != nil && len(bs.RawColumnFields) > 0 {
		fields := make([]*mysql.Field, len(bs.RawColumnFields))
		for i, raw := range bs.RawColumnFields {
			fields[i] = &mysql.Field{}
			if err := fields[i].Parse(raw); err != nil {
				return ps
			}
		}
		s.fixMetadata(&mysql.Result{Resultset: &mysql.Resultset{Fields: fields}}, res)
		for i, f := range fields {
			ps.RawColumnFields[i] = f.Dump()
		}
	}
	return ps
}

func (s *Session) HandleStmtExecute(_ any, query string, args []any) (*mysql.Result, error) {
	conv, err := convertArgs(args)
	if err != nil {
		return nil, err
	}
	if conv == nil {
		conv = []any{}
	}
	return s.handle(query, conv, true)
}

func (s *Session) HandleStmtClose(any) error { return nil }

func (s *Session) HandleOtherCommand(cmd byte, data []byte) error {
	switch cmd {
	case mysql.COM_SET_OPTION:
		// MYSQL_OPTION_MULTI_STATEMENTS_ON = 0, _OFF = 1
		if len(data) >= 2 {
			s.multiStmts = data[0] == 0
		}
		return nil
	case mysql.COM_RESET_CONNECTION:
		// MySQL rolls back and resets the session: temporary tables, user
		// variables, session variables, prepared statements, table locks.
		if s.inTx {
			if _, err := s.rollbackTx(); err != nil {
				return err
			}
		}
		s.resetTrace()
		if err := s.be.ResetConnection(); err != nil {
			return err
		}
		if err := s.sessionDefaults(); err != nil {
			return err
		}
		s.tempTables, s.tableLocks, s.sqlPrep = nil, nil, nil
		s.autocommit = true
		s.nextIso = ""
		if r, err := s.be.Execute("SELECT @@SESSION.transaction_isolation"); err == nil {
			s.sessIso, _ = r.GetString(0, 0)
		}
		if err := s.refreshSQLMode(); err != nil {
			return err
		}
		s.updateStatus()
		return nil
	}
	return mysql.NewError(mysql.ER_UNKNOWN_COM_ERROR, fmt.Sprintf("BranchMySQL: command %d not supported", cmd))
}

// ---------------------------------------------------------------------------
// Statement dispatch

// handle runs one statement. args is nil for COM_QUERY and non-nil (possibly
// empty) for COM_STMT_EXECUTE; binary selects the binary row protocol.
func (s *Session) handle(sql string, args []any, binary bool) (r *mysql.Result, err error) {
	s.busy.Store(true)
	defer func() { s.touch(); s.busy.Store(false) }()
	defer func() {
		if p := recover(); p != nil {
			log.Printf("panic handling %q: %v\n%s", sql, p, debug.Stack())
			err = mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("BranchMySQL internal error: %v", p))
			if s.tr != nil && s.tr.gate != nil {
				err = s.traceAbort(fmt.Sprintf("internal error: %v", p))
			}
			if s.inTx {
				_, _ = s.rollbackTx()
			}
			s.updateStatus()
		}
	}()
	s.pendingWarnings, s.keepWarnings = nil, false
	s.pendingMulti = nil
	s.extraWarnings = nil
	r, err = s.dispatch(sql, args, binary)
	if s.inTx && !txStarter.MatchString(sql) {
		s.txStmts++
	}
	// Under LOCK TABLES a transaction always holds the table locks, also
	// after COMMIT, ROLLBACK or a statement that commits implicitly.
	if s.tableLocks != nil && !s.inTx && !s.broken {
		if lerr := s.relockTables(s.ctx()); lerr != nil {
			s.tableLocks = nil
			if s.inTx {
				_, _ = s.rollbackTx()
			}
			if err == nil {
				r, err = nil, lerr
			}
		}
	}
	if err == nil && len(s.extraWarnings) > 0 {
		s.mergeExtraWarnings(r)
	}
	if !s.keepWarnings {
		s.lastWarnings = s.pendingWarnings
		if err != nil {
			s.lastWarnings = nil
		}
	}
	if err != nil {
		err = unwrapMyError(err)
		var me *mysql.MyError
		if !errors.As(err, &me) && s.backendDead(err) {
			// The backend connection is gone (network error, server closed
			// it): close the client connection as MySQL would.
			s.broken = true
		}
		s.afterError(err)
		s.updateStatus()
		s.logf("ERR %v :: %s", err, sql)
		return nil, err
	}
	if r == nil {
		r = &mysql.Result{}
	}
	r.Status = 0
	if s.conn != nil {
		s.conn.SetWarnings(r.Warnings)
	}
	s.updateStatus()
	return r, nil
}

var txStarter = regexp.MustCompile(`(?i)^\s*(BEGIN|START\s+TRANSACTION|SET\s)`)

// handleRetry runs a statement, waiting and retrying when it ran into
// another transaction's predicate lock.
func (s *Session) handleRetry(sql string, args []any, binary bool) (r *mysql.Result, err error) {
	for {
		r, err = s.handle0(sql, args, binary)
		var ra *retryAfter
		if !errors.As(err, &ra) {
			return r, err
		}
		if err = s.waitAny([]*Session{ra.owner}, []chan struct{}{ra.done}); err != nil {
			if isTxAborting(err) {
				s.endTx()
			}
			return r, err
		}
	}
}

func (s *Session) handle0(sql string, args []any, binary bool) (*mysql.Result, error) {
	if isAdmin(sql) {
		if args != nil {
			return nil, rewrite.Unsupported("BRANCH commands as prepared statements")
		}
		return s.admin(sql)
	}
	stmts, _, err := s.parser.Parse(sql, "", "")
	if err != nil && plainCheckOption.MatchString(sql) {
		// The TiDB parser wants CASCADED or LOCAL; CASCADED is MySQL's default.
		if st2, _, err2 := s.parser.Parse(plainCheckOption.ReplaceAllString(sql, "WITH CASCADED CHECK OPTION"), "", ""); err2 == nil {
			stmts, err = st2, nil
		}
	}
	if err != nil {
		// ALTER VIEW (unknown to the TiDB parser) is CREATE OR REPLACE VIEW
		// of an existing view.
		if m := alterView.FindStringSubmatchIndex(sql); m != nil {
			name := strings.Trim(sql[m[4]:m[5]], "`")
			if r, xerr := s.be.Execute("SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = " + catalog.QuoteString(name, s.noBackslash)); xerr == nil {
				if n, _ := r.GetInt(0, 0); n == 0 {
					return nil, mysql.NewError(mysql.ER_NO_SUCH_TABLE, fmt.Sprintf("Table '%s.%s' doesn't exist", s.db, name))
				}
			}
			if st2, _, err2 := s.parser.Parse(alterView.ReplaceAllString(sql, "CREATE OR REPLACE ${opts}VIEW ${name}"), "", ""); err2 == nil {
				stmts, err = st2, nil
			}
		}
	}
	if err != nil && s.mentionsManaged(sql) {
		// INSERT ... AS alias [(cols)] ON DUPLICATE KEY UPDATE (MySQL 8.0.19
		// row aliases), unknown to the TiDB parser: parse without the alias,
		// then point alias.col at VALUES(col).
		if st2, ok, aerr := s.parseRowAlias(sql); aerr != nil {
			return nil, aerr
		} else if ok {
			stmts, err = st2, nil
		}
	}
	if err != nil {
		// The parser does not know every MySQL construct. Statements it cannot
		// parse are passed through only if they cannot touch branched tables.
		if s.mentionsManaged(sql) {
			if r, ok, xerr := s.explainVariant(sql, args, binary); ok {
				return r, xerr
			}
			if explainPrefix.MatchString(sql) {
				return s.passthrough(sql, args, binary) // EXPLAIN of DML: plan only
			}
			// Invalid SQL is MySQL's syntax error, not a refusal: let MySQL
			// prepare it (never executed).
			if _, perr := s.be.Execute("PREPARE `_bm_syntax` FROM " + catalog.QuoteString(sql, s.noBackslash)); perr != nil {
				var me *mysql.MyError
				if errors.As(unwrapMyError(perr), &me) && me.Code == 1064 {
					return nil, me
				}
			} else {
				_, _ = s.be.Execute("DEALLOCATE PREPARE `_bm_syntax`")
			}
			return nil, rewrite.Unsupported(fmt.Sprintf("this statement on branched tables (parser: %v)", err))
		}
		return s.passthrough(sql, args, binary)
	}
	if len(stmts) == 0 { // only comments or whitespace: let MySQL answer
		return s.passthrough(sql, args, binary)
	}
	if len(stmts) > 1 {
		// Multi-statements not enabled by the client: MySQL answers with a
		// syntax error and executes nothing. The backend connection never
		// enables them, so sending the text there produces exactly that.
		return s.be.Execute(sql)
	}
	st := stmts[0]
	if args != nil {
		if err := rewrite.BindParams(st, args); err != nil {
			return nil, err
		}
	}
	x := s.ctx()
	if err := s.prepareViewDML(x, st); err != nil {
		return nil, err
	}
	if err := s.checkTableLocks(x, st); err != nil {
		return nil, err
	}
	switch n := st.(type) {
	case *ast.CallStmt:
		if binary && s.multiResults && !s.touchesManaged(x, st) {
			out, err := x.Restore(n) // parameters bound as literals
			if err != nil {
				return nil, err
			}
			return s.callBinary(out)
		}
	case *ast.LockTablesStmt:
		for _, tl := range n.TableLocks {
			if x.ManagedTable(tl.Table) != nil {
				if s.tableLocks != nil {
					if _, err := s.doUnlockTables(); err != nil {
						return nil, err
					}
				}
				return s.doLockTables(x, n)
			}
		}
	case *ast.UnlockTablesStmt:
		if s.tableLocks != nil {
			return s.doUnlockTables()
		}
	case *ast.SelectStmt, *ast.SetOprStmt:
		if err := s.implicitBegin(); err != nil {
			return nil, err
		}
		// SERIALIZABLE: inside a transaction a plain SELECT is a locking
		// read (FOR SHARE), as in InnoDB.
		if s.inTx && s.txIso == "SERIALIZABLE" && s.asOf < 0 {
			sel, single := st.(*ast.SelectStmt)
			if single && (sel.LockInfo == nil || sel.LockInfo.LockType == ast.SelectLockNone) && sel.From != nil {
				if _, tn := tableSourceOf(sel.From); tn != nil && x.ManagedTable(tn) != nil && !hasSubquery(sel) {
					sel.LockInfo = &ast.SelectLockInfo{LockType: ast.SelectLockForShare}
				}
			}
			if !single || sel.LockInfo == nil || sel.LockInfo.LockType == ast.SelectLockNone {
				if err := s.serializableRead(x, st); err != nil {
					return nil, err
				}
			}
		}
		// Locking reads (FOR UPDATE/SHARE) read the latest committed state,
		// plain reads the transaction's snapshot, as in InnoDB.
		if sel, ok := st.(*ast.SelectStmt); ok && sel.LockInfo != nil && sel.LockInfo.LockType != ast.SelectLockNone {
			if err := s.distWriteCheck(); err != nil {
				return nil, err
			}
		}
		if sel, ok := st.(*ast.SelectStmt); !ok || sel.LockInfo == nil || sel.LockInfo.LockType == ast.SelectLockNone {
			chain, err := s.readChain()
			if err != nil {
				return nil, err
			}
			x.Chain = chain
		}
		return s.doSelect(x, st, sql, args, binary)
	case *ast.InsertStmt:
		if err := s.implicitBegin(); err != nil {
			return nil, err
		}
		if t := s.insertTarget(x, n); t != nil {
			return s.doInsert(x, n, t)
		}
		return s.generic(x, st, sql, args, false)
	case *ast.UpdateStmt:
		if err := s.implicitBegin(); err != nil {
			return nil, err
		}
		s.ignoreErrs = n.IgnoreErr
		defer func() { s.ignoreErrs = false }()
		return s.doUpdate(x, n, sql, args)
	case *ast.DeleteStmt:
		if err := s.implicitBegin(); err != nil {
			return nil, err
		}
		s.ignoreErrs = n.IgnoreErr
		defer func() { s.ignoreErrs = false }()
		return s.doDelete(x, n, sql, args)
	case *ast.ExplainStmt:
		if show, ok := n.Stmt.(*ast.ShowStmt); ok { // DESCRIBE t
			if r, ok, err := s.introspect(x, show, sql, binary); ok {
				return r, err
			}
		}
		switch n.Stmt.(type) {
		case *ast.SelectStmt, *ast.SetOprStmt, *ast.ShowStmt:
			// Restoring an ExplainStmt adds TiDB's FORMAT = 'row', which MySQL
			// rejects: keep the client's EXPLAIN prefix, rewrite the rest.
			if s.touchesManaged(x, st) {
				if r, ok, err := s.explainVariant(sql, args, binary); ok {
					return r, err
				}
			}
			return s.generic(x, st, sql, args, binary)
		}
		// EXPLAIN of INSERT/UPDATE/DELETE executes nothing: MySQL shows the
		// plan of the statement on the physical tables (through logical
		// views, of the statement on their base tables).
		if s.touchesManaged(x, n.Stmt) {
			if m := explainPrefix.FindString(sql); m != "" && args == nil {
				inner, err := x.ParseOne(sql[len(m):])
				if err == nil {
					if err := s.prepareViewDML(x, inner); err != nil {
						return nil, err
					}
					// The physical table has more columns than the logical one.
					if ins, ok := inner.(*ast.InsertStmt); ok && len(ins.Columns) == 0 && !ins.Setlist {
						if _, tn := tableSourceOf(ins.Table); tn != nil {
							if t := x.ManagedTable(tn); t != nil {
								for _, c := range t.Columns {
									ins.Columns = append(ins.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
								}
							}
						}
					}
					out, err := x.Restore(inner)
					if err != nil {
						return nil, err
					}
					return s.exec(m+out, binary)
				}
			}
		}
		return s.passthrough(sql, args, binary)
	case *ast.BeginStmt:
		if n.AsOf != nil || n.CausalConsistencyOnly {
			return nil, rewrite.Unsupported("this START TRANSACTION variant")
		}
		s.tableLocks = nil // BEGIN releases table locks
		if s.inTx {
			if _, err := s.commitTx(); err != nil { // BEGIN implicitly commits
				return nil, err
			}
		}
		if err := s.beginBackend("DO 0"); err != nil {
			return nil, err
		}
		r, err := s.passthrough(sql, args, false)
		if err != nil {
			return nil, err
		}
		s.startTx()
		if consistentSnapshot.MatchString(sql) && s.txIso == "REPEATABLE-READ" {
			if err := s.pinSnapshot(); err != nil {
				return nil, err
			}
		}
		return r, nil
	case *ast.CommitStmt:
		if n.CompletionType != ast.CompletionTypeDefault {
			return nil, rewrite.Unsupported("COMMIT AND CHAIN / RELEASE")
		}
		return s.commitTx()
	case *ast.RollbackStmt:
		if n.SavepointName != "" {
			return s.passthrough(sql, args, false)
		}
		if n.CompletionType != ast.CompletionTypeDefault {
			return nil, rewrite.Unsupported("ROLLBACK AND CHAIN / RELEASE")
		}
		return s.rollbackTx()
	case *ast.SavepointStmt, *ast.ReleaseSavepointStmt:
		return s.passthrough(sql, args, false)
	case *ast.SetStmt:
		return s.doSet(n, sql, args)
	case *ast.UseStmt:
		r, err := s.passthrough(sql, args, false)
		if err == nil {
			s.db = n.DBName
		}
		return r, err
	case *ast.ShowStmt:
		if n.Tp == ast.ShowWarnings && s.lastWarnings != nil {
			s.keepWarnings = true
			if n.CountWarningsOrErrors {
				return s.simple([]string{"@@session.warning_count"}, [][]any{{int64(s.lastWarnings.RowNumber())}})
			}
			return s.lastWarnings, nil
		}
		if r, ok, err := s.introspect(x, n, sql, binary); ok {
			return r, err
		}
		return s.passthrough(sql, args, binary)
	}
	switch n := st.(type) {
	case *ast.CreateViewStmt:
		if s.touchesManaged(x, n.Select) {
			return s.doCreateView(x, n)
		}
	case *ast.DropTableStmt:
		if n.IsView {
			for _, tn := range n.Tables {
				if x.ManagedTable(tn) != nil {
					return nil, mysql.NewError(1347, fmt.Sprintf("'%s.%s' is not VIEW", s.db, tn.Name.O))
				}
			}
			for _, tn := range n.Tables {
				if x.LogicalView(tn) != nil {
					return s.doDropViews(x, n, sql)
				}
			}
		} else if s.allTemporary(n.Tables) || n.TemporaryKeyword != ast.TemporaryNone {
			// MySQL drops the temporary table that shadows a base table.
			r, err := s.passthrough(sql, args, binary)
			if err == nil {
				for _, tn := range n.Tables {
					delete(s.tempTables, s.tempKey(tn))
				}
			}
			return r, err
		}
	case *ast.AlterTableStmt:
		if s.tempTables[s.tempKey(n.Table)] {
			// The session's temporary table: native; follow renames.
			r, err := s.passthrough(sql, args, binary)
			if err == nil {
				for _, sp := range n.Specs {
					if sp.Tp == ast.AlterTableRenameTable && sp.NewTable != nil {
						delete(s.tempTables, s.tempKey(n.Table))
						s.tempTables[s.tempKey(sp.NewTable)] = true
					}
				}
			}
			return r, err
		}
		if t := x.ManagedTable(n.Table); t != nil {
			return s.doAlter(x, n, t)
		}
	case *ast.CreateIndexStmt:
		if t := x.ManagedTable(n.Table); t != nil {
			return s.doCreateIndex(x, n, t)
		}
	case *ast.DropIndexStmt:
		if t := x.ManagedTable(n.Table); t != nil {
			return s.doDropIndex(x, n, t)
		}
	case *ast.RenameTableStmt:
		for _, tt := range n.TableToTables {
			if s.tempTables[s.tempKey(tt.OldTable)] {
				r, err := s.passthrough(sql, args, binary)
				if err == nil {
					for _, tt := range n.TableToTables {
						if s.tempTables[s.tempKey(tt.OldTable)] {
							delete(s.tempTables, s.tempKey(tt.OldTable))
							s.tempTables[s.tempKey(tt.NewTable)] = true
						}
					}
				}
				return r, err
			}
		}
		for _, tt := range n.TableToTables {
			if x.ManagedTable(tt.OldTable) != nil {
				return s.doRenameTables(x, n)
			}
		}
	case *ast.LoadDataStmt:
		if t := x.ManagedTable(n.Table); t != nil {
			if err := s.implicitBegin(); err != nil {
				return nil, err
			}
			return s.doLoadData(x, n, t)
		}
	case *ast.AnalyzeTableStmt:
		// Statistics maintenance only reads the table; allowed on branched
		// tables (the statistics describe the shared physical table).
		if s.inTx {
			if _, err := s.commitTx(); err != nil {
				return nil, err
			}
		}
		return s.passthrough(sql, args, binary)
	case *ast.PrepareStmt:
		return s.doPrepare(x, n, sql)
	case *ast.ExecuteStmt:
		return s.doExecute(n, sql)
	case *ast.DeallocateStmt:
		return s.doDeallocate(n, sql)
	case *ast.CreateTableStmt:
		if n.TemporaryKeyword != ast.TemporaryNone && !(n.ReferTable != nil && x.ManagedTable(n.ReferTable) != nil) {
			// A temporary table is the session's own: never branched, and
			// it hides a branched table of the same name.
			var r *mysql.Result
			var err error
			if n.Select != nil {
				r, err = s.generic(x, st, sql, args, false)
			} else {
				r, err = s.passthrough(sql, args, binary)
			}
			if err == nil {
				if s.tempTables == nil {
					s.tempTables = map[string]bool{}
				}
				s.tempTables[s.tempKey(n.Table)] = true
			}
			return r, err
		}
		if n.ReferTable != nil {
			if src := x.ManagedTable(n.ReferTable); src != nil {
				return s.doCreateLike(x, n, src)
			}
		}
		for _, c := range n.Constraints {
			if c.Tp == ast.ConstraintForeignKey && c.Refer != nil && x.ManagedTable(c.Refer.Table) != nil {
				return s.doCreateWithFKs(x, n)
			}
		}
		// CREATE TABLE ... AS SELECT reads through the branch: the SELECT is
		// rewritten like any read, so the new table receives the visible rows.
		if n.Select != nil && n.ReferTable == nil && x.ManagedTable(n.Table) == nil {
			if s.inTx {
				if _, err := s.commitTx(); err != nil {
					return nil, err
				}
			}
			r, err := s.generic(x, st, sql, args, false)
			s.captureWarnings(r)
			if err == nil && s.p.cfg.AutoManage && n.TemporaryKeyword == ast.TemporaryNone {
				if merr := s.manageTables([]string{n.Table.Name.O}); merr != nil {
					s.logf("auto-manage %s: not branched: %v", n.Table.Name.O, merr)
				}
			}
			return r, err
		}
	}
	if n, ok := st.(*ast.TruncateTableStmt); ok {
		if t := x.ManagedTable(n.Table); t != nil {
			return s.doTruncate(x, t)
		}
	}
	if s.p.cfg.AutoManage {
		if r, err, ok := s.autoManage(x, st, sql, args); ok {
			return r, err
		}
	}
	// Everything else: refuse if a branched table is involved, otherwise run
	// it natively (publishing our transaction first if MySQL would commit
	// implicitly).
	if s.touchesManaged(x, st) {
		return nil, rewrite.Unsupported(fmt.Sprintf("%s on branched tables", stmtKind(st)))
	}
	if s.inTx && causesImplicitCommit(st) {
		if _, err := s.commitTx(); err != nil {
			return nil, err
		}
	}
	return s.passthrough(sql, args, binary)
}

// doTruncate empties a branched table *in the session's branch*: every
// visible row gets a tombstone. Like MySQL's TRUNCATE it commits an open
// transaction first, runs atomically and reports 0 affected rows. Unlike
// MySQL it cannot reset AUTO_INCREMENT (the counter is shared by all
// branches) and it is not faster than DELETE.
func (s *Session) doTruncate(x *rewrite.Ctx, t *catalog.Table) (*mysql.Result, error) {
	if refs := s.p.cat.Children(t.Name); len(refs) > 0 && s.fkChecks {
		return nil, &mysql.MyError{Code: 1701, State: "42000", Message: fmt.Sprintf(
			"Cannot truncate a table referenced in a foreign key constraint (%s)", refs[0].FK.Describe(s.p.cat.DB, refs[0].Child.Name))}
	}
	if s.inTx {
		if _, err := s.commitTx(); err != nil {
			return nil, err
		}
	}
	if _, err := s.updateLike(x, t, t.Name, nil, nil, nil, "", fmt.Sprintf("%s.%s = 1",
		catalog.QuoteIdent(t.Name), catalog.QuoteIdent(catalog.ColDeleted)), writeChecks{}); err != nil {
		return nil, err
	}
	return &mysql.Result{}, nil
}

// autoManage implements the testing-only AutoManage mode: CREATE TABLE is
// followed by BRANCH MANAGE when the table qualifies, and DROP TABLE of
// managed tables is allowed.
func (s *Session) autoManage(x *rewrite.Ctx, st ast.StmtNode, sql string, args []any) (*mysql.Result, error, bool) {
	inDB := func(tn *ast.TableName) bool {
		db := tn.Schema.O
		if db == "" {
			db = s.db
		}
		return db == s.p.cat.DB
	}
	switch n := st.(type) {
	case *ast.CreateTableStmt:
		if n.ReferTable != nil || n.Select != nil || n.TemporaryKeyword != ast.TemporaryNone || !inDB(n.Table) || s.touchesManaged(x, st) {
			return nil, nil, false
		}
		if s.inTx {
			if _, err := s.commitTx(); err != nil {
				return nil, err, true
			}
		}
		r, err := s.passthrough(sql, args, false)
		if err != nil {
			return nil, err, true
		}
		s.captureWarnings(r)
		if err := s.manageTables([]string{n.Table.Name.O}); err != nil {
			s.logf("auto-manage %s: not branched: %v", n.Table.Name.O, err)
		}
		return r, nil, true
	case *ast.DropTableStmt:
		if n.IsView || n.TemporaryKeyword != ast.TemporaryNone {
			return nil, nil, false
		}
		var managed []string
		for _, tn := range n.Tables {
			if t := x.ManagedTable(tn); t != nil {
				managed = append(managed, t.Name)
			}
		}
		if len(managed) == 0 {
			return nil, nil, false
		}
		if s.inTx {
			if _, err := s.commitTx(); err != nil {
				return nil, err, true
			}
		}
		r, err := s.passthrough(sql, args, false)
		if err != nil {
			return nil, err, true
		}
		for _, tn := range n.Tables {
			delete(s.tempTables, s.tempKey(tn)) // a temporary table goes first
		}
		return r, s.p.cat.Forget(s.be, managed), true
	}
	return nil, nil, false
}

// explainPrefix matches EXPLAIN variants the TiDB parser does not know
// (FORMAT=TREE, ANALYZE, ...). The statement after the prefix is parsed and
// rewritten on its own.
var explainPrefix = regexp.MustCompile(`(?is)^\s*(?:/\*.*?\*/\s*)*(EXPLAIN|DESCRIBE|DESC)(\s+ANALYZE)?(\s+FORMAT\s*=\s*['"]?\w+['"]?)?\s+`)

func (s *Session) explainVariant(sql string, args []any, binary bool) (*mysql.Result, bool, error) {
	m := explainPrefix.FindString(sql)
	if m == "" || args != nil {
		return nil, false, nil
	}
	x := s.ctx()
	inner, err := x.ParseOne(sql[len(m):])
	if err != nil {
		return nil, false, nil
	}
	switch inner.(type) {
	case *ast.SelectStmt, *ast.SetOprStmt:
	default:
		r, err := s.passthrough(sql, args, binary) // EXPLAIN of DML: plan only
		return r, true, err
	}
	rewrite.PreserveFieldNames(inner)
	if _, err := x.Rewrite(inner); err != nil {
		return nil, true, err
	}
	out, err := x.Restore(inner)
	if err != nil {
		return nil, true, err
	}
	r, err := s.exec(m+out, binary)
	if err != nil && isGroupByStrictness(err) && strings.Contains(s.sqlMode, "ONLY_FULL_GROUP_BY") {
		r, err = s.execRelaxedGroupBy(m+out, binary)
	}
	return r, true, err
}

var alterView = regexp.MustCompile("(?is)^\\s*ALTER\\s+(?P<opts>(?:ALGORITHM\\s*=\\s*\\w+\\s+|DEFINER\\s*=\\s*\\S+\\s+|SQL\\s+SECURITY\\s+\\w+\\s+)*)VIEW\\s+(?P<name>`[^`]+`|[A-Za-z0-9_$]+)")

var plainCheckOption = regexp.MustCompile(`(?i)\bWITH\s+CHECK\s+OPTION\b`)

var consistentSnapshot = regexp.MustCompile(`(?i)WITH\s+CONSISTENT\s+SNAPSHOT`)

func stmtKind(st ast.StmtNode) string {
	k := fmt.Sprintf("%T", st)
	k = strings.TrimPrefix(k, "*ast.")
	return strings.TrimSuffix(k, "Stmt")
}

func causesImplicitCommit(st ast.StmtNode) bool {
	switch st.(type) {
	case ast.DDLNode, *ast.LockTablesStmt, *ast.UnlockTablesStmt, *ast.GrantStmt, *ast.RevokeStmt,
		*ast.CreateUserStmt, *ast.DropUserStmt, *ast.AlterUserStmt, *ast.AnalyzeTableStmt:
		return true
	}
	return false
}

func (s *Session) touchesManaged(x *rewrite.Ctx, st ast.Node) bool {
	for _, tn := range rewrite.TableNames(st) {
		if x.ManagedTable(tn) != nil || x.LogicalView(tn) != nil {
			return true
		}
	}
	return false
}

func (s *Session) mentionsManaged(sql string) bool {
	l := strings.ToLower(sql)
	for _, n := range append(s.p.cat.TableNames(), s.p.cat.ViewNames()...) {
		if strings.Contains(l, strings.ToLower(n)) {
			return true
		}
	}
	return false
}

// passthrough sends the original statement to the backend unchanged.
func (s *Session) passthrough(sql string, args []any, binary bool) (*mysql.Result, error) {
	if args != nil && len(args) > 0 {
		return s.be.Execute(sql, args...)
	}
	return s.exec(sql, binary)
}

// exec runs generated SQL; binary uses a server-side prepared statement so
// result rows come back in the binary protocol expected by COM_STMT_EXECUTE.
func (s *Session) exec(sql string, binary bool) (*mysql.Result, error) {
	s.logf("SQL %s", sql)
	if !binary {
		return s.be.Execute(sql)
	}
	st, err := s.be.Prepare(sql)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	return st.Execute()
}

// captureWarnings records the warnings of the user's statement before the
// proxy runs statements of its own.
func (s *Session) captureWarnings(r *mysql.Result) {
	if r == nil || r.Warnings == 0 {
		return
	}
	if w, err := s.be.Execute("SHOW WARNINGS"); err == nil {
		s.pendingWarnings = w
	}
}

// execMain runs the statement whose outcome the client sees.
func (s *Session) execMain(sql string, binary bool) (*mysql.Result, error) {
	r, err := s.exec(sql, binary)
	if err == nil {
		s.captureWarnings(r)
	}
	return r, err
}

// isGroupByStrictness: MySQL errors that ONLY_FULL_GROUP_BY raises.
func isGroupByStrictness(err error) bool {
	var me *mysql.MyError
	if errors.As(unwrapMyError(err), &me) {
		return me.Code == 1055 || me.Code == 1140 || me.Code == 3065
	}
	return false
}

// execRelaxedGroupBy re-runs a rewritten query without ONLY_FULL_GROUP_BY.
// MySQL accepts columns functionally dependent on a GROUP BY primary key, but
// in the physical table the key includes branch_id and revision, so after
// rewriting it can no longer see that dependency.
func (s *Session) execRelaxedGroupBy(sql string, binary bool) (*mysql.Result, error) {
	var kept []string
	for _, m := range strings.Split(s.sqlMode, ",") {
		if m != "" && m != "ONLY_FULL_GROUP_BY" {
			kept = append(kept, m)
		}
	}
	if _, err := s.be.Execute("SET SESSION sql_mode = " + catalog.QuoteString(strings.Join(kept, ","), s.noBackslash)); err != nil {
		return nil, err
	}
	r, err := s.exec(sql, binary)
	if _, rerr := s.be.Execute("SET SESSION sql_mode = " + catalog.QuoteString(s.sqlMode, s.noBackslash)); rerr != nil && err == nil {
		err = rerr
	}
	return r, err
}

// groupByErrorIsReal decides whether an ONLY_FULL_GROUP_BY error of a
// rewritten query is the application's own: the original statement is
// prepared against temporary tables with the logical definitions (same
// columns, logical primary and unique keys) that shadow the branched tables.
func (s *Session) groupByErrorIsReal(orig string, tables []*catalog.Table) bool {
	x := s.ctx()
	st, err := x.ParseOne(orig)
	if err != nil {
		return false
	}
	// Every occurrence of a branched table gets a temporary table of its
	// own (a temporary table can't be opened twice in one query).
	var made []string
	defer func() {
		for _, n := range made {
			_, _ = s.be.Execute("DROP TEMPORARY TABLE IF EXISTS " + n)
		}
	}()
	var srcs []*ast.TableSource
	st.Accept(&tableSourceCollector{out: &srcs})
	for _, ts := range srcs {
		tn := ts.Source.(*ast.TableName)
		t := x.ManagedTable(tn)
		if t == nil {
			continue
		}
		keep, err := s.logicalBody(t)
		if err != nil {
			s.logf("group by check: %v", err)
			return false
		}
		tmp := fmt.Sprintf("_bm_gb%d", len(made))
		name := catalog.QuoteIdent(s.p.cat.DB) + "." + catalog.QuoteIdent(tmp)
		if _, err := s.be.Execute("CREATE TEMPORARY TABLE " + name + " (\n" + strings.Join(keep, "\n")); err != nil {
			s.logf("group by check: %v", err)
			return false
		}
		made = append(made, name)
		if ts.AsName.O == "" {
			ts.AsName = tn.Name
		}
		ts.Source = &ast.TableName{Schema: ast.NewCIStr(s.p.cat.DB), Name: ast.NewCIStr(tmp)}
	}
	sql, err := x.Restore(st)
	if err != nil {
		return false
	}
	ps, err := s.be.Prepare(sql)
	s.logf("group by check: %v", err)
	if err != nil {
		return isGroupByStrictness(err)
	}
	ps.Close()
	return false
}

type tableSourceCollector struct{ out *[]*ast.TableSource }

func (c *tableSourceCollector) Enter(n ast.Node) (ast.Node, bool) {
	if ts, ok := n.(*ast.TableSource); ok {
		if _, isName := ts.Source.(*ast.TableName); isName {
			*c.out = append(*c.out, ts)
		}
	}
	return n, false
}
func (c *tableSourceCollector) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// generic rewrites read positions and runs the statement.
func (s *Session) generic(x *rewrite.Ctx, st ast.StmtNode, sql string, args []any, binary bool) (*mysql.Result, error) {
	rewrite.PreserveFieldNames(st)
	var tables []*catalog.Table
	plain := true // only branched tables and ordinary ones (no logical views)
	for _, tn := range rewrite.TableNames(st) {
		if t := x.ManagedTable(tn); t != nil {
			tables = append(tables, t)
		} else if x.LogicalView(tn) != nil {
			plain = false
		}
	}
	res, err := x.Rewrite(st)
	if err != nil {
		return nil, err
	}
	if !res.Changed {
		return s.passthrough(sql, args, binary)
	}
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	r, err := s.exec(out, binary)
	if err != nil && len(res.Tables) == 1 {
		// Errors about the physical scan name the internal alias.
		var me *mysql.MyError
		if errors.As(unwrapMyError(err), &me) && strings.Contains(me.Message, "_bm_t") {
			for name := range res.Tables {
				me.Message = strings.ReplaceAll(me.Message, "'_bm_t'", "'"+name+"'")
				me.Message = strings.ReplaceAll(me.Message, "`_bm_t`", "`"+name+"`")
			}
			err = me
		}
	}
	if err != nil && isGroupByStrictness(err) && strings.Contains(s.sqlMode, "ONLY_FULL_GROUP_BY") {
		if plain && s.groupByErrorIsReal(sql, tables) {
			// Columns of branched tables are named through derived tables
			// ('c.name'); MySQL names base table columns 'db.c.name'.
			var me *mysql.MyError
			if errors.As(unwrapMyError(err), &me) {
				for alias := range res.Aliases {
					me.Message = strings.ReplaceAll(me.Message, "column '"+alias+".", "column '"+s.p.cat.DB+"."+alias+".")
				}
				err = me
			}
			return nil, err
		}
		r, err = s.execRelaxedGroupBy(out, binary)
	}
	if err == nil {
		s.fixMetadata(r, res)
	}
	return r, err
}

// fixMetadata makes column definitions of rewritten queries look like those
// of the original query: a column read from a derived table reports the
// internal alias as org_table, no schema and no key flags.
func (s *Session) fixMetadata(r *mysql.Result, res *rewrite.Result) {
	if r == nil || r.Resultset == nil {
		return
	}
	for _, f := range r.Fields {
		t := res.Aliases[string(f.Table)]
		if t == nil || !strings.HasPrefix(string(f.OrgTable), "_bm_") || !t.HasColumn(string(f.OrgName)) {
			continue
		}
		f.Data = nil // re-encode from the fields below
		f.Schema = []byte(s.p.cat.DB)
		f.OrgTable = []byte(t.Name)
		if t.PKIndex(string(f.OrgName)) >= 0 {
			f.Flag |= mysql.PRI_KEY_FLAG
		}
	}
}

func (s *Session) implicitBegin() error {
	if s.autocommit || s.inTx {
		return nil
	}
	if err := s.beginBackend("BEGIN"); err != nil {
		return err
	}
	s.startTx()
	return nil
}

// beginBackend starts a backend transaction at READ COMMITTED whatever the
// session level, which the proxy's locking protocol relies on.
func (s *Session) beginBackend(sql string) error {
	if _, err := s.be.Execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
		// With autocommit = 0, a statement the proxy passes straight through
		// (SHOW, EXPLAIN, ...) opens a backend transaction of its own. BEGIN
		// would commit it implicitly; do that first, then set the level.
		var me *mysql.MyError
		if !errors.As(unwrapMyError(err), &me) || me.Code != 1568 {
			return err
		}
		if _, err := s.be.Execute("COMMIT"); err != nil {
			return err
		}
		if _, err := s.be.Execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
			return err
		}
	}
	_, err := s.be.Execute(sql)
	return err
}

// readChain is the chain for a consistent (non-locking) read: in a
// REPEATABLE READ transaction the own branch is limited to the snapshot
// revision pinned at the first such read, plus the transaction's own rows.
func (s *Session) readChain() ([]catalog.Level, error) {
	if s.asOf < 0 && s.distApplies() {
		return s.distReadChain()
	}
	if !s.inTx || s.txIso != "REPEATABLE-READ" || s.asOf >= 0 {
		return s.chain, nil
	}
	if s.snapRev < 0 {
		if err := s.pinSnapshot(); err != nil {
			return nil, err
		}
	}
	c := append([]catalog.Level{}, s.chain...)
	c[0].Bound, c[0].Temp = s.snapRev, s.txTemp
	return c, nil
}

func (s *Session) pinSnapshot() error {
	r, err := s.be.Execute(fmt.Sprintf("SELECT head_revision FROM %s WHERE id = %d", s.p.cat.T(catalog.BranchesTable), s.branch.ID))
	if err != nil {
		return err
	}
	s.snapRev, err = r.GetInt(0, 0)
	return err
}

// ---------------------------------------------------------------------------
// Transactions

func (s *Session) startTx() {
	s.inTx = true
	s.txStmts = 0
	s.txSeq++
	// Unique among concurrently open transactions on this MySQL server:
	// backend connection ids are unique while the connection lives.
	s.txTemp = catalog.TempBase + s.beConnID<<24 + (s.txSeq & 0xFFFFFF)
	s.txWrites = map[string]*catalog.Table{}
	s.txIso = s.sessIso
	if s.nextIso != "" {
		s.txIso, s.nextIso = s.nextIso, ""
	}
	s.snapRev = -1
}

func (s *Session) endTx() {
	s.serialLocked = nil
	s.inTx = false
	s.txWrites = nil
	s.snapRev = -1
	s.distEpoch, s.distTxChain = -1, nil
	s.p.preds.release(s)
}

// commitTx publishes the transaction's rows as the branch's next revision and
// commits. The revision is allocated under the branch row's X lock, which is
// held until COMMIT, so revisions are published in commit order and a branch
// forked concurrently sees either all or none of this transaction.
func (s *Session) commitTx() (*mysql.Result, error) {
	if !s.inTx {
		return s.be.Execute("COMMIT")
	}
	if len(s.txWrites) > 0 {
		if err := s.publish(); err != nil {
			_, _ = s.be.Execute("ROLLBACK")
			s.endTx()
			return nil, err
		}
	}
	r, err := s.be.Execute("COMMIT")
	s.endTx()
	return r, err
}

func (s *Session) publish() error {
	b := s.branch.ID
	// A branch being deleted (renamed by BRANCH DELETE) takes no commits.
	cond := s.distCommitCond()
	ur, err := s.be.Execute(fmt.Sprintf("UPDATE %s SET head_revision = head_revision + 1 WHERE id = %d AND name NOT LIKE '#deleted-%%'%s", s.p.cat.T(catalog.BranchesTable), b, cond))
	if err != nil {
		return err
	}
	if ur.AffectedRows == 0 && cond != "" {
		// A distributed commit was reserved or published on this branch
		// during the transaction (docs/DIST_PROTOCOL.md §4.6, G9).
		return catalog.ErrPending(s.branch.Name)
	}
	if ur.AffectedRows == 0 {
		return mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("BranchMySQL: branch '%s' was deleted; the transaction was rolled back", s.branch.Name))
	}
	r, err := s.be.Execute(fmt.Sprintf("SELECT head_revision FROM %s WHERE id = %d", s.p.cat.T(catalog.BranchesTable), b))
	if err != nil {
		return err
	}
	rev, err := r.GetInt(0, 0)
	if err != nil {
		return err
	}
	for _, t := range s.txWrites {
		if _, err := s.be.Execute(fmt.Sprintf("UPDATE %s SET %s = %d WHERE %s = %d AND %s = %d",
			catalog.QuoteIdent(t.Name), catalog.QuoteIdent(catalog.ColRevision), rev,
			catalog.QuoteIdent(catalog.ColBranch), b, catalog.QuoteIdent(catalog.ColRevision), s.txTemp)); err != nil {
			return err
		}
		if t.HasSuperseded {
			// The versions this revision replaces in the branch.
			q := catalog.QuoteIdent
			var on []string
			for _, p := range t.PK {
				on = append(on, fmt.Sprintf("`_bm_n`.%s = `_bm_o`.%s", q(p), q(p)))
			}
			if _, err := s.be.Execute(fmt.Sprintf("UPDATE %s AS `_bm_o` JOIN %s AS `_bm_n` ON `_bm_n`.%s = %d AND `_bm_n`.%s = %d AND %s "+
				"SET `_bm_o`.%s = %d WHERE `_bm_o`.%s = %d AND `_bm_o`.%s < %d AND `_bm_o`.%s = 0",
				q(t.Name), q(t.Name), q(catalog.ColBranch), b, q(catalog.ColRevision), rev, strings.Join(on, " AND "),
				q(catalog.ColSuperseded), rev, q(catalog.ColBranch), b, q(catalog.ColRevision), rev, q(catalog.ColSuperseded))); err != nil {
				return err
			}
		}
	}
	s.logf("published revision %d of branch %s", rev, s.branch.Name)
	return nil
}

func (s *Session) rollbackTx() (*mysql.Result, error) {
	r, err := s.be.Execute("ROLLBACK")
	s.endTx()
	return r, err
}

// writeTx runs fn atomically: in its own transaction under autocommit, or
// under a savepoint inside an open transaction (our write paths issue several
// backend statements; a failure must not leave half of them applied).
func (s *Session) writeTx(fn func() (*mysql.Result, error)) (*mysql.Result, error) {
	if s.asOf >= 0 {
		return nil, mysql.NewError(mysql.ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION,
			fmt.Sprintf("BranchMySQL: session is a read-only view of branch '%s' at revision %d", s.branch.Name, s.asOf))
	}
	if s.writeDepth > 0 { // part of an enclosing statement
		return fn()
	}
	s.writeDepth++
	defer func() { s.writeDepth-- }()
	auto := !s.inTx
	if auto {
		if err := s.beginBackend("BEGIN"); err != nil {
			return nil, err
		}
		s.startTx()
	} else if _, err := s.be.Execute("SAVEPOINT _bm_stmt"); err != nil {
		return nil, err
	}
	if err := s.distWriteCheck(); err != nil {
		return nil, err
	}
	r, err := fn()
	if err == nil && len(s.txWrites) > 0 {
		// A row falling into another transaction's locked range: undo the
		// statement, so it holds nothing while waiting, and let handle()
		// run it again once the range is free.
		var l *predLock
		if l, err = s.predicateConflict(); err == nil && l != nil {
			if auto {
				_, _ = s.rollbackTx()
			} else {
				_, _ = s.be.Execute("ROLLBACK TO SAVEPOINT _bm_stmt")
			}
			return nil, &retryAfter{owner: l.owner, done: l.done}
		}
		if err == nil {
			s.p.preds.noteWrites(s, s.branch.ID, s.txWrites)
		}
	}
	if err != nil {
		if isTxAborting(err) {
			s.endTx()
		} else if auto {
			_, _ = s.rollbackTx()
		} else {
			_, _ = s.be.Execute("ROLLBACK TO SAVEPOINT _bm_stmt")
		}
		return nil, err
	}
	if auto {
		if _, err := s.commitTx(); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (s *Session) backendDead(err error) bool {
	if _, perr := s.be.Execute("DO 1"); perr != nil {
		var me *mysql.MyError
		return !errors.As(unwrapMyError(perr), &me)
	}
	return false
}

// unwrapMyError returns the MySQL error inside err (the backend client wraps
// errors), so the client receives the backend's code and SQLSTATE unchanged.
func unwrapMyError(err error) error {
	var me *mysql.MyError
	if errors.As(err, &me) {
		return me
	}
	if c, ok := pkgerrors.Cause(err).(*mysql.MyError); ok {
		return c
	}
	return err
}

// isTxAborting: errors after which InnoDB has rolled back the transaction.
func isTxAborting(err error) bool {
	var me *mysql.MyError
	if errors.As(unwrapMyError(err), &me) {
		return me.Code == mysql.ER_LOCK_DEADLOCK
	}
	return false
}

func (s *Session) afterError(err error) {
	if s.inTx && isTxAborting(err) {
		s.endTx()
	}
}

// ---------------------------------------------------------------------------
// SET

func (s *Session) doSet(n *ast.SetStmt, sql string, args []any) (*mysql.Result, error) {
	newAC, acChanged := s.autocommit, false
	pendingNext, pendingSess := "", ""
	for _, va := range n.Variables {
		name := strings.ToLower(va.Name)
		switch {
		case name == "autocommit":
			v, ok := boolConst(va.Value)
			if !ok {
				return nil, rewrite.Unsupported("SET autocommit to a non-constant value")
			}
			newAC, acChanged = v, true
		case strings.Contains(name, "isolation"):
			v, ok := rewrite.ConstValue(va.Value)
			lvl := strings.ToUpper(strings.ReplaceAll(fmt.Sprint(v), " ", "-"))
			switch {
			case !ok:
				return nil, rewrite.Unsupported("SET transaction isolation to a non-constant value")
			case strings.HasSuffix(name, "one_shot"):
				pendingNext = lvl
			case !va.IsGlobal:
				pendingSess = lvl
			}
		}
	}
	if acChanged && newAC && !s.autocommit && s.inTx {
		// MySQL commits the open transaction when autocommit is switched on.
		if _, err := s.commitTx(); err != nil {
			return nil, err
		}
	}
	var r *mysql.Result
	var err error
	if x := s.ctx(); s.touchesManaged(x, n) {
		// SET @v = (SELECT ... FROM <branched table>): the subquery must see
		// the session's branch, not the physical rows of every branch.
		if args != nil {
			return nil, rewrite.Unsupported("SET with parameters reading a branched table")
		}
		if _, err := x.Rewrite(n); err != nil {
			return nil, err
		}
		out, err := x.Restore(n)
		if err != nil {
			return nil, err
		}
		r, err = s.exec(out, false)
	} else {
		r, err = s.passthrough(sql, args, false)
	}
	if err != nil {
		return nil, err
	}
	s.captureWarnings(r) // before the proxy's own reads of the new values
	if acChanged {
		s.autocommit = newAC
	}
	if pendingSess != "" {
		s.sessIso = pendingSess
	}
	if pendingNext != "" {
		if s.inTx {
			return nil, mysql.NewError(1568, "Transaction characteristics can't be changed while a transaction is in progress")
		}
		s.nextIso = pendingNext
	}
	if err := s.refreshSQLMode(); err != nil {
		return nil, err
	}
	return r, nil
}

func boolConst(e ast.ExprNode) (bool, bool) {
	if e == nil {
		return false, false
	}
	if _, ok := e.(*ast.DefaultExpr); ok {
		return true, true
	}
	if c, ok := e.(*ast.ColumnNameExpr); ok {
		switch strings.ToUpper(c.Name.Name.O) {
		case "ON", "TRUE":
			return true, true
		case "OFF", "FALSE":
			return false, true
		}
		return false, false
	}
	v, ok := rewrite.ConstValue(e)
	if !ok {
		return false, false
	}
	switch x := v.(type) {
	case int64:
		return x != 0, true
	case uint64:
		return x != 0, true
	case string:
		switch strings.ToUpper(x) {
		case "ON", "1", "TRUE":
			return true, true
		case "OFF", "0", "FALSE":
			return false, true
		}
	}
	return false, false
}

// mergeExtraWarnings puts the proxy's own warnings before the backend's in
// what SHOW WARNINGS returns, and counts them in the OK packet.
func (s *Session) mergeExtraWarnings(r *mysql.Result) {
	var vals [][]any
	for _, w := range s.extraWarnings {
		vals = append(vals, []any{w.level, w.code, w.msg})
	}
	if s.pendingWarnings != nil && s.pendingWarnings.Resultset != nil {
		for _, row := range textRows(s.pendingWarnings) {
			var v []any
			for _, c := range row {
				if c == nil {
					v = append(v, nil)
				} else {
					v = append(v, *c)
				}
			}
			vals = append(vals, v)
		}
	}
	rs, err := mysql.BuildSimpleTextResultset([]string{"Level", "Code", "Message"}, vals)
	if err != nil {
		return
	}
	s.pendingWarnings = &mysql.Result{Resultset: rs}
	if r != nil {
		r.Warnings += uint16(len(s.extraWarnings))
	}
}

type warning struct {
	level string
	code  int64
	msg   string
}

// collectWarnings keeps the warnings of an intermediate statement (one whose
// result the client never sees directly) for the client's SHOW WARNINGS.
func (s *Session) collectWarnings(r *mysql.Result) {
	if r == nil || r.Warnings == 0 {
		return
	}
	w, err := s.be.Execute("SHOW WARNINGS")
	if err != nil {
		return
	}
	for i := 0; i < w.RowNumber(); i++ {
		lv, _ := w.GetString(i, 0)
		code, _ := w.GetInt(i, 1)
		msg, _ := w.GetString(i, 2)
		s.extraWarnings = append(s.extraWarnings, warning{lv, code, msg})
	}
}

var rowAlias = regexp.MustCompile("(?is)\\s+AS\\s+(`[^`]+`|[A-Za-z_][A-Za-z0-9_$]*)\\s*(\\(([^()]*)\\))?\\s+(ON\\s+DUPLICATE\\s+KEY\\s+UPDATE\\b)")

func (s *Session) parseRowAlias(sql string) ([]ast.StmtNode, bool, error) {
	m := rowAlias.FindStringSubmatchIndex(sql)
	if m == nil {
		return nil, false, nil
	}
	alias := strings.Trim(sql[m[2]:m[3]], "`")
	var colAliases []string
	if m[6] >= 0 {
		for _, c := range strings.Split(sql[m[6]:m[7]], ",") {
			colAliases = append(colAliases, strings.Trim(strings.TrimSpace(c), "`"))
		}
	}
	stripped := sql[:m[0]] + " " + sql[m[8]:]
	stmts, _, err := s.parser.Parse(stripped, "", "")
	if err != nil || len(stmts) != 1 {
		return nil, false, nil
	}
	ins, ok := stmts[0].(*ast.InsertStmt)
	if !ok || len(ins.OnDuplicate) == 0 {
		return nil, false, nil
	}
	if _, tn := tableSourceOf(ins.Table); tn != nil && strings.EqualFold(tn.Name.O, alias) {
		return nil, false, mysql.NewError(1066, fmt.Sprintf("Not unique table/alias: '%s'", alias))
	}
	// alias column -> table column (by position for a column alias list)
	cols := map[string]string{}
	var target []string
	for _, c := range ins.Columns {
		target = append(target, c.Name.O)
	}
	if len(target) == 0 {
		if _, tn := tableSourceOf(ins.Table); tn != nil {
			if t := s.ctx().ManagedTable(tn); t != nil {
				target = t.Columns
			}
		}
	}
	if colAliases != nil {
		if len(colAliases) != len(target) {
			return nil, false, nil
		}
		for i, a := range colAliases {
			cols[strings.ToLower(a)] = target[i]
		}
	}
	v := &rowAliasBinder{alias: strings.ToLower(alias), cols: cols}
	for _, a := range ins.OnDuplicate {
		e, _ := a.Expr.Accept(v)
		a.Expr = e.(ast.ExprNode)
	}
	return stmts, !v.bad, nil
}

type rowAliasBinder struct {
	alias string
	cols  map[string]string
	bad   bool
}

func (v *rowAliasBinder) Enter(n ast.Node) (ast.Node, bool) { return n, false }
func (v *rowAliasBinder) Leave(n ast.Node) (ast.Node, bool) {
	ce, ok := n.(*ast.ColumnNameExpr)
	if !ok || ce.Name.Table.L != v.alias {
		return n, true
	}
	col := ce.Name.Name.O
	if len(v.cols) > 0 {
		mapped, ok := v.cols[ce.Name.Name.L]
		if !ok {
			v.bad = true
			return n, true
		}
		col = mapped
	}
	return &ast.ValuesExpr{Column: &ast.ColumnNameExpr{Name: &ast.ColumnName{Name: ast.NewCIStr(col)}}}, true
}

func (s *Session) tempKey(tn *ast.TableName) string {
	db := tn.Schema.O
	if db == "" {
		db = s.db
	}
	return strings.ToLower(db + "." + tn.Name.O)
}

func (s *Session) allTemporary(tns []*ast.TableName) bool {
	if len(tns) == 0 {
		return false
	}
	for _, tn := range tns {
		if !s.tempTables[s.tempKey(tn)] {
			return false
		}
	}
	return true
}

// columnNames returns the result columns of a SELECT over branched tables.
func (s *Session) columnNames(sql string) ([]string, error) {
	x := s.ctx()
	st, err := x.ParseOne(sql)
	if err != nil {
		return nil, err
	}
	if _, err := x.Rewrite(st); err != nil {
		return nil, err
	}
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	r, err := s.be.Execute("SELECT * FROM (" + out + ") AS `_bm_vc` LIMIT 0")
	if err != nil {
		return nil, err
	}
	var names []string
	for _, f := range r.Fields {
		names = append(names, string(f.Name))
	}
	return names, nil
}

// manageTables branches tables. A session temporary table of the same name
// would receive the conversion's ALTER TABLE (temporary tables shadow even
// qualified names), so then it runs on a connection of its own.
func (s *Session) manageTables(names []string) error {
	for _, n := range names {
		if s.tempTables[strings.ToLower(s.p.cat.DB+"."+n)] {
			return s.p.withSide(func(c *client.Conn) error { return s.p.cat.ManageTables(c, names) })
		}
	}
	return s.p.cat.ManageTables(s.be, names)
}
