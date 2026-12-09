// Package trace implements trace-scoped atomic branching: a trace (one
// logical request across several services) gets two private workspaces, a
// legacy reference workspace forked from shared integration and a target
// workspace forked from the target branch; at the end the target workspace is
// published to the target branch in one InnoDB transaction, or discarded.
//
// MySQL is the authoritative store. The trace row is also the trace's lock:
// participants hold it (FOR UPDATE) for the length of a local transaction,
// finalization takes it too. See docs/TRACE_ARCHITECTURE.md.
package trace

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/givia/branchmysql/internal/catalog"
)

// States.
const (
	Active    = "ACTIVE"
	Preparing = "PREPARING"
	Committed = "COMMITTED"
	Aborted   = "ABORTED"
)

// Table names (in the catalog's metadata schema).
const (
	TracesTable       = "_bm_traces"
	ParticipantsTable = "_bm_trace_participants"
	AbortsTable       = "_bm_trace_aborts"
	SeqTable          = "_bm_trace_seq"
)

// WorkspacePrefix starts the names of workspace branches. Ordinary branch
// names cannot contain it (see the proxy's branch-name rule), and the proxy
// refuses to log in to, switch to, fork or delete such a branch.
const WorkspacePrefix = "~"

// IsWorkspace reports whether a branch name is a trace workspace.
func IsWorkspace(name string) bool { return strings.HasPrefix(name, WorkspacePrefix) }

// Error code of trace failures returned to clients: ER_UNKNOWN_ERROR, with
// a message starting "BranchMySQL: trace <id> aborted" or "... is <state>".
// (MySQL has no code for this; reusing one with another meaning would mislead.)
const (
	ErrTraceAborted  = mysql.ER_UNKNOWN_ERROR
	ErrTraceInactive = mysql.ER_UNKNOWN_ERROR
)

// Trace is a trace row.
type Trace struct {
	PK           int64 // logical start sequence
	TraceID      string
	Target       int64
	TargetWS     int64
	LegacyWS     int64
	TargetStart  int64
	SharedStart  int64
	State        string
	Reason       string
	CommitSeq    int64
	PublishedRev int64
	Expired      bool
	AbortPending string // an abort request exists (reason), state not yet ABORTED
	Token        string // only set by Create
	tokenSHA     string
}

// Effective is the state a client should act on: a pending abort request
// makes a non-terminal trace effectively ABORTED (it can never publish).
func (t *Trace) Effective() string {
	if t.State != Committed && t.State != Aborted && t.AbortPending != "" {
		return Aborted
	}
	return t.State
}

// Hooks lets tests inject failures. A non-nil error returned by a hook stops
// the operation at that point as if the process had died there: the
// connection is closed without COMMIT (InnoDB rolls back), nothing else runs.
var Hooks func(point string) error

func hook(point string) error {
	if Hooks == nil {
		return nil
	}
	return Hooks(point)
}

// ErrCrash is what a hook returns to simulate a crash.
var ErrCrash = errors.New("injected crash")

// Bootstrap creates the trace tables.
func Bootstrap(conn *client.Conn, cat *catalog.Catalog) error {
	for _, s := range []string{
		`CREATE TABLE IF NOT EXISTS ` + cat.T(TracesTable) + ` (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			trace_id CHAR(32) NOT NULL,
			token_sha CHAR(64) NOT NULL,
			target_branch BIGINT NOT NULL,
			target_ws BIGINT NOT NULL DEFAULT 0,
			legacy_ws BIGINT NOT NULL DEFAULT 0,
			target_start_rev BIGINT NOT NULL,
			shared_start_rev BIGINT NOT NULL,
			state ENUM('ACTIVE','PREPARING','COMMITTED','ABORTED') NOT NULL,
			commit_seq BIGINT NULL,
			published_rev BIGINT NULL,
			published_rows BIGINT NULL,
			reason VARCHAR(2000) NULL,
			created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			expires_at TIMESTAMP(6) NOT NULL,
			prepared_at TIMESTAMP(6) NULL,
			finished_at TIMESTAMP(6) NULL,
			cleaned_at TIMESTAMP(6) NULL,
			UNIQUE KEY trace_id_uq (trace_id),
			UNIQUE KEY commit_seq_uq (commit_seq),
			KEY state_idx (state)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS ` + cat.T(ParticipantsTable) + ` (
			trace BIGINT NOT NULL,
			participant VARCHAR(128) NOT NULL,
			role VARCHAR(16) NOT NULL,
			ops BIGINT NOT NULL DEFAULT 0,
			first_op TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			last_op TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			failure VARCHAR(2000) NULL,
			PRIMARY KEY (trace, participant)
		) ENGINE=InnoDB`,
		// Abort requests are inserted without the trace lock, so any
		// participant (or the coordinator) can invalidate a trace at once,
		// even while another participant holds the lock. Publication reads
		// them with a locking read in the same transaction that commits.
		`CREATE TABLE IF NOT EXISTS ` + cat.T(AbortsTable) + ` (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			trace BIGINT NOT NULL,
			reason VARCHAR(2000) NOT NULL,
			-- 1: a participant's crash guard (MarkStopped). It means "abort"
			-- only when read under the trace lock: its live holder deletes
			-- it inside its own hold.
			stopped TINYINT NOT NULL DEFAULT 0,
			created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			KEY trace_idx (trace)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS ` + cat.T(SeqTable) + ` (
			id TINYINT NOT NULL PRIMARY KEY,
			next_seq BIGINT NOT NULL
		) ENGINE=InnoDB`,
		`INSERT IGNORE INTO ` + cat.T(SeqTable) + ` VALUES (1, 0)`,
	} {
		if _, err := conn.Execute(s); err != nil {
			return fmt.Errorf("trace bootstrap: %w", err)
		}
	}
	return nil
}

// TokenSHA is the stored form of a capability token.
func TokenSHA(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// ValidTraceID reports whether s is a W3C trace-id (32 lower-case hex
// digits, not all zero).
func ValidTraceID(s string) bool {
	if len(s) != 32 || s == strings.Repeat("0", 32) {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func q(s string) string { return catalog.QuoteString(s, false) }

func rollback(conn *client.Conn) { _, _ = conn.Execute("ROLLBACK") }

// begin starts a REPEATABLE READ transaction: locking reads of the abort
// requests then also lock the gap, so a concurrent request waits until the
// publication has committed.
func begin(conn *client.Conn) error {
	if _, err := conn.Execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		return err
	}
	_, err := conn.Execute("BEGIN")
	return err
}

const traceCols = `id, trace_id, token_sha, target_branch, target_ws, legacy_ws, target_start_rev, shared_start_rev, state,
	IFNULL(reason, ''), IFNULL(commit_seq, 0), IFNULL(published_rev, 0), expires_at < NOW(6)`

func scanTrace(r *mysql.Result) *Trace {
	if r.RowNumber() == 0 {
		return nil
	}
	t := &Trace{}
	t.PK, _ = r.GetInt(0, 0)
	t.TraceID, _ = r.GetString(0, 1)
	t.tokenSHA, _ = r.GetString(0, 2)
	t.Target, _ = r.GetInt(0, 3)
	t.TargetWS, _ = r.GetInt(0, 4)
	t.LegacyWS, _ = r.GetInt(0, 5)
	t.TargetStart, _ = r.GetInt(0, 6)
	t.SharedStart, _ = r.GetInt(0, 7)
	t.State, _ = r.GetString(0, 8)
	t.Reason, _ = r.GetString(0, 9)
	t.CommitSeq, _ = r.GetInt(0, 10)
	t.PublishedRev, _ = r.GetInt(0, 11)
	exp, _ := r.GetInt(0, 12)
	t.Expired = exp != 0
	return t
}

// requestsOnly returns the first explicit abort request's reason ("" if
// none), without locks and without crash guards: what a reader that does not
// hold the trace lock may conclude (a live participant's guard is visible).
func requestsOnly(conn *client.Conn, cat *catalog.Catalog, pk int64) (string, error) {
	r, err := conn.Execute(fmt.Sprintf("SELECT reason FROM %s WHERE trace = %d AND stopped = 0 ORDER BY id LIMIT 1", cat.T(AbortsTable), pk))
	if err != nil || r.RowNumber() == 0 {
		return "", err
	}
	s, _ := r.GetString(0, 0)
	return s, nil
}

// pendingAbort returns the reason of the first pending abort ("" if none)
// as seen by a holder of the trace lock: explicit abort requests, and crash
// guards of participants that are gone. A live participant keeps its guard
// row locked, so guards are read with SKIP LOCKED. With lockRequests the
// read of requests is a locking read (under REPEATABLE READ it also locks
// the gap, so a concurrent request waits until the transaction ends).
func pendingAbort(conn *client.Conn, cat *catalog.Catalog, pk int64, lockRequests bool) (string, error) {
	sql := fmt.Sprintf("SELECT reason FROM %s WHERE trace = %d AND stopped = 0 ORDER BY id", cat.T(AbortsTable), pk)
	if lockRequests {
		sql += " FOR SHARE"
	}
	r, err := conn.Execute(sql)
	if err != nil {
		return "", err
	}
	if r.RowNumber() > 0 {
		s, _ := r.GetString(0, 0)
		if s == "" {
			s = "aborted"
		}
		return s, nil
	}
	return deadGuard(conn, cat, pk)
}

// deadGuard returns the reason of a crash guard whose owner is gone. A guard
// is unlocked for two round trips right after its owner inserted it (before
// the owner's hold locks it): an unlocked guard counts only if it is still
// unlocked a moment later.
func deadGuard(conn *client.Conn, cat *catalog.Catalog, pk int64) (string, error) {
	q := fmt.Sprintf("SELECT reason FROM %s WHERE trace = %d AND stopped = 1 ORDER BY id LIMIT 1 FOR SHARE SKIP LOCKED", cat.T(AbortsTable), pk)
	var reason string
	for i := 0; i < 2; i++ {
		r, err := conn.Execute(q)
		if err != nil {
			return "", err
		}
		if r.RowNumber() == 0 {
			return "", nil
		}
		reason, _ = r.GetString(0, 0)
		if i == 0 {
			time.Sleep(GuardGrace)
		}
	}
	return reason, nil
}

// GuardGrace is how long an unlocked crash guard may be young.
var GuardGrace = 50 * time.Millisecond

// Coordinator creates and finalizes traces.
type Coordinator struct {
	Cat *catalog.Catalog
	// LockWait bounds waits for the trace lock (seconds): finalization
	// waiting for a participant that does not finish aborts the trace.
	LockWait int
}

func (c *Coordinator) lockWait(conn *client.Conn) error {
	w := c.LockWait
	if w <= 0 {
		w = 10
	}
	_, err := conn.Execute(fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", w))
	return err
}

// Create starts a trace on the named target branch. traceID may be empty
// (one is generated) or a W3C trace-id from the caller's traceparent. ttl
// bounds the trace's life: an ACTIVE trace past it is aborted.
func (c *Coordinator) Create(conn *client.Conn, target, traceID string, ttl time.Duration) (*Trace, error) {
	if traceID == "" {
		traceID = randomHex(16)
	}
	if !ValidTraceID(traceID) {
		return nil, fmt.Errorf("invalid trace id %q", traceID)
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if err := c.Cat.Refresh(conn); err != nil {
		return nil, err
	}
	token := randomHex(32)
	if err := begin(conn); err != nil {
		return nil, err
	}
	fail := func(err error) (*Trace, error) { rollback(conn); return nil, err }
	// Lock both branch rows shared: no commit to either can happen between
	// reading their heads and forking the workspaces, so the recorded
	// starting revisions are the workspaces' fork points.
	r, err := conn.Execute(fmt.Sprintf("SELECT id, name, IFNULL(parent_id, 0), head_revision FROM %s WHERE name = %s OR parent_id IS NULL ORDER BY id FOR SHARE",
		c.Cat.T(catalog.BranchesTable), q(target)))
	if err != nil {
		return fail(err)
	}
	var rootID, rootHead, targetID, targetHead int64
	for i := 0; i < r.RowNumber(); i++ {
		id, _ := r.GetInt(i, 0)
		name, _ := r.GetString(i, 1)
		parent, _ := r.GetInt(i, 2)
		head, _ := r.GetInt(i, 3)
		if parent == 0 {
			rootID, rootHead = id, head
		}
		if name == target {
			targetID, targetHead = id, head
			if parent == 0 {
				return fail(fmt.Errorf("the target of a trace cannot be shared integration (%s)", target))
			}
		}
	}
	if targetID == 0 || IsWorkspace(target) || strings.HasPrefix(target, "#") {
		return fail(fmt.Errorf("unknown target branch %q", target))
	}
	if _, err := conn.Execute(fmt.Sprintf(`INSERT INTO %s (trace_id, token_sha, target_branch, target_start_rev, shared_start_rev, state, expires_at)
		VALUES (%s, %s, %d, %d, %d, 'ACTIVE', NOW(6) + INTERVAL %d MICROSECOND)`,
		c.Cat.T(TracesTable), q(traceID), q(TokenSHA(token)), targetID, targetHead, rootHead, ttl.Microseconds())); err != nil {
		return fail(err)
	}
	r, err = conn.Execute("SELECT LAST_INSERT_ID()")
	if err != nil {
		return fail(err)
	}
	pk, _ := r.GetInt(0, 0)
	ws := func(suffix string, parent, rev int64) (int64, error) {
		if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (name, parent_id, fork_revision) VALUES (%s, %d, %d)",
			c.Cat.T(catalog.BranchesTable), q(fmt.Sprintf("%st%d.%s", WorkspacePrefix, pk, suffix)), parent, rev)); err != nil {
			return 0, err
		}
		r, err := conn.Execute("SELECT LAST_INSERT_ID()")
		if err != nil {
			return 0, err
		}
		return r.GetInt(0, 0)
	}
	legacy, err := ws("L", rootID, rootHead)
	if err != nil {
		return fail(err)
	}
	tws, err := ws("T", targetID, targetHead)
	if err != nil {
		return fail(err)
	}
	if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET target_ws = %d, legacy_ws = %d WHERE id = %d", c.Cat.T(TracesTable), tws, legacy, pk)); err != nil {
		return fail(err)
	}
	if err := hook("create.before-commit"); err != nil {
		return fail(err)
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return nil, err
	}
	return &Trace{PK: pk, TraceID: traceID, Target: targetID, TargetWS: tws, LegacyWS: legacy,
		TargetStart: targetHead, SharedStart: rootHead, State: Active, Token: token}, nil
}

// Get reads a trace (nil if unknown), with any pending abort request.
func (c *Coordinator) Get(conn *client.Conn, traceID string) (*Trace, error) {
	r, err := conn.Execute(fmt.Sprintf("SELECT %s FROM %s WHERE trace_id = %s", traceCols, c.Cat.T(TracesTable), q(traceID)))
	if err != nil {
		return nil, err
	}
	t := scanTrace(r)
	if t == nil {
		return nil, nil
	}
	if t.AbortPending, err = requestsOnly(conn, c.Cat, t.PK); err != nil {
		return nil, err
	}
	return t, nil
}

// settle aborts an ACTIVE trace under its lock if an abort request (crash
// guards included: under the lock a remaining guard's holder is gone) is
// pending.
func (c *Coordinator) settle(conn *client.Conn, traceID string) error {
	if err := c.lockWait(conn); err != nil {
		return err
	}
	if err := begin(conn); err != nil {
		return err
	}
	r, err := conn.Execute(fmt.Sprintf("SELECT %s FROM %s WHERE trace_id = %s FOR UPDATE", traceCols, c.Cat.T(TracesTable), q(traceID)))
	if err != nil {
		rollback(conn)
		if isLockTimeout(err) {
			return nil // a participant is running; try again later
		}
		return err
	}
	t := scanTrace(r)
	if t == nil || t.State != Active {
		rollback(conn)
		return nil
	}
	reason, err := pendingAbort(conn, c.Cat, t.PK, true)
	if err != nil {
		rollback(conn)
		return err
	}
	if reason != "" {
		if err := setAborted(conn, c.Cat, t.PK, reason); err != nil {
			rollback(conn)
			return err
		}
	}
	_, err = conn.Execute("COMMIT")
	return err
}

// RequestAbort invalidates a trace without waiting for its lock. It returns
// the trace's state afterwards: COMMITTED if the trace had already
// committed (the request is then void), otherwise ABORTED (effective at
// once: publication checks requests in its own transaction). The state
// transition itself is made by Abort or by the next finalization/recovery.
func (c *Coordinator) RequestAbort(conn *client.Conn, traceID, reason string) (*Trace, error) {
	t, err := c.Get(conn, traceID)
	if err != nil || t == nil {
		return t, err
	}
	if t.State == Committed || t.State == Aborted {
		return t, nil
	}
	if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (trace, reason) VALUES (%d, %s)", c.Cat.T(AbortsTable), t.PK, q(truncate(reason)))); err != nil {
		return nil, err
	}
	// The insert waited for any publication holding the gap lock: the state
	// read now is final if the trace committed meanwhile.
	return c.Get(conn, traceID)
}

func truncate(s string) string {
	if len(s) > 1900 {
		return s[:1900] + "..."
	}
	return s
}

// Abort requests an abort and then makes the transition to ABORTED under
// the trace lock (waiting for a running local transaction to finish).
func (c *Coordinator) Abort(conn *client.Conn, traceID, reason string) (*Trace, error) {
	t, err := c.RequestAbort(conn, traceID, reason)
	if err != nil || t == nil || t.State == Committed || t.State == Aborted {
		return t, err
	}
	if err := c.lockWait(conn); err != nil {
		return nil, err
	}
	if err := begin(conn); err != nil {
		return nil, err
	}
	if _, err := conn.Execute(fmt.Sprintf("SELECT id FROM %s WHERE id = %d FOR UPDATE", c.Cat.T(TracesTable), t.PK)); err != nil {
		rollback(conn)
		if isLockTimeout(err) {
			return c.Get(conn, traceID) // effective ABORTED; transition later
		}
		return nil, err
	}
	if err := setAborted(conn, c.Cat, t.PK, reason); err != nil {
		rollback(conn)
		return nil, err
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return nil, err
	}
	return c.Get(conn, traceID)
}

func setAborted(conn *client.Conn, cat *catalog.Catalog, pk int64, reason string) error {
	_, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'ABORTED', reason = IFNULL(reason, %s), finished_at = NOW(6) WHERE id = %d AND state IN ('ACTIVE', 'PREPARING')",
		cat.T(TracesTable), q(truncate(reason)), pk))
	return err
}

func isLockTimeout(err error) bool {
	var me *mysql.MyError
	return errors.As(err, &me) && (me.Code == mysql.ER_LOCK_WAIT_TIMEOUT || me.Code == mysql.ER_LOCK_DEADLOCK)
}

// Finalize prepares and publishes a trace. It is idempotent: on a terminal
// trace it returns the trace unchanged. On success the trace is COMMITTED;
// any failed check leaves it ABORTED with the reason.
func (c *Coordinator) Finalize(conn *client.Conn, traceID string) (*Trace, error) {
	t, err := c.prepare(conn, traceID)
	if err != nil || t == nil || t.State != Preparing {
		return t, err
	}
	if err := hook("finalize.after-prepare"); err != nil {
		return nil, err
	}
	return c.Publish(conn, traceID)
}

// prepare moves ACTIVE to PREPARING under the trace lock, so it waits for
// running local transactions and no operation can start afterwards.
func (c *Coordinator) prepare(conn *client.Conn, traceID string) (*Trace, error) {
	if err := c.lockWait(conn); err != nil {
		return nil, err
	}
	if err := begin(conn); err != nil {
		return nil, err
	}
	r, err := conn.Execute(fmt.Sprintf("SELECT %s FROM %s WHERE trace_id = %s FOR UPDATE", traceCols, c.Cat.T(TracesTable), q(traceID)))
	if err != nil {
		rollback(conn)
		if isLockTimeout(err) {
			// A participant is still running: the trace cannot be
			// finalized consistently.
			return c.RequestAbort(conn, traceID, "finalization timed out waiting for a participant's local transaction")
		}
		return nil, err
	}
	t := scanTrace(r)
	if t == nil || t.State != Active {
		rollback(conn)
		if t == nil {
			return nil, nil
		}
		return c.Get(conn, traceID)
	}
	reason, err := pendingAbort(conn, c.Cat, t.PK, true)
	if err != nil {
		rollback(conn)
		return nil, err
	}
	if reason == "" && t.Expired {
		reason = "trace expired"
	}
	if reason != "" {
		if err := setAborted(conn, c.Cat, t.PK, reason); err != nil {
			rollback(conn)
			return nil, err
		}
	} else if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'PREPARING', prepared_at = NOW(6) WHERE id = %d AND state = 'ACTIVE'", c.Cat.T(TracesTable), t.PK)); err != nil {
		rollback(conn)
		return nil, err
	}
	if err := hook("prepare.before-commit"); err != nil {
		rollback(conn)
		return nil, err
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return nil, err
	}
	return c.Get(conn, traceID)
}

// Publish publishes a PREPARING trace: in one transaction it locks the trace
// row and the target branch row, checks that no abort was requested and that
// the target head is still the trace's starting revision, copies the latest
// version of every key the target workspace changed into the target branch as
// the next revision, marks the versions they replace, and sets COMMITTED.
func (c *Coordinator) Publish(conn *client.Conn, traceID string) (*Trace, error) {
	if err := c.Cat.Refresh(conn); err != nil {
		return nil, err
	}
	if err := c.lockWait(conn); err != nil {
		return nil, err
	}
	if err := begin(conn); err != nil {
		return nil, err
	}
	fail := func(err error) (*Trace, error) { rollback(conn); return nil, err }
	r, err := conn.Execute(fmt.Sprintf("SELECT %s FROM %s WHERE trace_id = %s FOR UPDATE", traceCols, c.Cat.T(TracesTable), q(traceID)))
	if err != nil {
		return fail(err)
	}
	t := scanTrace(r)
	if t == nil || t.State != Preparing {
		rollback(conn)
		if t == nil {
			return nil, nil
		}
		return c.Get(conn, traceID)
	}
	abort := func(reason string) (*Trace, error) {
		// Undo nothing explicitly: the copy (if started) is rolled back with
		// the savepoint, the abort is committed alone.
		if _, err := conn.Execute("ROLLBACK TO SAVEPOINT _bm_publish"); err != nil {
			return fail(err)
		}
		if err := setAborted(conn, c.Cat, t.PK, reason); err != nil {
			return fail(err)
		}
		if _, err := conn.Execute("COMMIT"); err != nil {
			return nil, err
		}
		return c.Get(conn, traceID)
	}
	if _, err := conn.Execute("SAVEPOINT _bm_publish"); err != nil {
		return fail(err)
	}
	reason, err := pendingAbort(conn, c.Cat, t.PK, true)
	if err != nil {
		return fail(err)
	}
	if reason != "" {
		return abort(reason)
	}
	// The target's head must not have moved since the trace started.
	r, err = conn.Execute(fmt.Sprintf("UPDATE %s SET head_revision = head_revision + 1 WHERE id = %d AND head_revision = %d AND name NOT LIKE '#deleted-%%'",
		c.Cat.T(catalog.BranchesTable), t.Target, t.TargetStart))
	if err != nil {
		return fail(err)
	}
	if r.AffectedRows != 1 {
		return abort("target branch advanced since the trace started (first committer wins)")
	}
	rev := t.TargetStart + 1
	r, err = conn.Execute(fmt.Sprintf("SELECT head_revision FROM %s WHERE id = %d", c.Cat.T(catalog.BranchesTable), t.TargetWS))
	if err != nil {
		return fail(err)
	}
	if r.RowNumber() == 0 {
		return abort("target workspace missing")
	}
	wsHead, _ := r.GetInt(0, 0)
	var rows int64
	for i, name := range c.Cat.TableNames() {
		tb := c.Cat.Table(name)
		n, err := publishTable(conn, c.Cat, tb, t.TargetWS, wsHead, t.Target, rev)
		if err != nil {
			return fail(err)
		}
		rows += n
		if i == 0 {
			if err := hook("publish.after-first-table"); err != nil {
				return fail(err)
			}
		}
	}
	if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET next_seq = LAST_INSERT_ID(next_seq + 1) WHERE id = 1", c.Cat.T(SeqTable))); err != nil {
		return fail(err)
	}
	if r, err = conn.Execute("SELECT LAST_INSERT_ID()"); err != nil {
		return fail(err)
	}
	seq, _ := r.GetInt(0, 0)
	if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'COMMITTED', commit_seq = %d, published_rev = %d, published_rows = %d, finished_at = NOW(6) WHERE id = %d AND state = 'PREPARING'",
		c.Cat.T(TracesTable), seq, rev, rows, t.PK)); err != nil {
		return fail(err)
	}
	if err := hook("publish.before-commit"); err != nil {
		return fail(err)
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return nil, err
	}
	if err := hook("publish.after-commit"); err != nil {
		return nil, err
	}
	return c.Get(conn, traceID)
}

// publishTable copies the latest committed version of every key of the
// workspace into the target branch at revision rev and marks the target
// versions they replace. Tombstones are copied as tombstones.
func publishTable(conn *client.Conn, cat *catalog.Catalog, t *catalog.Table, ws, wsHead, target, rev int64) (int64, error) {
	qi := catalog.QuoteIdent
	tbl := qi(cat.DB) + "." + qi(t.Name)
	cols := append([]string{}, t.Columns...)
	if t.HiddenKey() {
		cols = append([]string{catalog.HiddenPK}, cols...)
	}
	var dst, src, pkEq []string
	for _, c := range cols {
		dst = append(dst, qi(c))
		src = append(src, "`w`."+qi(c))
	}
	for _, p := range t.PK {
		pkEq = append(pkEq, fmt.Sprintf("`n`.%s = `w`.%s", qi(p), qi(p)))
	}
	br, rv, del := qi(catalog.ColBranch), qi(catalog.ColRevision), qi(catalog.ColDeleted)
	r, err := conn.Execute(fmt.Sprintf(`INSERT INTO %s (%s, %s, %s, %s)
		SELECT %s, %d, %d, `+"`w`"+`.%s FROM %s AS `+"`w`"+`
		WHERE `+"`w`"+`.%s = %d AND `+"`w`"+`.%s <= %d
		AND NOT EXISTS (SELECT 1 FROM %s AS `+"`n`"+` WHERE `+"`n`"+`.%s = %d AND `+"`n`"+`.%s <= %d AND `+"`n`"+`.%s > `+"`w`"+`.%s AND %s)`,
		tbl, strings.Join(dst, ", "), br, rv, del,
		strings.Join(src, ", "), target, rev, del, tbl,
		br, ws, rv, wsHead,
		tbl, br, ws, rv, wsHead, rv, rv, strings.Join(pkEq, " AND ")))
	if err != nil {
		return 0, err
	}
	n := int64(r.AffectedRows)
	if n > 0 && t.HasSuperseded {
		var on []string
		for _, p := range t.PK {
			on = append(on, fmt.Sprintf("`_bm_n`.%s = `_bm_o`.%s", qi(p), qi(p)))
		}
		sc := qi(catalog.ColSuperseded)
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s AS `_bm_o` JOIN %s AS `_bm_n` ON `_bm_n`.%s = %d AND `_bm_n`.%s = %d AND %s "+
			"SET `_bm_o`.%s = %d WHERE `_bm_o`.%s = %d AND `_bm_o`.%s < %d AND `_bm_o`.%s = 0",
			tbl, tbl, br, target, rv, rev, strings.Join(on, " AND "),
			sc, rev, br, target, rv, rev, sc)); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// Cleanup deletes the workspaces of a terminal trace (both branches and all
// their rows) and records it. Safe to repeat.
func (c *Coordinator) Cleanup(conn *client.Conn, traceID string) error {
	t, err := c.Get(conn, traceID)
	if err != nil || t == nil {
		return err
	}
	if t.State != Committed && t.State != Aborted {
		return fmt.Errorf("trace %s is %s, not terminal", traceID, t.State)
	}
	if err := c.Cat.Refresh(conn); err != nil {
		return err
	}
	for _, id := range []int64{t.LegacyWS, t.TargetWS} {
		r, err := conn.Execute(fmt.Sprintf("SELECT name, IFNULL(parent_id, 0) FROM %s WHERE id = %d", c.Cat.T(catalog.BranchesTable), id))
		if err != nil {
			return err
		}
		if r.RowNumber() == 0 {
			continue
		}
		name, _ := r.GetString(0, 0)
		parent, _ := r.GetInt(0, 1)
		if err := hook("cleanup.before-delete"); err != nil {
			return err
		}
		if strings.HasPrefix(name, "#deleted-") {
			if err := c.Cat.FinishDeletedBranches(conn); err != nil {
				return err
			}
			continue
		}
		if _, err := c.Cat.DeleteBranch(conn, &catalog.Branch{ID: id, Name: name, ParentID: parent}); err != nil {
			return err
		}
	}
	_, err = conn.Execute(fmt.Sprintf("UPDATE %s SET cleaned_at = NOW(6) WHERE id = %d", c.Cat.T(TracesTable), t.PK))
	return err
}

// Recover finishes what crashed or abandoned work left: ACTIVE traces past
// their expiry are aborted, PREPARING traces prepared more than stale ago
// are published (the interrupted finalization continued), and terminal
// traces with workspaces left are cleaned. It returns the trace ids it
// changed.
func (c *Coordinator) Recover(conn *client.Conn, stale time.Duration) ([]string, error) {
	r, err := conn.Execute(fmt.Sprintf(`SELECT trace_id, state FROM %s WHERE
		(state = 'ACTIVE' AND (expires_at < NOW(6) OR EXISTS (SELECT 1 FROM %s a WHERE a.trace = %s.id
			AND (a.stopped = 0 OR a.created_at < NOW(6) - INTERVAL %d MICROSECOND))))
		OR (state = 'PREPARING' AND prepared_at < NOW(6) - INTERVAL %d MICROSECOND)
		OR (state IN ('COMMITTED', 'ABORTED') AND cleaned_at IS NULL)
		ORDER BY id`, c.Cat.T(TracesTable), c.Cat.T(AbortsTable), c.Cat.T(TracesTable), stale.Microseconds(), stale.Microseconds()))
	if err != nil {
		return nil, err
	}
	type item struct{ id, state string }
	var items []item
	for i := 0; i < r.RowNumber(); i++ {
		id, _ := r.GetString(i, 0)
		st, _ := r.GetString(i, 1)
		items = append(items, item{id, st})
	}
	var changed []string
	for _, it := range items {
		switch it.state {
		case Active:
			t, err := c.Get(conn, it.id)
			if err != nil {
				return changed, err
			}
			if t != nil && t.Expired {
				_, err = c.Abort(conn, it.id, "trace expired")
			} else {
				err = c.settle(conn, it.id)
			}
			if err != nil {
				return changed, err
			}
		case Preparing:
			if _, err := c.Publish(conn, it.id); err != nil {
				return changed, err
			}
		}
		t, err := c.Get(conn, it.id)
		if err != nil {
			return changed, err
		}
		if t != nil && (t.State == Committed || t.State == Aborted) {
			if err := c.Cleanup(conn, it.id); err != nil {
				return changed, err
			}
		}
		changed = append(changed, it.id)
	}
	return changed, nil
}

// ---------------------------------------------------------------------------
// Participant side (used by the proxy)

// Gate is a participant's hold on a trace: an open transaction on a
// dedicated connection holding the trace row's lock.
type Gate struct {
	conn  *client.Conn
	cat   *catalog.Catalog
	Trace *Trace
}

// GateError is a refusal to start a traced operation.
type GateError struct {
	Code uint16
	Msg  string
}

func (e *GateError) Error() string { return e.Msg }

// Acquire locks the trace for one local transaction of a participant and
// checks its capability token and state. lockWait bounds the wait (seconds).
//
// Before waiting for the lock it records a crash guard: a committed abort
// request (stopped = 1) that its own hold deletes (uncommitted, so the
// participant keeps the guard row locked while it lives). Release commits the
// deletion. If the participant dies at any point after the guard exists, the
// hold rolls back, the guard is back and unlocked, and the trace can no
// longer commit: the participant's client saw a failure and may have
// swallowed it.
func Acquire(conn *client.Conn, cat *catalog.Catalog, traceID, token, participant, role string, lockWait int) (*Gate, error) {
	if lockWait <= 0 {
		lockWait = 10
	}
	if _, err := conn.Execute(fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", lockWait)); err != nil {
		return nil, err
	}
	// Identify the trace (no lock).
	r, err := conn.Execute(fmt.Sprintf("SELECT %s FROM %s WHERE trace_id = %s", traceCols, cat.T(TracesTable), q(traceID)))
	if err != nil {
		return nil, err
	}
	t0 := scanTrace(r)
	if t0 == nil || t0.tokenSHA != TokenSHA(token) {
		return nil, &GateError{mysql.ER_ACCESS_DENIED_ERROR, "BranchMySQL: unknown trace or invalid trace token"}
	}
	c := &Coordinator{Cat: cat}
	switch t0.State {
	case Preparing:
		return nil, lateArrival(conn, c, traceID, participant)
	case Committed, Aborted:
		return nil, &GateError{ErrTraceInactive, fmt.Sprintf("BranchMySQL: trace %s is %s", traceID, t0.State)}
	}
	// The crash guard.
	if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (trace, reason, stopped) VALUES (%d, %s, 1)", cat.T(AbortsTable), t0.PK,
		q(truncate(participant+": stopped during a local transaction of the trace (crash or lost connection)")))); err != nil {
		return nil, err
	}
	r, err = conn.Execute("SELECT LAST_INSERT_ID()")
	if err != nil {
		return nil, err
	}
	guard, _ := r.GetInt(0, 0)
	if err := hook("acquire.after-guard"); err != nil {
		conn.Close()
		return nil, err
	}
	if _, err := conn.Execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
		return nil, err
	}
	if _, err := conn.Execute("BEGIN"); err != nil {
		return nil, err
	}
	if _, err := conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE id = %d", cat.T(AbortsTable), guard)); err != nil {
		rollback(conn)
		return nil, err
	}
	r, err = conn.Execute(fmt.Sprintf("SELECT %s FROM %s WHERE id = %d FOR UPDATE", traceCols, cat.T(TracesTable), t0.PK))
	if err != nil {
		rollback(conn)
		if isLockTimeout(err) {
			// Another local transaction of the trace (or finalization)
			// holds the lock too long: the trace cannot proceed safely.
			_, _ = c.RequestAbort(conn, traceID, fmt.Sprintf("participant %s timed out waiting for the trace lock", participant))
			return nil, &GateError{ErrTraceAborted, fmt.Sprintf("BranchMySQL: trace %s aborted: timed out waiting for the trace lock (another local transaction of the trace is open)", traceID)}
		}
		return nil, err
	}
	t := scanTrace(r)
	if err := hook("acquire.after-lock"); err != nil {
		conn.Close()
		return nil, err
	}
	switch t.State {
	case Preparing:
		rollback(conn)
		return nil, lateArrival(conn, c, traceID, participant)
	case Committed, Aborted:
		rollback(conn)
		_, _ = conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE id = %d", cat.T(AbortsTable), guard))
		return nil, &GateError{ErrTraceInactive, fmt.Sprintf("BranchMySQL: trace %s is %s", traceID, t.State)}
	}
	if t.AbortPending, err = pendingAbort(conn, cat, t.PK, false); err != nil {
		rollback(conn)
		return nil, err
	}
	g := &Gate{conn: conn, cat: cat, Trace: t}
	if t.AbortPending != "" || t.Expired {
		reason := t.AbortPending
		if reason == "" {
			reason = "trace expired"
		}
		_ = g.Abort(reason)
		return nil, &GateError{ErrTraceAborted, fmt.Sprintf("BranchMySQL: trace %s aborted: %s", traceID, reason)}
	}
	if _, err := conn.Execute(fmt.Sprintf(`INSERT INTO %s (trace, participant, role, ops) VALUES (%d, %s, %s, 1)
		ON DUPLICATE KEY UPDATE ops = ops + 1, last_op = NOW(6)`, cat.T(ParticipantsTable), t.PK, q(participant), q(role))); err != nil {
		rollback(conn)
		return nil, err
	}
	return g, nil
}

// lateArrival handles an operation that arrives while its trace is being
// finalized: it cannot be part of the trace, so the trace must not commit
// without it. If publication won the race, the trace is reported COMMITTED.
func lateArrival(conn *client.Conn, c *Coordinator, traceID, participant string) error {
	t, err := c.RequestAbort(conn, traceID, fmt.Sprintf("participant %s sent an operation while the trace was being finalized", participant))
	if err != nil {
		return err
	}
	if t != nil && t.State == Committed {
		return &GateError{ErrTraceInactive, fmt.Sprintf("BranchMySQL: trace %s is %s", traceID, t.State)}
	}
	return &GateError{ErrTraceAborted, fmt.Sprintf("BranchMySQL: trace %s aborted: an operation arrived during finalization", traceID)}
}

// Release ends the hold (the local transaction ended).
func (g *Gate) Release() error {
	_, err := g.conn.Execute("COMMIT")
	return err
}

// Abort aborts the trace durably while holding its lock, then releases it.
func (g *Gate) Abort(reason string) error {
	if err := setAborted(g.conn, g.cat, g.Trace.PK, reason); err != nil {
		rollback(g.conn)
		// Fall back to a request, which needs no lock.
		_, err2 := g.conn.Execute(fmt.Sprintf("INSERT INTO %s (trace, reason) VALUES (%d, %s)", g.cat.T(AbortsTable), g.Trace.PK, q(truncate(reason))))
		if err2 != nil {
			return err
		}
		return nil
	}
	_, err := g.conn.Execute("COMMIT")
	return err
}

// Check returns the reason of a pending abort request ("" if none), read
// under the hold. A participant calls it before acknowledging a commit, so
// that a local commit is not reported as successful in an aborted trace.
// (The acknowledgement stays provisional: only finalization's result is
// authoritative.)
func (g *Gate) Check() (string, error) {
	return pendingAbort(g.conn, g.cat, g.Trace.PK, true)
}

// PublishTable copies the latest committed version (<= wsHead) of every key
// of workspace ws into branch target at revision rev and marks the versions
// they replace. Used by distributed materialization (internal/dtrace).
func PublishTable(conn *client.Conn, cat *catalog.Catalog, t *catalog.Table, ws, wsHead, target, rev int64) (int64, error) {
	return publishTable(conn, cat, t, ws, wsHead, target, rev)
}
