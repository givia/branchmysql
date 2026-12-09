package dtrace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/trace"
)

// Local tables (in the catalog's metadata schema).
const (
	SubTable    = "_bm_dsub"
	SubAborts   = "_bm_dsub_aborts"
	MetaTable   = "_bm_dmeta"
	WorkspaceID = "~d" // workspace branch names: ~d<sub id>
)

// Participant is one database's side of the protocol. It lives in each
// proxy of the database (several proxies of one database share its state,
// which is all in MySQL).
type Participant struct {
	Name  string // the database's name in the cluster
	Cat   *catalog.Catalog
	Coord CoordAPI
	// LockWait bounds waits for a sub-trace's lock (seconds).
	LockWait int
	// DecisionTimeout bounds a decision lookup by a reader or writer.
	DecisionTimeout time.Duration
	Logf            func(format string, args ...any)
	// Hook, if set, is called at the same points as the package's Hooks.
	Hook func(point string) error

	pool  *pool
	cache decisionCache

	mu        sync.Mutex
	clusterID string // the store this database is bound to
	maxG      int64  // largest g applied here
}

// NewParticipant bootstraps the local tables on the database behind the
// proxy (addr, user, pass; the catalog's database) and loads its binding.
func NewParticipant(name string, cat *catalog.Catalog, addr, user, pass string, coord CoordAPI) (*Participant, error) {
	p := &Participant{Name: name, Cat: cat, Coord: coord, LockWait: 10, DecisionTimeout: 5 * time.Second,
		pool: newPool(addr, user, pass, cat.DB)}
	p.cache.m = map[string]*Decision{}
	err := p.pool.with(func(conn *client.Conn) error {
		for _, s := range []string{
			`CREATE TABLE IF NOT EXISTS ` + cat.T(SubTable) + ` (
				id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
				gid CHAR(32) NOT NULL,
				token_sha CHAR(64) NOT NULL,
				target_branch BIGINT NOT NULL,
				ws_branch BIGINT NOT NULL DEFAULT 0,
				fork_rev BIGINT NOT NULL DEFAULT 0,
				snap BIGINT NOT NULL DEFAULT 0,
				state ENUM('ACTIVE','PREPARED','COMMITTED','ABORTED') NOT NULL,
				reserved_rev BIGINT NOT NULL DEFAULT 0,
				ws_head BIGINT NOT NULL DEFAULT 0,
				gseq BIGINT NOT NULL DEFAULT 0,
				published_rows BIGINT NULL,
				reason VARCHAR(2000) NULL,
				created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
				prepared_at TIMESTAMP(6) NULL,
				resolved_at TIMESTAMP(6) NULL,
				cleaned_at TIMESTAMP(6) NULL,
				UNIQUE KEY gid_uq (gid),
				KEY target_rev (target_branch, reserved_rev),
				KEY target_state (target_branch, state, gseq),
				KEY state_idx (state)
			) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS ` + cat.T(SubAborts) + ` (
				id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
				sub BIGINT NOT NULL,
				reason VARCHAR(2000) NOT NULL,
				stopped TINYINT NOT NULL DEFAULT 0,
				created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
				KEY sub_idx (sub)
			) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS ` + cat.T(MetaTable) + ` (
				id TINYINT NOT NULL PRIMARY KEY,
				cluster_id CHAR(32) NULL,
				max_g BIGINT NOT NULL DEFAULT 0
			) ENGINE=InnoDB`,
			`INSERT IGNORE INTO ` + cat.T(MetaTable) + ` (id) VALUES (1)`,
		} {
			if _, err := conn.Execute(s); err != nil {
				return fmt.Errorf("participant bootstrap: %w", err)
			}
		}
		return p.loadMeta(conn)
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

// Close releases the participant's connections.
func (p *Participant) Close() { p.pool.close() }

func (p *Participant) logf(format string, args ...any) {
	if p.Logf != nil {
		p.Logf("[%s] "+format, append([]any{p.Name}, args...)...)
	}
}

func (p *Participant) loadMeta(conn *client.Conn) error {
	r, err := conn.Execute("SELECT IFNULL(cluster_id, ''), max_g FROM " + p.Cat.T(MetaTable) + " WHERE id = 1")
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.clusterID, p.maxG = str(r, 0, 0), num(r, 0, 1)
	p.mu.Unlock()
	return nil
}

// ---------------------------------------------------------------------------
// Decisions

// decisionCache holds decisions read from K. Decided entries never change.
// An undecided entry read at watermark W answers only for snapshots S <= W
// (a trace undecided at W gets g > W if it ever commits); it is never used
// for latest reads.
type decisionCache struct {
	mu sync.Mutex
	m  map[string]*Decision
}

func (c *decisionCache) get(gid string, s int64) *Decision {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.m[gid]
	if d == nil {
		return nil
	}
	if d.Decided() || (s >= 0 && s <= d.W) {
		return d
	}
	return nil
}

func (c *decisionCache) put(d *Decision) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.m) > 100000 {
		c.m = map[string]*Decision{}
	}
	if old := c.m[d.GID]; old != nil && old.Decided() {
		return
	}
	c.m[d.GID] = d
}

// Forget empties the decision cache (tests: a restarted proxy).
func (p *Participant) Forget() {
	p.cache.mu.Lock()
	p.cache.m = map[string]*Decision{}
	p.cache.mu.Unlock()
}

// decision returns gid's decision as the authoritative store K says, for a
// read at snapshot s (-1: latest). It verifies the store's identity and that
// it has not gone back in time. Any doubt is an error: callers fail closed.
func (p *Participant) decision(ctx context.Context, gid string, s int64) (*Decision, error) {
	if d := p.cache.get(gid, s); d != nil {
		return d, nil
	}
	if p.Coord == nil {
		return nil, fmt.Errorf("no coordinator configured: %w", ErrUnavailable)
	}
	t := p.DecisionTimeout
	if t <= 0 {
		t = 5 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, t)
	defer cancel()
	d, err := p.Coord.Decision(cctx, gid)
	if err != nil {
		return nil, fmt.Errorf("decision of trace %s: %w", gid, errors.Join(ErrUnavailable, err))
	}
	if err := p.checkStore(d.ClusterID, d.W); err != nil {
		return nil, err
	}
	if d.State == "" {
		return nil, fmt.Errorf("the coordinator store does not know trace %s (store replaced or restored?)", gid)
	}
	p.cache.put(d)
	return d, nil
}

// checkStore is the store fencing check (DIST_PROTOCOL.md §4.5).
func (p *Participant) checkStore(clusterID string, w int64) error {
	p.mu.Lock()
	bound, maxG := p.clusterID, p.maxG
	p.mu.Unlock()
	if bound == "" {
		err := p.pool.with(func(conn *client.Conn) error {
			if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET cluster_id = %s WHERE id = 1 AND cluster_id IS NULL", p.Cat.T(MetaTable), q(clusterID))); err != nil {
				return err
			}
			return p.loadMeta(conn)
		})
		if err != nil {
			return err
		}
		p.mu.Lock()
		bound, maxG = p.clusterID, p.maxG
		p.mu.Unlock()
	}
	if clusterID != bound {
		return fmt.Errorf("coordinator store %s is not the store database %s is bound to (%s): refusing its decisions", clusterID, p.Name, bound)
	}
	if w < maxG {
		return fmt.Errorf("coordinator store went back in time (watermark %d < %d already applied on %s): refusing its decisions", w, maxG, p.Name)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Sub-traces

type sub struct {
	pk, target, ws, fork, snap, reserved, wsHead, g int64
	gid, tokenSHA, state, reason                    string
}

const subCols = `id, gid, token_sha, target_branch, ws_branch, fork_rev, snap, state, reserved_rev, ws_head, gseq, IFNULL(reason, '')`

func scanSub(r *mysql.Result, i int) *sub {
	return &sub{pk: num(r, i, 0), gid: str(r, i, 1), tokenSHA: str(r, i, 2), target: num(r, i, 3), ws: num(r, i, 4), fork: num(r, i, 5),
		snap: num(r, i, 6), state: str(r, i, 7), reserved: num(r, i, 8), wsHead: num(r, i, 9), g: num(r, i, 10), reason: str(r, i, 11)}
}

func (p *Participant) getSub(conn *client.Conn, gid string, lock bool) (*sub, error) {
	s := fmt.Sprintf("SELECT %s FROM %s WHERE gid = %s", subCols, p.Cat.T(SubTable), q(gid))
	if lock {
		s += " FOR UPDATE"
	}
	r, err := conn.Execute(s)
	if err != nil || r.RowNumber() == 0 {
		return nil, err
	}
	return scanSub(r, 0), nil
}

// SubInfo describes a local sub-trace (for the proxy and tests).
type SubInfo struct {
	PK, Target, WS, Fork, Reserved, WSHead, G int64
	State, Reason                             string
}

func (s *sub) info() *SubInfo {
	return &SubInfo{PK: s.pk, Target: s.target, WS: s.ws, Fork: s.fork, Reserved: s.reserved, WSHead: s.wsHead, G: s.g, State: s.state, Reason: s.reason}
}

// Sub returns the local sub-trace of gid (nil if none).
func (p *Participant) Sub(gid string) (*SubInfo, error) {
	var out *SubInfo
	err := p.pool.with(func(conn *client.Conn) error {
		s, err := p.getSub(conn, gid, false)
		if s != nil {
			out = s.info()
		}
		return err
	})
	return out, err
}

// Open makes sure the local sub-trace of gid exists, creating it (and its
// workspace) if needed. The caller must have enlisted this database with
// the coordinator first (info is the coordinator's answer).
func (p *Participant) Open(ctx context.Context, gid, token string, info *EnlistInfo) (*SubInfo, error) {
	if err := p.checkStore(info.ClusterID, info.W); err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 3; attempt++ {
		var out *SubInfo
		retry := false
		err := p.pool.with(func(conn *client.Conn) error {
			s, err := p.getSub(conn, gid, false)
			if err != nil {
				return err
			}
			if s != nil {
				if s.tokenSHA != TokenSHA(token) && s.tokenSHA != "" {
					return refuse(mysql.ER_ACCESS_DENIED_ERROR, "unknown trace or invalid trace token")
				}
				out = s.info()
				return nil
			}
			if err := p.Cat.Refresh(conn); err != nil {
				return err
			}
			b, _ := p.Cat.Branch(conn, info.Target)
			if b == nil || b.ParentID == 0 || strings.HasPrefix(b.Name, "~") || strings.HasPrefix(b.Name, "#") {
				return refuse(mysql.ER_BAD_DB_ERROR, "unknown target branch '%s' on database %s", info.Target, p.Name)
			}
			// A reservation whose decision is known is resolved first, so
			// that the fork includes every trace committed before.
			if err := p.resolveBranch(ctx, conn, b.ID); err != nil {
				return err
			}
			if err := begin(conn, "READ COMMITTED"); err != nil {
				return err
			}
			fail := func(err error) error { rollback(conn); return err }
			r, err := conn.Execute(fmt.Sprintf("SELECT head_revision, dist_pending FROM %s WHERE id = %d FOR SHARE", p.Cat.T(catalog.BranchesTable), b.ID))
			if err != nil {
				return fail(err)
			}
			head, pending := num(r, 0, 0), num(r, 0, 1)
			// Doomed: a trace that committed after this one started already
			// changed the target here. Forking after it would mix states;
			// forking before it could never commit.
			r, err = conn.Execute(fmt.Sprintf("SELECT gid FROM %s WHERE target_branch = %d AND state = 'COMMITTED' AND gseq > %d LIMIT 1",
				p.Cat.T(SubTable), b.ID, info.S0))
			if err != nil {
				return fail(err)
			}
			if r.RowNumber() > 0 {
				rollback(conn)
				return refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: trace %s committed on %s@%s after this trace started (first committer wins)", gid, str(r, 0, 0), info.Target, p.Name)
			}
			fork := head
			if pending != 0 {
				fork = pending - 1 // below an undecided reservation
			}
			if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (gid, token_sha, target_branch, fork_rev, snap, state) VALUES (%s, %s, %d, %d, %d, 'ACTIVE')",
				p.Cat.T(SubTable), q(gid), q(info.TokenSHA), b.ID, fork, info.S0)); err != nil {
				rollback(conn)
				var me *mysql.MyError
				if errors.As(err, &me) && me.Code == mysql.ER_DUP_ENTRY {
					retry = true
					return nil
				}
				return err
			}
			r, err = conn.Execute("SELECT LAST_INSERT_ID()")
			if err != nil {
				return fail(err)
			}
			pk := num(r, 0, 0)
			if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (name, parent_id, fork_revision) VALUES (%s, %d, %d)",
				p.Cat.T(catalog.BranchesTable), q(fmt.Sprintf("%s%d", WorkspaceID, pk)), b.ID, fork)); err != nil {
				return fail(err)
			}
			if r, err = conn.Execute("SELECT LAST_INSERT_ID()"); err != nil {
				return fail(err)
			}
			ws := num(r, 0, 0)
			if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET ws_branch = %d WHERE id = %d", p.Cat.T(SubTable), ws, pk)); err != nil {
				return fail(err)
			}
			if err := p.hook("part.open.before-commit"); err != nil {
				return err
			}
			if _, err := conn.Execute("COMMIT"); err != nil {
				return err
			}
			out = &SubInfo{PK: pk, Target: b.ID, WS: ws, Fork: fork, State: SubActive}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if !retry {
			return out, nil
		}
	}
	return nil, fmt.Errorf("could not open sub-trace %s", gid)
}

// ---------------------------------------------------------------------------
// The gate (one local transaction of the trace at a time on this database;
// crash guards). Same mechanism as the single-server trace gate
// (docs/TRACE_ARCHITECTURE.md §5), on the local sub-trace row.

// Gate is a participant session's hold on a local sub-trace.
type Gate struct {
	conn *client.Conn
	p    *Participant
	Sub  *SubInfo
	gid  string
}

// GuardGrace is how long an unlocked crash guard may be young.
var GuardGrace = 50 * time.Millisecond

func (p *Participant) pendingAbort(conn *client.Conn, pk int64, lockRequests bool) (string, error) {
	s := fmt.Sprintf("SELECT reason FROM %s WHERE sub = %d AND stopped = 0 ORDER BY id", p.Cat.T(SubAborts), pk)
	if lockRequests {
		s += " FOR SHARE"
	}
	r, err := conn.Execute(s)
	if err != nil {
		return "", err
	}
	if r.RowNumber() > 0 {
		return str(r, 0, 0), nil
	}
	qs := fmt.Sprintf("SELECT reason FROM %s WHERE sub = %d AND stopped = 1 ORDER BY id LIMIT 1 FOR SHARE SKIP LOCKED", p.Cat.T(SubAborts), pk)
	var reason string
	for i := 0; i < 2; i++ {
		r, err := conn.Execute(qs)
		if err != nil {
			return "", err
		}
		if r.RowNumber() == 0 {
			return "", nil
		}
		reason = str(r, 0, 0)
		if i == 0 {
			time.Sleep(GuardGrace)
		}
	}
	return reason, nil
}

// Acquire takes the local sub-trace's lock for one local transaction, with a
// crash guard recorded before waiting. conn is the session's dedicated gate
// connection. A refusal is an *Error; late is true when the trace was
// already being finalized here (the caller must then request a global
// abort: the trace must not commit without this operation).
func (p *Participant) Acquire(conn *client.Conn, gid, token, participant string, lockWait int) (g *Gate, late bool, err error) {
	if lockWait <= 0 {
		lockWait = 10
	}
	if _, err := conn.Execute(fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", lockWait)); err != nil {
		return nil, false, err
	}
	s0, err := p.getSub(conn, gid, false)
	if err != nil {
		return nil, false, err
	}
	if s0 == nil || s0.tokenSHA != TokenSHA(token) {
		return nil, false, refuse(mysql.ER_ACCESS_DENIED_ERROR, "unknown trace or invalid trace token")
	}
	switch s0.state {
	case SubPrepared:
		return nil, true, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: an operation arrived on database %s during finalization", gid, p.Name)
	case SubCommitted, SubAborted:
		return nil, s0.state == SubAborted, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s is %s on database %s", gid, s0.state, p.Name)
	}
	if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (sub, reason, stopped) VALUES (%d, %s, 1)", p.Cat.T(SubAborts), s0.pk,
		q(truncate(participant+": stopped during a local transaction of the trace (crash or lost connection)")))); err != nil {
		return nil, false, err
	}
	r, err := conn.Execute("SELECT LAST_INSERT_ID()")
	if err != nil {
		return nil, false, err
	}
	guard := num(r, 0, 0)
	if err := p.hook("part.acquire.after-guard"); err != nil {
		conn.Close()
		return nil, false, err
	}
	if err := begin(conn, "READ COMMITTED"); err != nil {
		return nil, false, err
	}
	if _, err := conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE id = %d", p.Cat.T(SubAborts), guard)); err != nil {
		rollback(conn)
		return nil, false, err
	}
	s, err := p.getSub(conn, gid, true)
	if err != nil {
		rollback(conn)
		if isLockTimeout(err) {
			_, _ = conn.Execute(fmt.Sprintf("INSERT INTO %s (sub, reason) VALUES (%d, %s)", p.Cat.T(SubAborts), s0.pk,
				q(participant+" timed out waiting for the trace lock")))
			return nil, true, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: timed out waiting for the trace lock on database %s (another local transaction of the trace is open)", gid, p.Name)
		}
		return nil, false, err
	}
	if err := p.hook("part.acquire.after-lock"); err != nil {
		conn.Close()
		return nil, false, err
	}
	g = &Gate{conn: conn, p: p, Sub: s.info(), gid: gid}
	switch s.state {
	case SubPrepared:
		rollback(conn)
		return nil, true, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: an operation arrived on database %s during finalization", gid, p.Name)
	case SubCommitted, SubAborted:
		rollback(conn)
		_, _ = conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE id = %d", p.Cat.T(SubAborts), guard))
		return nil, s.state == SubAborted, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s is %s on database %s", gid, s.state, p.Name)
	}
	reason, err := p.pendingAbort(conn, s.pk, false)
	if err != nil {
		rollback(conn)
		return nil, false, err
	}
	if reason != "" {
		_ = g.Abort(reason)
		return nil, true, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: %s", gid, reason)
	}
	// The sub-trace is ACTIVE here, but the trace may have been frozen or
	// decided while that has not reached this database (a lost abort or
	// prepare message): a statement after the freeze is refused and votes
	// NO. The freeze takes the trace's lock in K and prepare takes this
	// sub-trace's lock, so a trace still ACTIVE now is prepared only after
	// this local transaction ends.
	d, err := p.decision(context.Background(), gid, -1)
	if err != nil {
		rollback(conn)
		_, _ = conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE id = %d", p.Cat.T(SubAborts), guard))
		return nil, false, refuse(mysql.ER_LOCK_WAIT_TIMEOUT, "trace %s: its state cannot be determined (%v); retry", gid, err)
	}
	if d.State != Active {
		reason = fmt.Sprintf("an operation arrived on database %s while the trace was %s", p.Name, d.State)
		_ = g.Abort(reason)
		return nil, true, refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: %s", gid, reason)
	}
	return g, false, nil
}

// Release ends the hold.
func (g *Gate) Release() error {
	_, err := g.conn.Execute("COMMIT")
	return err
}

// Abort makes the local sub-trace ABORTED (it will vote NO) under the hold,
// then releases it.
func (g *Gate) Abort(reason string) error {
	if _, err := g.conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'ABORTED', reason = IFNULL(reason, %s), resolved_at = NOW(6) WHERE id = %d AND state = 'ACTIVE'",
		g.p.Cat.T(SubTable), q(truncate(reason)), g.Sub.PK)); err != nil {
		rollback(g.conn)
		_, err2 := g.conn.Execute(fmt.Sprintf("INSERT INTO %s (sub, reason) VALUES (%d, %s)", g.p.Cat.T(SubAborts), g.Sub.PK, q(truncate(reason))))
		if err2 != nil {
			return err
		}
		return nil
	}
	_, err := g.conn.Execute("COMMIT")
	return err
}

// Check returns a pending local abort reason ("" if none), read under the
// hold, before a local commit is acknowledged.
func (g *Gate) Check() (string, error) {
	return g.p.pendingAbort(g.conn, g.Sub.PK, true)
}

// GID is the gate's trace id.
func (g *Gate) GID() string { return g.gid }

// RequestLocalAbort files a local abort request without the lock.
func (p *Participant) RequestLocalAbort(gid, reason string) error {
	return p.pool.with(func(conn *client.Conn) error {
		_, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (sub, reason) SELECT id, %s FROM %s WHERE gid = %s",
			p.Cat.T(SubAborts), q(truncate(reason)), p.Cat.T(SubTable), q(gid)))
		return err
	})
}

// ---------------------------------------------------------------------------
// Prepare, resolve, cleanup

func (p *Participant) lockWait(conn *client.Conn) error {
	w := p.LockWait
	if w <= 0 {
		w = 10
	}
	_, err := conn.Execute(fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", w))
	return err
}

// Prepare votes on gid. YES means: the workspace is frozen, the target's
// next revision on this database is durably reserved for the trace, and
// only the global decision can change that. Idempotent.
func (p *Participant) Prepare(ctx context.Context, gid string) (string, error) {
	var vote string
	err := p.pool.with(func(conn *client.Conn) error {
		s0, err := p.getSub(conn, gid, false)
		if err != nil {
			return err
		}
		if s0 != nil && s0.state == SubActive {
			// Another trace's reservation with a known decision: resolve it
			// first so that it does not make this trace vote NO.
			if err := p.resolveBranch(ctx, conn, s0.target); err != nil && !IsUnavailable(err) {
				return err
			}
		}
		if err := p.lockWait(conn); err != nil {
			return err
		}
		if err := begin(conn, "REPEATABLE READ"); err != nil {
			return err
		}
		fail := func(err error) error { rollback(conn); return err }
		s, err := p.getSub(conn, gid, true)
		if err != nil {
			rollback(conn)
			if isLockTimeout(err) {
				// A local transaction of the trace is still open here: the
				// trace cannot be prepared consistently.
				_ = p.RequestLocalAbort(gid, "finalization timed out waiting for a local transaction on "+p.Name)
				vote = VoteNo
				return nil
			}
			return err
		}
		if s == nil {
			// Enlisted, but the operation never opened the sub-trace (it is
			// still in flight or its proxy died). Record the abort so that
			// the late operation is refused, and vote NO.
			if _, err := conn.Execute(fmt.Sprintf("INSERT IGNORE INTO %s (gid, token_sha, target_branch, state, reason) VALUES (%s, '', 0, 'ABORTED', 'enlisted operation never reached the database')",
				p.Cat.T(SubTable), q(gid))); err != nil {
				return fail(err)
			}
			vote = VoteNo
			_, err := conn.Execute("COMMIT")
			return err
		}
		switch s.state {
		case SubPrepared, SubCommitted:
			rollback(conn)
			vote = VoteYes
			return nil
		case SubAborted:
			rollback(conn)
			vote = VoteNo
			return nil
		}
		no := func(reason string) error {
			if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'ABORTED', reason = IFNULL(reason, %s), resolved_at = NOW(6) WHERE id = %d AND state = 'ACTIVE'",
				p.Cat.T(SubTable), q(truncate(reason)), s.pk)); err != nil {
				return fail(err)
			}
			vote = VoteNo
			_, err := conn.Execute("COMMIT")
			return err
		}
		reason, err := p.pendingAbort(conn, s.pk, true)
		if err != nil {
			return fail(err)
		}
		if reason != "" {
			return no(reason)
		}
		r, err := conn.Execute(fmt.Sprintf("SELECT head_revision, dist_pending FROM %s WHERE id = %d FOR UPDATE", p.Cat.T(catalog.BranchesTable), s.target))
		if err != nil {
			return fail(err)
		}
		if r.RowNumber() == 0 {
			return no("target branch deleted")
		}
		head, pending := num(r, 0, 0), num(r, 0, 1)
		// First committer wins: every revision of the target above the fork
		// must be a hole (an aborted reservation).
		r, err = conn.Execute(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE target_branch = %d AND state = 'ABORTED' AND reserved_rev > %d AND reserved_rev <= %d",
			p.Cat.T(SubTable), s.target, s.fork, head))
		if err != nil {
			return fail(err)
		}
		if pending != 0 || head-s.fork != num(r, 0, 0) {
			return no(fmt.Sprintf("target branch changed on database %s since the trace's first operation there (first committer wins)", p.Name))
		}
		r, err = conn.Execute(fmt.Sprintf("SELECT head_revision FROM %s WHERE id = %d", p.Cat.T(catalog.BranchesTable), s.ws))
		if err != nil {
			return fail(err)
		}
		if r.RowNumber() == 0 {
			return no("workspace missing")
		}
		wsHead := num(r, 0, 0)
		rev := head + 1
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET head_revision = %d, dist_pending = %d, dist_epoch = dist_epoch + 1 WHERE id = %d",
			p.Cat.T(catalog.BranchesTable), rev, rev, s.target)); err != nil {
			return fail(err)
		}
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'PREPARED', reserved_rev = %d, ws_head = %d, prepared_at = NOW(6) WHERE id = %d AND state = 'ACTIVE'",
			p.Cat.T(SubTable), rev, wsHead, s.pk)); err != nil {
			return fail(err)
		}
		if err := p.hook("part.prepare.before-commit"); err != nil {
			return err
		}
		if _, err := conn.Execute("COMMIT"); err != nil {
			return err
		}
		vote = VoteYes
		return p.hook("part.prepare.after-commit")
	})
	return vote, err
}

// Resolve reads gid's decision from K and applies it here. It returns the
// local state afterwards (ACTIVE or PREPARED if still undecided).
func (p *Participant) Resolve(ctx context.Context, gid string) (string, error) {
	var st string
	err := p.pool.with(func(conn *client.Conn) error {
		var err error
		st, err = p.resolve(ctx, conn, gid)
		return err
	})
	return st, err
}

func (p *Participant) resolve(ctx context.Context, conn *client.Conn, gid string) (string, error) {
	s, err := p.getSub(conn, gid, false)
	if err != nil {
		return "", err
	}
	if s != nil && (s.state == SubCommitted || s.state == SubAborted) {
		return s.state, nil
	}
	d, err := p.decision(ctx, gid, -1)
	if err != nil {
		return "", err
	}
	if !d.Decided() {
		if s == nil {
			return "", nil
		}
		return s.state, nil
	}
	if s == nil {
		if d.State == Committed {
			return "", fmt.Errorf("protocol violation: trace %s COMMITTED without a sub-trace on %s", gid, p.Name)
		}
		_, err := conn.Execute(fmt.Sprintf("INSERT IGNORE INTO %s (gid, token_sha, target_branch, state, reason) VALUES (%s, '', 0, 'ABORTED', %s)",
			p.Cat.T(SubTable), q(gid), q(truncate("global abort: "+d.Reason))))
		return SubAborted, err
	}
	return p.apply(conn, gid, d)
}

// apply applies a decision read from K, in one local transaction.
func (p *Participant) apply(conn *client.Conn, gid string, d *Decision) (string, error) {
	if err := p.lockWait(conn); err != nil {
		return "", err
	}
	if err := p.Cat.Refresh(conn); err != nil {
		return "", err
	}
	if err := begin(conn, "READ COMMITTED"); err != nil {
		return "", err
	}
	fail := func(err error) (string, error) { rollback(conn); return "", err }
	s, err := p.getSub(conn, gid, true)
	if err != nil {
		return fail(err)
	}
	if s.state == SubCommitted || s.state == SubAborted {
		rollback(conn)
		return s.state, nil
	}
	bt := p.Cat.T(catalog.BranchesTable)
	if d.State == Committed {
		if s.state != SubPrepared {
			return fail(fmt.Errorf("protocol violation: trace %s COMMITTED but its sub-trace on %s is %s", gid, p.Name, s.state))
		}
		r, err := conn.Execute(fmt.Sprintf("SELECT dist_pending FROM %s WHERE id = %d FOR UPDATE", bt, s.target))
		if err != nil {
			return fail(err)
		}
		if r.RowNumber() == 0 || num(r, 0, 0) != s.reserved {
			return fail(fmt.Errorf("protocol violation: reservation %d of trace %s on %s is gone", s.reserved, gid, p.Name))
		}
		var rows int64
		for i, name := range p.Cat.TableNames() {
			n, err := trace.PublishTable(conn, p.Cat, p.Cat.Table(name), s.ws, s.wsHead, s.target, s.reserved)
			if err != nil {
				return fail(err)
			}
			rows += n
			if i == 0 {
				if err := p.hook("part.apply.after-first-table"); err != nil {
					return "", err
				}
			}
		}
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET dist_pending = 0, dist_epoch = dist_epoch + 1 WHERE id = %d AND dist_pending = %d", bt, s.target, s.reserved)); err != nil {
			return fail(err)
		}
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'COMMITTED', gseq = %d, published_rows = %d, resolved_at = NOW(6) WHERE id = %d",
			p.Cat.T(SubTable), d.G, rows, s.pk)); err != nil {
			return fail(err)
		}
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET max_g = GREATEST(max_g, %d) WHERE id = 1", p.Cat.T(MetaTable), d.G)); err != nil {
			return fail(err)
		}
	} else {
		if s.state == SubPrepared {
			if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET dist_pending = 0, dist_epoch = dist_epoch + 1 WHERE id = %d AND dist_pending = %d", bt, s.target, s.reserved)); err != nil {
				return fail(err)
			}
		}
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET state = 'ABORTED', reason = IFNULL(reason, %s), resolved_at = NOW(6) WHERE id = %d",
			p.Cat.T(SubTable), q(truncate("global abort: "+d.Reason)), s.pk)); err != nil {
			return fail(err)
		}
	}
	if err := p.hook("part.apply.before-commit"); err != nil {
		return "", err
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return "", err
	}
	if d.State == Committed {
		p.mu.Lock()
		if d.G > p.maxG {
			p.maxG = d.G
		}
		p.mu.Unlock()
		p.logf("trace %s materialized at revision %d (g=%d)", gid, s.reserved, d.G)
		return SubCommitted, p.hook("part.apply.after-commit")
	}
	return SubAborted, nil
}

// resolveBranch resolves branch b's pending reservation if its decision is
// known. It returns an error only if the decision cannot be read.
func (p *Participant) resolveBranch(ctx context.Context, conn *client.Conn, b int64) error {
	r, err := conn.Execute(fmt.Sprintf("SELECT IFNULL(d.gid, '') FROM %s b LEFT JOIN %s d ON d.target_branch = b.id AND d.reserved_rev = b.dist_pending WHERE b.id = %d AND b.dist_pending <> 0",
		p.Cat.T(catalog.BranchesTable), p.Cat.T(SubTable), b))
	if err != nil || r.RowNumber() == 0 {
		return err
	}
	gid := str(r, 0, 0)
	if gid == "" {
		return fmt.Errorf("pending reservation of branch %d has no sub-trace", b)
	}
	_, err = p.resolve(ctx, conn, gid)
	return err
}

// ResolveBranch is resolveBranch on a pooled connection (writers use it).
func (p *Participant) ResolveBranch(ctx context.Context, b int64) error {
	return p.pool.with(func(conn *client.Conn) error { return p.resolveBranch(ctx, conn, b) })
}

// Cleanup deletes the workspace of a resolved sub-trace. It refuses an
// unresolved one: a committed but not yet materialized trace is read
// through its workspace.
func (p *Participant) Cleanup(ctx context.Context, gid string) error {
	return p.pool.with(func(conn *client.Conn) error {
		s, err := p.getSub(conn, gid, false)
		if err != nil || s == nil {
			return err
		}
		if s.state != SubCommitted && s.state != SubAborted {
			return fmt.Errorf("sub-trace %s on %s is %s: not resolved, its workspace must stay", gid, p.Name, s.state)
		}
		if s.ws != 0 {
			if err := p.Cat.Refresh(conn); err != nil {
				return err
			}
			r, err := conn.Execute(fmt.Sprintf("SELECT name, IFNULL(parent_id, 0) FROM %s WHERE id = %d", p.Cat.T(catalog.BranchesTable), s.ws))
			if err != nil {
				return err
			}
			if r.RowNumber() > 0 {
				name := str(r, 0, 0)
				if err := p.hook("part.cleanup.before-delete"); err != nil {
					return err
				}
				if strings.HasPrefix(name, "#deleted-") {
					if err := p.Cat.FinishDeletedBranches(conn); err != nil {
						return err
					}
				} else if _, err := p.Cat.DeleteBranch(conn, &catalog.Branch{ID: s.ws, Name: name, ParentID: num(r, 0, 1)}); err != nil {
					return err
				}
			}
		}
		_, err = conn.Execute(fmt.Sprintf("UPDATE %s SET cleaned_at = NOW(6) WHERE id = %d AND cleaned_at IS NULL", p.Cat.T(SubTable), s.pk))
		return err
	})
}

// ResolveAll is the participant's recovery: it resolves every PREPARED
// sub-trace and every ACTIVE one whose trace is decided, and cleans up
// resolved ones. Errors (an unreachable coordinator) are left for next time.
func (p *Participant) ResolveAll(ctx context.Context) (int, error) {
	var gids []string
	var clean []string
	err := p.pool.with(func(conn *client.Conn) error {
		r, err := conn.Execute(fmt.Sprintf("SELECT gid, state FROM %s WHERE state IN ('ACTIVE','PREPARED') OR cleaned_at IS NULL ORDER BY id", p.Cat.T(SubTable)))
		if err != nil {
			return err
		}
		for i := 0; i < r.RowNumber(); i++ {
			if st := str(r, i, 1); st == SubActive || st == SubPrepared {
				gids = append(gids, str(r, i, 0))
			} else {
				clean = append(clean, str(r, i, 0))
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	n := 0
	var firstErr error
	for _, gid := range gids {
		st, err := p.Resolve(ctx, gid)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if st == SubCommitted || st == SubAborted {
			clean = append(clean, gid)
			n++
		}
	}
	for _, gid := range clean {
		if err := p.Cleanup(ctx, gid); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return n, firstErr
}

// ---------------------------------------------------------------------------
// Visibility

// View is how a reader must read a branch (DIST_PROTOCOL.md §4.4).
type View struct {
	Head    int64
	Bound   int64 // bound of the branch's own level (catalog.Unbounded: none)
	Overlay int64 // workspace read in front of the branch (0: none)
	OvHead  int64
	Pending int64
	GID     string // trace of the pending reservation
}

// View computes the visible state of branch b for a read at snapshot s (-1:
// latest), using conn (the reader's backend connection: in a REPEATABLE
// READ transaction this read is consistent with the reader's own). An
// error means the visibility cannot be determined: the read must fail.
func (p *Participant) View(ctx context.Context, conn *client.Conn, b int64, s int64) (*View, error) {
	after := "0"
	if s >= 0 {
		after = fmt.Sprintf("(SELECT IFNULL(MIN(reserved_rev), 0) FROM %s WHERE target_branch = b.id AND state = 'COMMITTED' AND gseq > %d)", p.Cat.T(SubTable), s)
	}
	r, err := conn.Execute(fmt.Sprintf(`SELECT b.head_revision, b.dist_pending, IFNULL(d.gid, ''), IFNULL(d.ws_branch, 0), IFNULL(d.ws_head, 0), %s
		FROM %s b LEFT JOIN %s d ON b.dist_pending <> 0 AND d.target_branch = b.id AND d.reserved_rev = b.dist_pending WHERE b.id = %d`,
		after, p.Cat.T(catalog.BranchesTable), p.Cat.T(SubTable), b))
	if err != nil {
		return nil, err
	}
	if r.RowNumber() == 0 {
		return nil, refuse(mysql.ER_BAD_DB_ERROR, "branch %d not found", b)
	}
	if err := p.hook("part.view.after-lookup"); err != nil {
		return nil, err
	}
	v := &View{Head: num(r, 0, 0), Pending: num(r, 0, 1), GID: str(r, 0, 2), Bound: catalog.Unbounded}
	if first := num(r, 0, 5); first > 0 {
		v.Bound = first - 1
	}
	if v.Pending == 0 {
		return v, nil
	}
	if v.GID == "" {
		return nil, fmt.Errorf("pending reservation %d of branch %d has no sub-trace", v.Pending, b)
	}
	d, err := p.decision(ctx, v.GID, s)
	if err != nil {
		return nil, refuse(mysql.ER_LOCK_WAIT_TIMEOUT, "visibility of branch %d on database %s cannot be determined (%v); retry", b, p.Name, err)
	}
	visible := d.State == Committed && (s < 0 || d.G <= s) && (v.Bound == catalog.Unbounded || v.Bound >= v.Pending)
	if visible {
		v.Overlay, v.OvHead = num(r, 0, 3), num(r, 0, 4)
		v.Bound = v.Pending
	} else if v.Bound == catalog.Unbounded || v.Bound > v.Pending-1 {
		v.Bound = v.Pending - 1
	}
	return v, nil
}

// WriteCheck is what an ordinary writer of branch b checks at its first
// write in a transaction: no pending reservation (a known decision is
// applied first). It returns the branch's epoch, which the commit must still
// find.
func (p *Participant) WriteCheck(ctx context.Context, conn *client.Conn, b int64, branch string) (int64, error) {
	for i := 0; i < 2; i++ {
		r, err := conn.Execute(fmt.Sprintf("SELECT dist_pending, dist_epoch FROM %s WHERE id = %d", p.Cat.T(catalog.BranchesTable), b))
		if err != nil {
			return 0, err
		}
		if r.RowNumber() == 0 {
			return 0, nil
		}
		if num(r, 0, 0) == 0 {
			return num(r, 0, 1), nil
		}
		if i == 0 {
			if err := p.ResolveBranch(ctx, b); err != nil {
				return 0, catalog.ErrPending(branch)
			}
		}
	}
	return 0, catalog.ErrPending(branch)
}

// CreateBranch creates branch name from parent on this database, forked at
// the parent's visible state at global snapshot s. Idempotent.
func (p *Participant) CreateBranch(ctx context.Context, name, parent string, s int64) error {
	return p.pool.with(func(conn *client.Conn) error {
		if err := p.Cat.Refresh(conn); err != nil {
			return err
		}
		pb, err := p.Cat.Branch(conn, parent)
		if err != nil {
			return err
		}
		if pb == nil {
			return refuse(mysql.ER_BAD_DB_ERROR, "unknown branch '%s' on database %s", parent, p.Name)
		}
		if b, _ := p.Cat.Branch(conn, name); b != nil {
			if b.ParentID != pb.ID {
				return refuse(mysql.ER_UNKNOWN_ERROR, "branch '%s' already exists on %s with another parent", name, p.Name)
			}
			return nil
		}
		if err := p.resolveBranch(ctx, conn, pb.ID); err != nil {
			return err
		}
		if err := begin(conn, "READ COMMITTED"); err != nil {
			return err
		}
		fail := func(err error) error { rollback(conn); return err }
		if _, err := conn.Execute(fmt.Sprintf("SELECT id FROM %s WHERE id = %d FOR SHARE", p.Cat.T(catalog.BranchesTable), pb.ID)); err != nil {
			return fail(err)
		}
		v, err := p.View(ctx, conn, pb.ID, s)
		if err != nil {
			return fail(err)
		}
		if v.Overlay != 0 {
			return fail(fmt.Errorf("branch '%s' on %s has a committed trace not yet materialized; retry", parent, p.Name))
		}
		fork := v.Head
		if v.Bound != catalog.Unbounded && v.Bound < fork {
			fork = v.Bound
		}
		if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (name, parent_id, fork_revision) VALUES (%s, %d, %d)",
			p.Cat.T(catalog.BranchesTable), q(name), pb.ID, fork)); err != nil {
			return fail(err)
		}
		if _, err := conn.Execute("COMMIT"); err != nil {
			return err
		}
		return p.Cat.Refresh(conn)
	})
}

func (p *Participant) hook(point string) error {
	if p.Hook != nil {
		if err := p.Hook(point); err != nil {
			return err
		}
	}
	return hook(point)
}
