package dtrace

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// Coordinator is the global coordinator over its store K (a MySQL database
// of its own). It keeps no state in memory that matters for correctness:
// every transition is a conditional transaction on K, so any number of
// coordinator processes may run, crash and restart.
type Coordinator struct {
	pool      *pool
	ClusterID string
	// LockWait bounds waits for a trace's row lock in K (seconds).
	LockWait int
	// PrepareAttempts: how often a prepare that got no answer is retried
	// before the coordinator gives up and aborts (default 3).
	PrepareAttempts int
	// CallTimeout bounds each call to a participant.
	CallTimeout time.Duration
	Logf        func(format string, args ...any)
	// Hook, if set, is called at the same points as the package's Hooks
	// (per instance, for parallel tests).
	Hook func(point string) error

	mu    sync.RWMutex
	parts map[string]PartAPI
}

// NewCoordinator connects to K (database db on addr), creating its tables.
func NewCoordinator(addr, user, pass, db string) (*Coordinator, error) {
	boot, err := client.Connect(addr, user, pass, "")
	if err != nil {
		return nil, err
	}
	defer boot.Close()
	if _, err := boot.Execute("CREATE DATABASE IF NOT EXISTS `" + db + "`"); err != nil {
		return nil, err
	}
	c := &Coordinator{pool: newPool(addr, user, pass, db), LockWait: 10, PrepareAttempts: 3, CallTimeout: 15 * time.Second, parts: map[string]PartAPI{}}
	err = c.pool.with(func(conn *client.Conn) error {
		for _, s := range []string{
			`CREATE TABLE IF NOT EXISTS dtraces (
				id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
				gid CHAR(32) NOT NULL,
				token_sha CHAR(64) NOT NULL,
				target VARCHAR(64) NOT NULL,
				snap BIGINT NOT NULL,
				state ENUM('ACTIVE','PREPARING','COMMITTED','ABORTED') NOT NULL,
				gseq BIGINT NULL,
				reason VARCHAR(2000) NULL,
				created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
				expires_at TIMESTAMP(6) NOT NULL,
				frozen_at TIMESTAMP(6) NULL,
				decided_at TIMESTAMP(6) NULL,
				cleaned_at TIMESTAMP(6) NULL,
				UNIQUE KEY gid_uq (gid),
				UNIQUE KEY gseq_uq (gseq),
				KEY state_idx (state)
			) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS dparts (
				trace BIGINT NOT NULL,
				db VARCHAR(64) NOT NULL,
				state ENUM('ENLISTED','PREPARED','REFUSED','APPLIED','CLEANED') NOT NULL,
				reason VARCHAR(2000) NULL,
				enlisted_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
				voted_at TIMESTAMP(6) NULL,
				applied_at TIMESTAMP(6) NULL,
				PRIMARY KEY (trace, db)
			) ENGINE=InnoDB`,
			// Abort requests need no lock. The decision reads them with a
			// locking read under REPEATABLE READ, which also locks the gap:
			// a concurrent request waits until the decision is committed.
			`CREATE TABLE IF NOT EXISTS daborts (
				id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
				trace BIGINT NOT NULL,
				reason VARCHAR(2000) NOT NULL,
				created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
				KEY trace_idx (trace)
			) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS dseq (id TINYINT NOT NULL PRIMARY KEY, w BIGINT NOT NULL) ENGINE=InnoDB`,
			`INSERT IGNORE INTO dseq VALUES (1, 0)`,
			`CREATE TABLE IF NOT EXISTS dmeta (id TINYINT NOT NULL PRIMARY KEY, cluster_id CHAR(32) NOT NULL) ENGINE=InnoDB`,
			`INSERT IGNORE INTO dmeta VALUES (1, '` + randomHex(16) + `')`,
			// Branches created through the coordinator (global forks).
			`CREATE TABLE IF NOT EXISTS dbranches (
				name VARCHAR(64) NOT NULL PRIMARY KEY,
				parent VARCHAR(64) NOT NULL,
				snap BIGINT NOT NULL,
				created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
			) ENGINE=InnoDB`,
		} {
			if _, err := conn.Execute(s); err != nil {
				return fmt.Errorf("coordinator bootstrap: %w", err)
			}
		}
		r, err := conn.Execute("SELECT cluster_id FROM dmeta WHERE id = 1")
		if err != nil {
			return err
		}
		c.ClusterID = str(r, 0, 0)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c, nil
}

// Close releases the store connections.
func (c *Coordinator) Close() { c.pool.close() }

// SetParticipant registers how to reach database db.
func (c *Coordinator) SetParticipant(db string, p PartAPI) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.parts[db] = p
}

func (c *Coordinator) part(db string) PartAPI {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.parts[db]
}

// Databases lists the registered participants.
func (c *Coordinator) Databases() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []string
	for k := range c.parts {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (c *Coordinator) logf(format string, args ...any) {
	if c.Logf != nil {
		c.Logf(format, args...)
	}
}

func (c *Coordinator) lockWait(conn *client.Conn) error {
	w := c.LockWait
	if w <= 0 {
		w = 10
	}
	_, err := conn.Execute(fmt.Sprintf("SET SESSION innodb_lock_wait_timeout = %d", w))
	return err
}

// Created is a new trace.
type Created struct {
	GID   string `json:"gid"`
	Token string `json:"token"`
	S0    int64  `json:"s0"`
}

// Create starts a trace on target. gid may be empty (generated) or the
// caller's W3C trace id.
func (c *Coordinator) Create(ctx context.Context, target, gid string, ttl time.Duration) (*Created, error) {
	if gid == "" {
		gid = randomHex(16)
	}
	if !ValidTraceID(gid) {
		return nil, fmt.Errorf("invalid trace id %q", gid)
	}
	if target == "" || target[0] == '~' || target[0] == '#' {
		return nil, fmt.Errorf("invalid target branch %q", target)
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	token := randomHex(32)
	var out *Created
	err := c.pool.with(func(conn *client.Conn) error {
		r, err := conn.Execute("SELECT parent FROM dbranches WHERE name = " + q(target))
		if err != nil {
			return err
		}
		if r.RowNumber() == 0 {
			return refuse(mysql.ER_BAD_DB_ERROR, "unknown target branch '%s' (create it through the coordinator)", target)
		}
		// S0 is the watermark: the traces committed before this one
		// started. A plain read is enough: W only grows.
		if _, err := conn.Execute(fmt.Sprintf(`INSERT INTO dtraces (gid, token_sha, target, snap, state, expires_at)
			SELECT %s, %s, %s, w, 'ACTIVE', NOW(6) + INTERVAL %d MICROSECOND FROM dseq WHERE id = 1`,
			q(gid), q(TokenSHA(token)), q(target), ttl.Microseconds())); err != nil {
			return err
		}
		r, err = conn.Execute("SELECT snap FROM dtraces WHERE gid = " + q(gid))
		if err != nil {
			return err
		}
		out = &Created{GID: gid, Token: token, S0: num(r, 0, 0)}
		return nil
	})
	return out, err
}

type gtrace struct {
	pk                   int64
	gid, tokenSHA        string
	target, state        string
	snap, gseq           int64
	reason               string
	expired, hasRequests bool
}

const gcols = `id, gid, token_sha, target, snap, state, IFNULL(gseq, 0), IFNULL(reason, ''), expires_at < NOW(6)`

func scanG(r *mysql.Result) *gtrace {
	if r.RowNumber() == 0 {
		return nil
	}
	return &gtrace{pk: num(r, 0, 0), gid: str(r, 0, 1), tokenSHA: str(r, 0, 2), target: str(r, 0, 3), snap: num(r, 0, 4),
		state: str(r, 0, 5), gseq: num(r, 0, 6), reason: str(r, 0, 7), expired: num(r, 0, 8) != 0}
}

func (c *Coordinator) get(conn *client.Conn, gid string, lock bool) (*gtrace, error) {
	s := fmt.Sprintf("SELECT %s FROM dtraces WHERE gid = %s", gcols, q(gid))
	if lock {
		s += " FOR UPDATE"
	}
	r, err := conn.Execute(s)
	if err != nil {
		return nil, err
	}
	return scanG(r), nil
}

// Enlist records database db as a participant of gid, before the
// participant runs anything for the trace (write-ahead enlistment). It
// requires the trace to be ACTIVE, under the trace's lock, which the
// admission freeze also takes: after the freeze, nobody can enlist.
func (c *Coordinator) Enlist(ctx context.Context, gid, token, db string) (*EnlistInfo, error) {
	var out *EnlistInfo
	err := c.pool.with(func(conn *client.Conn) error {
		if err := c.lockWait(conn); err != nil {
			return err
		}
		if err := begin(conn, "READ COMMITTED"); err != nil {
			return err
		}
		t, err := c.get(conn, gid, true)
		if err != nil {
			rollback(conn)
			return err
		}
		if t == nil || t.tokenSHA != TokenSHA(token) {
			rollback(conn)
			return refuse(mysql.ER_ACCESS_DENIED_ERROR, "unknown trace or invalid trace token")
		}
		if t.state != Active {
			rollback(conn)
			if t.state == Committed {
				return refuse(mysql.ER_UNKNOWN_ERROR, "trace %s is COMMITTED", gid)
			}
			return refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: an operation arrived on database %s while the trace was %s", gid, db, t.state)
		}
		if t.expired {
			rollback(conn)
			return refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: trace expired", gid)
		}
		r, err := conn.Execute(fmt.Sprintf("SELECT reason FROM daborts WHERE trace = %d LIMIT 1", t.pk))
		if err != nil {
			rollback(conn)
			return err
		}
		if r.RowNumber() > 0 {
			rollback(conn)
			return refuse(mysql.ER_UNKNOWN_ERROR, "trace %s aborted: %s", gid, str(r, 0, 0))
		}
		if _, err := conn.Execute(fmt.Sprintf("INSERT IGNORE INTO dparts (trace, db, state) VALUES (%d, %s, 'ENLISTED')", t.pk, q(db))); err != nil {
			rollback(conn)
			return err
		}
		if r, err = conn.Execute("SELECT w FROM dseq WHERE id = 1"); err != nil {
			rollback(conn)
			return err
		}
		w := num(r, 0, 0)
		if err := c.hook("coord.enlist.before-commit"); err != nil {
			return err
		}
		if _, err := conn.Execute("COMMIT"); err != nil {
			return err
		}
		out = &EnlistInfo{Target: t.target, S0: t.snap, TokenSHA: t.tokenSHA, ClusterID: c.ClusterID, W: w}
		return nil
	})
	return out, err
}

// Decision reads a trace's state, its sequence number and the watermark in
// one consistent read (one statement).
func (c *Coordinator) Decision(ctx context.Context, gid string) (*Decision, error) {
	var out *Decision
	err := c.pool.with(func(conn *client.Conn) error {
		r, err := conn.Execute(fmt.Sprintf(`SELECT IFNULL(t.state, ''), IFNULL(t.gseq, 0), s.w, m.cluster_id, IFNULL(t.reason, '')
			FROM dseq s JOIN dmeta m ON m.id = 1 LEFT JOIN dtraces t ON t.gid = %s WHERE s.id = 1`, q(gid)))
		if err != nil {
			return err
		}
		out = &Decision{GID: gid, State: str(r, 0, 0), G: num(r, 0, 1), W: num(r, 0, 2), ClusterID: str(r, 0, 3), Reason: str(r, 0, 4)}
		return nil
	})
	return out, err
}

// Snapshot returns the current watermark: a global snapshot.
func (c *Coordinator) Snapshot(ctx context.Context) (*Snapshot, error) {
	var out *Snapshot
	err := c.pool.with(func(conn *client.Conn) error {
		r, err := conn.Execute("SELECT s.w, m.cluster_id FROM dseq s JOIN dmeta m ON m.id = 1 WHERE s.id = 1")
		if err != nil {
			return err
		}
		out = &Snapshot{S: num(r, 0, 0), ClusterID: str(r, 0, 1)}
		return nil
	})
	return out, err
}

// RequestAbort invalidates a trace without waiting for its lock. Afterwards
// the trace is either COMMITTED (the request came too late and is void) or
// can never commit. The returned decision says which.
func (c *Coordinator) RequestAbort(ctx context.Context, gid, reason string) (*Decision, error) {
	d, err := c.Decision(ctx, gid)
	if err != nil || d.State == "" || d.Decided() {
		return d, err
	}
	err = c.pool.with(func(conn *client.Conn) error {
		_, err := conn.Execute(fmt.Sprintf("INSERT INTO daborts (trace, reason) SELECT id, %s FROM dtraces WHERE gid = %s", q(truncate(reason)), q(gid)))
		return err
	})
	if err != nil {
		return nil, err
	}
	// The insert waited for a decision holding the gap lock: a state read
	// now is final if the trace was decided meanwhile.
	d, err = c.Decision(ctx, gid)
	if err == nil && !d.Decided() {
		d.State, d.Reason = Aborted, reason // effective: it can never commit
	}
	return d, err
}

// settle makes an undecided trace ABORTED if an abort was requested (or
// force), under its lock.
func (c *Coordinator) settle(gid, reason string, force bool) error {
	return c.pool.with(func(conn *client.Conn) error {
		if err := c.lockWait(conn); err != nil {
			return err
		}
		if err := begin(conn, "READ COMMITTED"); err != nil {
			return err
		}
		t, err := c.get(conn, gid, true)
		if err != nil {
			rollback(conn)
			if isLockTimeout(err) {
				return nil // later
			}
			return err
		}
		if t == nil || (t.state != Active && t.state != Preparing) {
			rollback(conn)
			return nil
		}
		if !force {
			r, err := conn.Execute(fmt.Sprintf("SELECT reason FROM daborts WHERE trace = %d ORDER BY id LIMIT 1", t.pk))
			if err != nil {
				rollback(conn)
				return err
			}
			if r.RowNumber() == 0 {
				rollback(conn)
				return nil
			}
			reason = str(r, 0, 0)
		}
		if err := setAborted(conn, t.pk, reason); err != nil {
			rollback(conn)
			return err
		}
		_, err = conn.Execute("COMMIT")
		return err
	})
}

func setAborted(conn *client.Conn, pk int64, reason string) error {
	_, err := conn.Execute(fmt.Sprintf("UPDATE dtraces SET state = 'ABORTED', reason = IFNULL(reason, %s), decided_at = NOW(6) WHERE id = %d AND state IN ('ACTIVE', 'PREPARING')",
		q(truncate(reason)), pk))
	return err
}

// Abort aborts a trace (if it is not committed) and tells its participants.
func (c *Coordinator) Abort(ctx context.Context, gid, reason string) (*Decision, error) {
	d, err := c.RequestAbort(ctx, gid, reason)
	if err != nil || d.State == "" || d.State == Committed {
		return d, err
	}
	if err := c.settle(gid, reason, true); err != nil {
		return nil, err
	}
	d, err = c.Decision(ctx, gid)
	if err == nil && d.Decided() {
		c.complete(ctx, gid)
	}
	return d, err
}

// Finalize freezes, prepares, decides and (best effort) resolves and cleans
// up a trace. It is idempotent and safe to run concurrently with other
// finalizations, aborts and recovery of the same trace.
func (c *Coordinator) Finalize(ctx context.Context, gid string) (*Decision, error) {
	if err := c.freeze(gid); err != nil {
		return nil, err
	}
	if err := c.hook("coord.after-freeze"); err != nil {
		return nil, err
	}
	d, err := c.Decision(ctx, gid)
	if err != nil || d.State == "" {
		return d, err
	}
	if d.State == Preparing {
		if err := c.prepareAll(ctx, gid); err != nil {
			return nil, err
		}
		if err := c.hook("coord.after-prepare"); err != nil {
			return nil, err
		}
		if err := c.decide(gid); err != nil {
			return nil, err
		}
		if err := c.hook("coord.after-decide"); err != nil {
			return nil, err
		}
		if d, err = c.Decision(ctx, gid); err != nil {
			return nil, err
		}
	}
	if d.Decided() {
		c.complete(ctx, gid)
	}
	return d, nil
}

// freeze is the admission freeze: ACTIVE -> PREPARING (or ABORTED).
func (c *Coordinator) freeze(gid string) error {
	return c.pool.with(func(conn *client.Conn) error {
		if err := c.lockWait(conn); err != nil {
			return err
		}
		if err := begin(conn, "READ COMMITTED"); err != nil {
			return err
		}
		t, err := c.get(conn, gid, true)
		if err != nil {
			rollback(conn)
			return err
		}
		if t == nil || t.state != Active {
			rollback(conn)
			return nil
		}
		r, err := conn.Execute(fmt.Sprintf("SELECT reason FROM daborts WHERE trace = %d ORDER BY id LIMIT 1", t.pk))
		if err != nil {
			rollback(conn)
			return err
		}
		switch {
		case r.RowNumber() > 0:
			err = setAborted(conn, t.pk, str(r, 0, 0))
		case t.expired:
			err = setAborted(conn, t.pk, "trace expired")
		default:
			_, err = conn.Execute(fmt.Sprintf("UPDATE dtraces SET state = 'PREPARING', frozen_at = NOW(6) WHERE id = %d AND state = 'ACTIVE'", t.pk))
		}
		if err != nil {
			rollback(conn)
			return err
		}
		if err := c.hook("coord.freeze.before-commit"); err != nil {
			return err
		}
		_, err = conn.Execute("COMMIT")
		return err
	})
}

type partRow struct {
	db, state string
}

func (c *Coordinator) participants(gid string) (int64, []partRow, error) {
	var pk int64
	var out []partRow
	err := c.pool.with(func(conn *client.Conn) error {
		r, err := conn.Execute(fmt.Sprintf("SELECT p.trace, p.db, p.state FROM dparts p JOIN dtraces t ON t.id = p.trace WHERE t.gid = %s ORDER BY p.db", q(gid)))
		if err != nil {
			return err
		}
		for i := 0; i < r.RowNumber(); i++ {
			pk = num(r, i, 0)
			out = append(out, partRow{db: str(r, i, 1), state: str(r, i, 2)})
		}
		return nil
	})
	return pk, out, err
}

func (c *Coordinator) setPart(pk int64, db, from, to, reason string) error {
	return c.pool.with(func(conn *client.Conn) error {
		col := "voted_at"
		if to == "APPLIED" || to == "CLEANED" {
			col = "applied_at"
		}
		_, err := conn.Execute(fmt.Sprintf("UPDATE dparts SET state = %s, reason = IFNULL(reason, %s), %s = IFNULL(%s, NOW(6)) WHERE trace = %d AND db = %s AND state IN (%s)",
			q(to), q(truncate(reason)), col, col, pk, q(db), from))
		return err
	})
}

func (c *Coordinator) call(ctx context.Context) (context.Context, context.CancelFunc) {
	t := c.CallTimeout
	if t <= 0 {
		t = 15 * time.Second
	}
	return context.WithTimeout(ctx, t)
}

// prepareAll asks every enlisted participant to prepare and records the
// votes. The participant set is final (the trace is frozen).
func (c *Coordinator) prepareAll(ctx context.Context, gid string) error {
	pk, parts, err := c.participants(gid)
	if err != nil {
		return err
	}
	attempts := c.PrepareAttempts
	if attempts <= 0 {
		attempts = 3
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for _, pr := range parts {
		if pr.state != "ENLISTED" {
			continue
		}
		wg.Add(1)
		go func(db string) {
			defer wg.Done()
			p := c.part(db)
			if p == nil {
				_ = c.setPart(pk, db, "'ENLISTED'", "REFUSED", "unknown participant "+db)
				return
			}
			var vote string
			var err error
			for i := 0; i < attempts; i++ {
				cctx, cancel := c.call(ctx)
				vote, err = p.Prepare(cctx, gid)
				cancel()
				if err == nil {
					break
				}
				c.logf("prepare %s on %s: %v", gid, db, err)
				time.Sleep(time.Duration(20*(i+1)) * time.Millisecond)
			}
			switch {
			case err != nil:
				// No answer: the vote stays unknown and the decision will
				// be ABORTED (a participant that did prepare learns the
				// abort when it resolves).
				return
			case vote == VoteYes:
				err = c.setPart(pk, db, "'ENLISTED'", "PREPARED", "")
			default:
				err = c.setPart(pk, db, "'ENLISTED'", "REFUSED", "voted NO")
			}
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(pr.db)
	}
	wg.Wait()
	return firstErr
}

// decide is the commit point: under the trace's lock, COMMITTED with the
// next global sequence number if every participant voted YES and no abort
// was requested; otherwise ABORTED. Conditional on PREPARING.
func (c *Coordinator) decide(gid string) error {
	return c.pool.with(func(conn *client.Conn) error {
		if err := c.lockWait(conn); err != nil {
			return err
		}
		if err := begin(conn, "REPEATABLE READ"); err != nil {
			return err
		}
		fail := func(err error) error { rollback(conn); return err }
		t, err := c.get(conn, gid, true)
		if err != nil {
			return fail(err)
		}
		if t == nil || t.state != Preparing {
			rollback(conn)
			return nil
		}
		r, err := conn.Execute(fmt.Sprintf("SELECT reason FROM daborts WHERE trace = %d ORDER BY id FOR SHARE", t.pk))
		if err != nil {
			return fail(err)
		}
		reason := ""
		if r.RowNumber() > 0 {
			reason = str(r, 0, 0)
		}
		if reason == "" {
			r, err = conn.Execute(fmt.Sprintf("SELECT db, state FROM dparts WHERE trace = %d ORDER BY db FOR SHARE", t.pk))
			if err != nil {
				return fail(err)
			}
			for i := 0; i < r.RowNumber(); i++ {
				if st := str(r, i, 1); st != "PREPARED" {
					reason = fmt.Sprintf("participant %s did not prepare (%s)", str(r, i, 0), st)
					break
				}
			}
		}
		if reason != "" {
			err = setAborted(conn, t.pk, reason)
		} else {
			if _, err = conn.Execute("UPDATE dseq SET w = LAST_INSERT_ID(w + 1) WHERE id = 1"); err != nil {
				return fail(err)
			}
			if r, err = conn.Execute("SELECT LAST_INSERT_ID()"); err != nil {
				return fail(err)
			}
			_, err = conn.Execute(fmt.Sprintf("UPDATE dtraces SET state = 'COMMITTED', gseq = %d, decided_at = NOW(6) WHERE id = %d AND state = 'PREPARING'", num(r, 0, 0), t.pk))
		}
		if err != nil {
			return fail(err)
		}
		if err := c.hook("coord.decide.before-commit"); err != nil {
			return err
		}
		_, err = conn.Execute("COMMIT")
		return err
	})
}

// complete tells every participant of a decided trace to resolve (they read
// the decision themselves) and then to clean up. Best effort: what fails
// is retried by recovery and by the participants' own resolvers.
func (c *Coordinator) complete(ctx context.Context, gid string) {
	pk, parts, err := c.participants(gid)
	if err != nil {
		return
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	cleaned := 0
	for _, pr := range parts {
		if pr.state == "CLEANED" {
			cleaned++
			continue
		}
		wg.Add(1)
		go func(pr partRow) {
			defer wg.Done()
			p := c.part(pr.db)
			if p == nil {
				return
			}
			if pr.state != "APPLIED" {
				cctx, cancel := c.call(ctx)
				st, err := p.Resolve(cctx, gid)
				cancel()
				if err != nil || (st != SubCommitted && st != SubAborted) {
					return
				}
				if c.setPart(pk, pr.db, "'ENLISTED','PREPARED','REFUSED'", "APPLIED", "") != nil {
					return
				}
				if c.hook("coord.after-resolve") != nil {
					return
				}
			}
			cctx, cancel := c.call(ctx)
			err := p.Cleanup(cctx, gid)
			cancel()
			if err != nil {
				return
			}
			if c.setPart(pk, pr.db, "'APPLIED'", "CLEANED", "") == nil {
				mu.Lock()
				cleaned++
				mu.Unlock()
			}
		}(pr)
	}
	wg.Wait()
	if cleaned == len(parts) {
		_ = c.pool.with(func(conn *client.Conn) error {
			_, err := conn.Execute(fmt.Sprintf("UPDATE dtraces SET cleaned_at = NOW(6) WHERE id = %d AND cleaned_at IS NULL AND state IN ('COMMITTED','ABORTED')", pk))
			return err
		})
	}
}

// Recover finishes what crashed or abandoned work left: ACTIVE traces past
// their expiry or with an abort request are aborted; PREPARING traces
// frozen more than stale ago are prepared again and decided; decided traces
// not yet cleaned up are resolved and cleaned. It returns the trace ids it
// worked on.
func (c *Coordinator) Recover(ctx context.Context, stale time.Duration) ([]string, error) {
	type item struct{ gid, state string }
	var items []item
	err := c.pool.with(func(conn *client.Conn) error {
		r, err := conn.Execute(fmt.Sprintf(`SELECT gid, state FROM dtraces WHERE
			(state = 'ACTIVE' AND (expires_at < NOW(6) OR EXISTS (SELECT 1 FROM daborts a WHERE a.trace = dtraces.id)))
			OR (state = 'PREPARING' AND frozen_at < NOW(6) - INTERVAL %d MICROSECOND)
			OR (state IN ('COMMITTED', 'ABORTED') AND cleaned_at IS NULL)
			ORDER BY id`, stale.Microseconds()))
		if err != nil {
			return err
		}
		for i := 0; i < r.RowNumber(); i++ {
			items = append(items, item{str(r, i, 0), str(r, i, 1)})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var done []string
	for _, it := range items {
		switch it.state {
		case Active:
			if err := c.settle(it.gid, "", false); err != nil {
				return done, err
			}
			expired := false
			_ = c.pool.with(func(conn *client.Conn) error {
				r, err := conn.Execute(fmt.Sprintf("SELECT expires_at < NOW(6) FROM dtraces WHERE gid = %s AND state = 'ACTIVE'", q(it.gid)))
				if err == nil && r.RowNumber() > 0 && num(r, 0, 0) != 0 {
					expired = true
				}
				return err
			})
			if expired {
				if err := c.settle(it.gid, "trace expired", true); err != nil {
					return done, err
				}
			}
			if d, err := c.Decision(ctx, it.gid); err == nil && d.Decided() {
				c.complete(ctx, it.gid)
			}
		case Preparing:
			if _, err := c.Finalize(ctx, it.gid); err != nil {
				return done, err
			}
		default:
			c.complete(ctx, it.gid)
		}
		done = append(done, it.gid)
	}
	return done, nil
}

// CreateBranch creates a branch on every database, forked from parent at
// one global snapshot, so that the fork points of all databases include the
// same committed traces. Idempotent: retry after a partial failure.
func (c *Coordinator) CreateBranch(ctx context.Context, name, parent string) error {
	snap, err := c.Snapshot(ctx)
	if err != nil {
		return err
	}
	s := snap.S
	if err := c.pool.with(func(conn *client.Conn) error {
		if _, err := conn.Execute(fmt.Sprintf("INSERT IGNORE INTO dbranches (name, parent, snap) VALUES (%s, %s, %d)", q(name), q(parent), s)); err != nil {
			return err
		}
		r, err := conn.Execute("SELECT parent, snap FROM dbranches WHERE name = " + q(name))
		if err != nil {
			return err
		}
		if str(r, 0, 0) != parent {
			return fmt.Errorf("branch %s already exists with parent %s", name, str(r, 0, 0))
		}
		s = num(r, 0, 1)
		return nil
	}); err != nil {
		return err
	}
	for _, db := range c.Databases() {
		cctx, cancel := c.call(ctx)
		err := c.part(db).CreateBranch(cctx, name, parent, s)
		cancel()
		if err != nil {
			return fmt.Errorf("create branch %s on %s: %w", name, db, err)
		}
	}
	return nil
}

// TraceStatus is a diagnostic view of a trace.
type TraceStatus struct {
	Decision
	Target string            `json:"target"`
	S0     int64             `json:"s0"`
	Parts  map[string]string `json:"participants"`
}

// Status returns a trace's state and its participants' states.
func (c *Coordinator) Status(ctx context.Context, gid string) (*TraceStatus, error) {
	d, err := c.Decision(ctx, gid)
	if err != nil || d.State == "" {
		return nil, err
	}
	st := &TraceStatus{Decision: *d, Parts: map[string]string{}}
	_, parts, err := c.participants(gid)
	if err != nil {
		return nil, err
	}
	for _, p := range parts {
		st.Parts[p.db] = p.state
	}
	err = c.pool.with(func(conn *client.Conn) error {
		t, err := c.get(conn, gid, false)
		if err == nil && t != nil {
			st.Target, st.S0 = t.target, t.snap
		}
		return err
	})
	return st, err
}

func (c *Coordinator) hook(point string) error {
	if c.Hook != nil {
		if err := c.Hook(point); err != nil {
			return err
		}
	}
	return hook(point)
}
