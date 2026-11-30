package proxy

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// Predicate locks: the branch-scoped equivalent of InnoDB's gap and
// next-key locks. In a REPEATABLE READ transaction, a locking read or a
// single-table UPDATE/DELETE registers its WHERE clause on (table, branch)
// until the transaction ends. A writer whose new rows match another
// transaction's predicate waits for that transaction, like an insert waiting
// on a gap lock; the predicate holder first waits for other transactions'
// uncommitted rows in the branch, so no phantom gets in either way. Other
// branches are never affected. Waits honor innodb_lock_wait_timeout (1205) and
// wait cycles between predicate locks are reported as deadlocks (1213).
//
// The registry lives in the proxy process.

type predLock struct {
	owner  *Session
	table  string
	branch int64
	alias  string
	where  string // SQL over alias
	done   chan struct{}
}

type writerInfo struct {
	branch int64
	tables map[string]bool
	done   chan struct{}
}

type predRegistry struct {
	mu       sync.Mutex
	locks    map[string][]*predLock // by table
	writers  map[*Session]*writerInfo
	waitsFor map[*Session][]*Session
}

func newPredRegistry() *predRegistry {
	return &predRegistry{locks: map[string][]*predLock{}, writers: map[*Session]*writerInfo{}, waitsFor: map[*Session][]*Session{}}
}

func (r *predRegistry) add(l *predLock) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.locks[l.table] = append(r.locks[l.table], l)
}

// noteWrites records that s has uncommitted rows in tables of branch.
func (r *predRegistry) noteWrites(s *Session, branch int64, tables map[string]*catalog.Table) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.writers[s]
	if w == nil {
		w = &writerInfo{branch: branch, tables: map[string]bool{}, done: make(chan struct{})}
		r.writers[s] = w
	}
	for t := range tables {
		w.tables[t] = true
	}
}

// release ends s's transaction for the registry: its predicate locks go and
// sessions waiting for it wake up.
func (r *predRegistry) release(s *Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for t, ls := range r.locks {
		var keep []*predLock
		for _, l := range ls {
			if l.owner == s {
				close(l.done)
			} else {
				keep = append(keep, l)
			}
		}
		r.locks[t] = keep
	}
	if w := r.writers[s]; w != nil {
		close(w.done)
		delete(r.writers, s)
	}
	delete(r.waitsFor, s)
}

// others lists the predicate locks on table/branch held by other sessions.
func (r *predRegistry) others(s *Session, table string, branch int64) []*predLock {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*predLock
	for _, l := range r.locks[table] {
		if l.owner != s && l.branch == branch {
			out = append(out, l)
		}
	}
	return out
}

// writersOf lists other sessions with uncommitted rows in table/branch.
func (r *predRegistry) writersOf(s *Session, table string, branch int64) ([]*Session, []chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var ss []*Session
	var chs []chan struct{}
	for o, w := range r.writers {
		if o != s && w.branch == branch && w.tables[table] {
			ss = append(ss, o)
			chs = append(chs, w.done)
		}
	}
	return ss, chs
}

// startWait records that s waits for targets, unless one of them already
// (transitively) waits for s: then it is a deadlock.
func (r *predRegistry) startWait(s *Session, targets []*Session) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := map[*Session]bool{}
	var reaches func(o *Session) bool
	reaches = func(o *Session) bool {
		if o == s {
			return true
		}
		if seen[o] {
			return false
		}
		seen[o] = true
		for _, n := range r.waitsFor[o] {
			if reaches(n) {
				return true
			}
		}
		return false
	}
	for _, t := range targets {
		if reaches(t) {
			return false
		}
	}
	r.waitsFor[s] = targets
	return true
}

func (r *predRegistry) endWait(s *Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.waitsFor, s)
}

// rangeLocking reports whether statements take predicate locks: inside a
// REPEATABLE READ transaction, as InnoDB takes gap locks only there.
func (s *Session) rangeLocking() bool {
	return s.inTx && (s.txIso == "REPEATABLE-READ" || s.txIso == "SERIALIZABLE") && s.asOf < 0
}

var errDeadlock = &mysql.MyError{Code: mysql.ER_LOCK_DEADLOCK, State: "40001", Message: "Deadlock found when trying to get lock; try restarting transaction"}

// waitAny waits until one of chs closes; it reports deadlocks (rolling the
// transaction back, as InnoDB does) and lock wait timeouts.
func (s *Session) waitAny(targets []*Session, chs []chan struct{}) error {
	if !s.p.preds.startWait(s, targets) {
		_, _ = s.be.Execute("ROLLBACK")
		return errDeadlock
	}
	defer s.p.preds.endWait(s)
	timeout := time.Duration(s.lockWaitTimeout) * time.Second
	if timeout <= 0 {
		timeout = 50 * time.Second
	}
	cases := make(chan struct{}, 1)
	stop := make(chan struct{})
	defer close(stop)
	for _, ch := range chs {
		go func(ch chan struct{}) {
			select {
			case <-ch:
				select {
				case cases <- struct{}{}:
				default:
				}
			case <-stop:
			}
		}(ch)
	}
	select {
	case <-cases:
		return nil
	case <-time.After(timeout):
		return &mysql.MyError{Code: 1205, State: "HY000", Message: "Lock wait timeout exceeded; try restarting transaction"}
	}
}

// lockRange registers a predicate lock for whereN (over alias on t), then
// waits until no other transaction has uncommitted rows in the range.
func (s *Session) lockRange(t *catalog.Table, alias string, whereN ast.ExprNode, x *rewrite.Ctx) error {
	where := "TRUE"
	if whereN != nil {
		w, err := x.Restore(whereN)
		if err != nil {
			return err
		}
		where = w
	}
	s.p.preds.add(&predLock{owner: s, table: t.Name, branch: s.branch.ID, alias: alias, where: where, done: make(chan struct{})})
	// Other transactions' uncommitted rows are invisible to our reads. Probe
	// them with NOWAIT (a blocking wait inside MySQL would be invisible to the
	// proxy's deadlock detection) and wait here for their writers instead.
	a := q(alias)
	sql := fmt.Sprintf("SELECT 1 FROM %s AS %s WHERE %s.%s = %d AND %s.%s >= %d AND %s.%s <> %d AND (%s) FOR SHARE NOWAIT",
		q(t.Name), a, a, q(catalog.ColBranch), s.branch.ID, a, q(catalog.ColRevision), catalog.TempBase,
		a, q(catalog.ColRevision), s.txTemp, where)
	st, err := x.ParseOne(sql)
	if err != nil {
		return fmt.Errorf("internal: %w (%s)", err, sql)
	}
	outer, _ := tableSourceOf(st.(*ast.SelectStmt).From)
	if _, err := x.Rewrite(st, outer); err != nil {
		return err
	}
	out, err := x.Restore(st)
	if err != nil {
		return err
	}
	for {
		_, err := s.exec(out, false)
		var me *mysql.MyError
		if err == nil || !errors.As(unwrapMyError(err), &me) || me.Code != 3572 {
			return err
		}
		writers, chs := s.p.preds.writersOf(s, t.Name, s.branch.ID)
		if len(writers) == 0 {
			time.Sleep(20 * time.Millisecond) // a writer just finishing
			continue
		}
		if err := s.waitAny(writers, chs); err != nil {
			return err
		}
	}
}

// retryAfter asks handle() to wait for a lock holder and run the statement
// again: the statement was undone so that it holds nothing while waiting.
type retryAfter struct {
	owner *Session
	done  chan struct{}
}

func (r *retryAfter) Error() string { return "BranchMySQL: retry after lock wait" }

// predicateConflict finds another transaction's range lock that this
// transaction's uncommitted rows fall into.
func (s *Session) predicateConflict() (*predLock, error) {
	x := s.ctx()
	for _, t := range s.txWrites {
		for _, l := range s.p.preds.others(s, t.Name, s.branch.ID) {
			a := q(l.alias)
			// Tombstones count too: a deleted row's tombstone carries its
			// values, so deleting a row inside a locked range waits as well.
			sql := fmt.Sprintf("SELECT 1 FROM %s AS %s WHERE %s.%s = %d AND %s.%s = %d AND (%s) LIMIT 1",
				q(t.Name), a, a, q(catalog.ColBranch), s.branch.ID, a, q(catalog.ColRevision), s.txTemp, l.where)
			_, hit, err := s.runCheck(x, sql)
			if err != nil {
				return nil, err
			}
			if hit {
				return l, nil
			}
		}
	}
	return nil, nil
}

// serializableRead implements SERIALIZABLE's "plain SELECT is SELECT ... FOR
// SHARE" for reads that aren't a single-table locking read: every branched
// table the statement reads gets a whole-table range lock in the branch for
// the rest of the transaction (conservative, but no write skew).
func (s *Session) serializableRead(x *rewrite.Ctx, st ast.Node) error {
	if s.serialLocked == nil {
		s.serialLocked = map[string]bool{}
	}
	for _, tn := range rewrite.TableNames(st) {
		t := x.ManagedTable(tn)
		if t == nil || s.serialLocked[t.Name] {
			continue
		}
		if err := s.lockRange(t, "_bm_any", nil, x); err != nil {
			return err
		}
		s.serialLocked[t.Name] = true
	}
	return nil
}
