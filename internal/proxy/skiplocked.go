package proxy

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/opcode"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// SELECT ... FOR UPDATE/SHARE NOWAIT and SKIP LOCKED on branched tables.
//
// Row locks are InnoDB locks on the proxy's lock records (one per table,
// branch and logical key), so both options are applied to those records:
// a lock record is created, if missing, on a side connection, then locked
// with the same option in the session's transaction. SKIP LOCKED then reads
// only the rows whose lock was granted, and applies LIMIT after the skipping,
// like InnoDB. Neither option takes the predicate (gap) lock that a plain
// FOR UPDATE takes in REPEATABLE READ: InnoDB's own NOWAIT and SKIP LOCKED
// only concern row locks too.

const errLockNowait = 3572

func lockNowaitError() error {
	return mysql.NewError(errLockNowait, "Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set.")
}

// nonBlockingLock reports the kind of a NOWAIT / SKIP LOCKED lock clause.
func nonBlockingLock(lt ast.SelectLockType) (shared, skip, ok bool) {
	switch lt {
	case ast.SelectLockForUpdateNoWait:
		return false, false, true
	case ast.SelectLockForShareNoWait:
		return true, false, true
	case ast.SelectLockForUpdateSkipLocked:
		return false, true, true
	case ast.SelectLockForShareSkipLocked:
		return true, true, true
	}
	return false, false, false
}

// lockForSelectNonBlocking locks the matching rows with NOWAIT or SKIP
// LOCKED. With SKIP LOCKED it narrows sel.Where to the rows it locked.
func (s *Session) lockForSelectNonBlocking(x *rewrite.Ctx, sel *ast.SelectStmt, t *catalog.Table, alias string, shared, skip bool) error {
	where, err := restoreOpt(x, " WHERE ", sel.Where)
	if err != nil {
		return err
	}
	order := ""
	grouped := sel.GroupBy != nil || sel.Having != nil || sel.Distinct
	if !grouped {
		if order, err = restoreOpt(x, " ", sel.OrderBy); err != nil {
			return err
		}
	}
	// How many rows the statement can return (offset included): SKIP LOCKED
	// stops locking once it has that many, as InnoDB stops reading.
	need := -1
	if !grouped && sel.Limit != nil {
		n, ok := limitValue(sel.Limit.Count)
		if ok {
			need = n
			if sel.Limit.Offset != nil {
				off, ok := limitValue(sel.Limit.Offset)
				if ok {
					need += off
				} else {
					need = -1
				}
			}
		}
	}
	limit := ""
	if !skip && need >= 0 {
		limit = fmt.Sprintf(" LIMIT %d", need)
	}
	keys, err := s.candidates(x, t, alias, where, order, limit)
	if err != nil {
		return err
	}
	if !skip {
		_, err := s.tryLockKeys(t, keys, shared, false)
		return err
	}
	var got []key
	for i := 0; i < len(keys) && (need < 0 || len(got) < need); {
		n := 500
		if need >= 0 {
			n = min(n, need-len(got))
		}
		j := min(i+n, len(keys))
		ok, err := s.tryLockKeys(t, keys[i:j], shared, true)
		if err != nil {
			return err
		}
		if len(ok) > 0 {
			// A row changed and committed by its holder between the
			// candidate read and the lock may no longer match: like InnoDB,
			// which re-checks a row once it is locked, keep looking.
			and := " AND "
			if where == "" {
				and = " WHERE "
			}
			if ok, err = s.candidates(x, t, alias, where+and+s.inList(t, alias, ok), "", ""); err != nil {
				return err
			}
		}
		got = append(got, ok...)
		i = j
	}
	cond := "FALSE"
	if len(got) > 0 {
		cond = s.inList(t, alias, got)
	}
	st, err := x.ParseOne("SELECT 1 FROM DUAL WHERE " + cond)
	if err != nil {
		return fmt.Errorf("internal: %w", err)
	}
	c := st.(*ast.SelectStmt).Where
	if sel.Where == nil {
		sel.Where = c
	} else {
		sel.Where = &ast.BinaryOperationExpr{Op: opcode.LogicAnd, L: &ast.ParenthesesExpr{Expr: sel.Where}, R: c}
	}
	return nil
}

func limitValue(e ast.ExprNode) (int, bool) {
	if e == nil {
		return 0, false
	}
	v, ok := rewrite.ConstValue(e)
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		if n >= 0 {
			return int(n), true
		}
	case uint64:
		if n < 1<<31 {
			return int(n), true
		}
	}
	return 0, false
}

// tryLockKeys locks the lock records of keys without waiting. With skip it
// returns the keys whose lock was granted (in the given order); otherwise a
// key locked by another transaction fails the statement with error 3572.
func (s *Session) tryLockKeys(t *catalog.Table, keys []key, shared, skip bool) ([]key, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if err := s.warmWeights(t, keys); err != nil {
		return nil, err
	}
	byHex := map[string][]key{}
	var order []string
	for _, k := range keys {
		h := hex.EncodeToString([]byte(s.kid(t, k)))
		if _, ok := byHex[h]; !ok {
			order = append(order, h)
		}
		byHex[h] = append(byHex[h], k)
	}
	granted := map[string]bool{}
	pending := order
	for attempt := 0; len(pending) > 0 && attempt < 3; attempt++ {
		busy, err := s.ensureLockRecords(t, pending)
		if err != nil {
			return nil, err
		}
		if len(busy) > 0 && !skip {
			return nil, lockNowaitError()
		}
		var try []string
		for _, h := range pending {
			if !busy[h] {
				try = append(try, h)
			}
		}
		if len(try) == 0 {
			break
		}
		mode := "FOR UPDATE"
		if shared {
			mode = "FOR SHARE"
		}
		if skip {
			mode += " SKIP LOCKED"
		} else {
			mode += " NOWAIT"
		}
		sql := fmt.Sprintf("SELECT HEX(lock_key) FROM %s WHERE table_id = %d AND branch_id = %d AND lock_key IN (%s) %s",
			s.p.cat.T(catalog.LocksTable), t.ID, s.branch.ID, hexList(try), mode)
		r, err := s.exec(sql, false)
		if isLockNowait(err) {
			// The lock-record purge locks idle records for a moment: one
			// short retry keeps it from failing a NOWAIT.
			time.Sleep(20 * time.Millisecond)
			r, err = s.exec(sql, false)
		}
		if err != nil {
			return nil, err
		}
		for i := 0; i < r.RowNumber(); i++ {
			h, _ := r.GetString(i, 0)
			granted[strings.ToLower(h)] = true
		}
		// A record missing from the result is locked by another transaction,
		// or was purged between its creation and the locking read: only the
		// purged ones are tried again.
		var missing []string
		for _, h := range try {
			if !granted[h] {
				missing = append(missing, h)
			}
		}
		if len(missing) == 0 {
			break
		}
		gone, err := s.absentLockRecords(t, missing)
		if err != nil {
			return nil, err
		}
		if len(gone) == 0 && !skip {
			// NOWAIT raises 3572 itself; reaching here means the record
			// vanished in a way it did not see: report it the same way.
			return nil, lockNowaitError()
		}
		pending = gone
	}
	var out []key
	for _, h := range order {
		if granted[h] {
			out = append(out, byHex[h]...)
		}
	}
	if !skip && len(out) < len(keys) {
		return nil, lockNowaitError()
	}
	return out, nil
}

func hexList(hs []string) string {
	var b strings.Builder
	for i, h := range hs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("X'" + h + "'")
	}
	return b.String()
}

// ensureLockRecords creates missing lock records on a side connection. A
// record another transaction is inserting right now (uncommitted, hence
// locked by it) makes the INSERT wait; the side connection waits at most a
// second for it and reports the key as busy.
func (s *Session) ensureLockRecords(t *catalog.Table, hs []string) (map[string]bool, error) {
	busy := map[string]bool{}
	err := s.p.withSide(func(c *client.Conn) error {
		r, err := c.Execute(fmt.Sprintf("SELECT HEX(lock_key) FROM %s WHERE table_id = %d AND branch_id = %d AND lock_key IN (%s)",
			s.p.cat.T(catalog.LocksTable), t.ID, s.branch.ID, hexList(hs)))
		if err != nil {
			return err
		}
		have := map[string]bool{}
		for i := 0; i < r.RowNumber(); i++ {
			h, _ := r.GetString(i, 0)
			have[strings.ToLower(h)] = true
		}
		var missing []string
		for _, h := range hs {
			if !have[h] {
				missing = append(missing, h)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		if _, err := c.Execute("SET SESSION innodb_lock_wait_timeout = 1"); err != nil {
			return err
		}
		defer c.Execute("SET SESSION innodb_lock_wait_timeout = DEFAULT")
		insert := func(hs []string) error {
			var vals []string
			for _, h := range hs {
				vals = append(vals, fmt.Sprintf("(%d, %d, X'%s')", t.ID, s.branch.ID, h))
			}
			_, err := c.Execute(fmt.Sprintf("INSERT IGNORE INTO %s (table_id, branch_id, lock_key) VALUES %s",
				s.p.cat.T(catalog.LocksTable), strings.Join(vals, ", ")))
			return err
		}
		err = insert(missing)
		if !isLockWaitTimeout(err) {
			return err
		}
		for _, h := range missing {
			err := insert([]string{h})
			if isLockWaitTimeout(err) {
				busy[h] = true
			} else if err != nil {
				return err
			}
		}
		return nil
	})
	return busy, err
}

// absentLockRecords returns the records that do not exist (committed).
func (s *Session) absentLockRecords(t *catalog.Table, hs []string) ([]string, error) {
	var gone []string
	err := s.p.withSide(func(c *client.Conn) error {
		r, err := c.Execute(fmt.Sprintf("SELECT HEX(lock_key) FROM %s WHERE table_id = %d AND branch_id = %d AND lock_key IN (%s)",
			s.p.cat.T(catalog.LocksTable), t.ID, s.branch.ID, hexList(hs)))
		if err != nil {
			return err
		}
		have := map[string]bool{}
		for i := 0; i < r.RowNumber(); i++ {
			h, _ := r.GetString(i, 0)
			have[strings.ToLower(h)] = true
		}
		for _, h := range hs {
			if !have[h] {
				gone = append(gone, h)
			}
		}
		return nil
	})
	return gone, err
}

func isLockNowait(err error) bool {
	var me *mysql.MyError
	return errors.As(err, &me) && me.Code == errLockNowait
}

func isLockWaitTimeout(err error) bool {
	var me *mysql.MyError
	return errors.As(err, &me) && me.Code == mysql.ER_LOCK_WAIT_TIMEOUT
}
