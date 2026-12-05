package proxy

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// key is a logical primary key in canonical text form (one entry per PK column).
type key []string

func q(s string) string { return catalog.QuoteIdent(s) }

// lockKey encodes a key for the logical lock table.
func lockKey(k key) []byte {
	var b []byte
	for _, v := range k {
		b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
		b = append(b, v...)
	}
	if len(b) > 2900 {
		h := sha256.Sum256(b)
		b = append([]byte{0xff, 0xff}, h[:]...)
	}
	return b
}

func (s *Session) inList(t *catalog.Table, alias string, keys []key) string {
	prefix := ""
	if alias != "" {
		prefix = q(alias) + "."
	}
	var cols []string
	for _, p := range t.PK {
		cols = append(cols, prefix+q(p))
	}
	var tuples []string
	for _, k := range keys {
		var vals []string
		for i, v := range k {
			vals = append(vals, catalog.KeyLiteral(v, t.PKKind[i], s.noBackslash))
		}
		if len(vals) == 1 {
			tuples = append(tuples, vals[0])
		} else {
			tuples = append(tuples, "("+strings.Join(vals, ", ")+")")
		}
	}
	if len(cols) == 1 {
		return fmt.Sprintf("%s IN (%s)", cols[0], strings.Join(tuples, ", "))
	}
	return fmt.Sprintf("(%s) IN (%s)", strings.Join(cols, ", "), strings.Join(tuples, ", "))
}

// queryKeys runs a generated SELECT of PK columns through the rewriter.
func (s *Session) queryKeys(x *rewrite.Ctx, sql string) ([]key, error) {
	st, err := x.ParseOne(sql)
	if err != nil {
		return nil, fmt.Errorf("internal: %w (%s)", err, sql)
	}
	if _, err := x.Rewrite(st); err != nil {
		return nil, err
	}
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	r, err := s.exec(out, false)
	if err != nil && s.ignoreErrs && isSubqueryRows(err) {
		if sel, ok := st.(*ast.SelectStmt); ok && sel.Fields != nil {
			for i, f := range sel.Fields.Fields {
				f.AsName = ast.NewCIStr(fmt.Sprintf("_bm_k%d", i))
			}
			if out, err = x.Restore(st); err != nil {
				return nil, err
			}
		}
		r, err = s.selectIgnoring(out)
	}
	if err != nil {
		return nil, err
	}
	var keys []key
	for i := 0; i < r.RowNumber(); i++ {
		k := make(key, r.ColumnNumber())
		for j := range k {
			k[j], _ = r.GetString(i, j)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// lockKeys takes InnoDB X locks on the logical lock records
// (table, branch, key), in a deterministic order. Holding the lock record of a
// key in a branch serializes every writer of that logical row in that branch,
// whether the row currently lives in the branch or is inherited, without
// touching ancestor rows (so other branches are never blocked).
func (s *Session) lockKeys(t *catalog.Table, keys []key) error {
	if len(keys) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var enc []string
	if err := s.warmWeights(t, keys); err != nil {
		return err
	}
	for _, k := range keys {
		h := hex.EncodeToString([]byte(s.kid(t, k)))
		if !seen[h] {
			seen[h] = true
			enc = append(enc, h)
		}
	}
	sort.Strings(enc)
	for i := 0; i < len(enc); i += 500 {
		j := min(i+500, len(enc))
		var vals []string
		for _, h := range enc[i:j] {
			vals = append(vals, fmt.Sprintf("(%d, %d, X'%s')", t.ID, s.branch.ID, h))
		}
		sql := fmt.Sprintf("INSERT INTO %s (table_id, branch_id, lock_key) VALUES %s AS `_bm_new` ON DUPLICATE KEY UPDATE lock_key = `_bm_new`.lock_key",
			s.p.cat.T(catalog.LocksTable), strings.Join(vals, ", "))
		if _, err := s.exec(sql, false); err != nil {
			return err
		}
	}
	return nil
}

// lockKeysShared takes shared locks (FOR SHARE): lock records are created,
// if missing, on a separate autocommit connection (an INSERT inside the
// transaction would lock them exclusively), then read FOR SHARE. A record
// purged in between is created again.
func (s *Session) lockKeysShared(t *catalog.Table, keys []key) error {
	seen := map[string]bool{}
	var enc []string
	if err := s.warmWeights(t, keys); err != nil {
		return err
	}
	for _, k := range keys {
		h := hex.EncodeToString([]byte(s.kid(t, k)))
		if !seen[h] {
			seen[h] = true
			enc = append(enc, h)
		}
	}
	sort.Strings(enc)
	for i := 0; i < len(enc); i += 500 {
		chunk := enc[i:min(i+500, len(enc))]
		for attempt := 0; ; attempt++ {
			var vals, ks []string
			for _, h := range chunk {
				vals = append(vals, fmt.Sprintf("(%d, %d, X'%s')", t.ID, s.branch.ID, h))
				ks = append(ks, "X'"+h+"'")
			}
			if err := s.p.sideExec(fmt.Sprintf("INSERT IGNORE INTO %s (table_id, branch_id, lock_key) VALUES %s",
				s.p.cat.T(catalog.LocksTable), strings.Join(vals, ", "))); err != nil {
				return err
			}
			r, err := s.exec(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE table_id = %d AND branch_id = %d AND lock_key IN (%s) FOR SHARE",
				s.p.cat.T(catalog.LocksTable), t.ID, s.branch.ID, strings.Join(ks, ", ")), false)
			if err != nil {
				return err
			}
			n, _ := r.GetInt(0, 0)
			if int(n) == len(chunk) || attempt >= 5 {
				break
			}
		}
	}
	return nil
}

func restoreOpt(x *rewrite.Ctx, prefix string, n ast.Node) (string, error) {
	if n == nil || reflect.ValueOf(n).IsNil() {
		return "", nil
	}
	sql, err := x.Restore(n)
	if err != nil {
		return "", err
	}
	return prefix + sql, nil
}

func tableSourceOf(refs *ast.TableRefsClause) (*ast.TableSource, *ast.TableName) {
	if refs == nil || refs.TableRefs == nil || refs.TableRefs.Right != nil {
		return nil, nil
	}
	ts, ok := refs.TableRefs.Left.(*ast.TableSource)
	if !ok {
		return nil, nil
	}
	tn, _ := ts.Source.(*ast.TableName)
	return ts, tn
}

func aliasOf(ts *ast.TableSource, tn *ast.TableName) string {
	if ts.AsName.O != "" {
		return ts.AsName.O
	}
	return tn.Name.O
}

// directManaged reports whether a managed table appears directly (not in a
// subquery) in a FROM/JOIN tree.
func directManaged(x *rewrite.Ctx, n ast.ResultSetNode) bool {
	switch v := n.(type) {
	case *ast.Join:
		return directManaged(x, v.Left) || (v.Right != nil && directManaged(x, v.Right))
	case *ast.TableSource:
		if tn, ok := v.Source.(*ast.TableName); ok {
			return x.ManagedTable(tn) != nil
		}
	}
	return false
}

// candidates finds the keys of currently visible rows matching the statement.
func (s *Session) candidates(x *rewrite.Ctx, t *catalog.Table, alias, where, order, limit string) ([]key, error) {
	var cols []string
	for _, p := range t.PK {
		cols = append(cols, q(alias)+"."+q(p))
	}
	sql := fmt.Sprintf("SELECT %s FROM %s AS %s%s%s%s", strings.Join(cols, ", "), q(t.Name), q(alias), where, order, limit)
	return s.queryKeys(x, sql)
}

// copyUp materializes the visible version of each key into the current
// branch as an uncommitted row (revision = txTemp), unless the visible version
// already is our own uncommitted row. Afterwards the statement can be applied
// natively to those rows, which preserves MySQL's own UPDATE semantics
// (left-to-right assignment, matched/changed counts, type conversion, errors).
func (s *Session) copyUp(x *rewrite.Ctx, t *catalog.Table, alias string, keys []key, whereAnd string) error {
	cols := t.Columns
	if t.HiddenKey() {
		cols = append([]string{catalog.HiddenPK}, cols...)
	}
	var src []string
	for _, c := range cols {
		src = append(src, q(alias)+"."+q(c))
	}
	var dst []string
	for _, c := range cols {
		dst = append(dst, q(c))
	}
	sql := fmt.Sprintf("INSERT INTO %s (%s, %s, %s, %s) SELECT %s, %d, %d, 0 FROM %s AS %s WHERE %s AND NOT (%s.`_bm_branch` = %d AND %s.`_bm_rev` = %d)%s",
		q(t.Name), strings.Join(dst, ", "), q(catalog.ColBranch), q(catalog.ColRevision), q(catalog.ColDeleted),
		strings.Join(src, ", "), s.branch.ID, s.txTemp, rewrite.MetaViewName, q(alias),
		s.inList(t, alias, keys), q(alias), s.branch.ID, q(alias), s.txTemp, whereAnd)
	x.MetaTable = t
	defer func() { x.MetaTable = nil }()
	st, err := x.ParseOne(sql)
	if err != nil {
		return fmt.Errorf("internal: %w (%s)", err, sql)
	}
	if _, err := x.Rewrite(st); err != nil {
		return err
	}
	out, err := x.Restore(st)
	if err != nil {
		return err
	}
	_, err = s.exec(out, false)
	return err
}

// nativeOnOwnRows runs an UPDATE restricted to this transaction's rows.
func (s *Session) nativeOnOwnRows(x *rewrite.Ctx, t *catalog.Table, alias, ignore, set string, keys []key, whereAnd, order, limit string) (*mysql.Result, error) {
	a := q(alias)
	sql := fmt.Sprintf("UPDATE %s%s AS %s SET %s WHERE %s.%s = %d AND %s.%s = %d AND %s.%s = 0 AND %s%s%s%s",
		ignore, q(t.Name), a, set,
		a, q(catalog.ColBranch), s.branch.ID, a, q(catalog.ColRevision), s.txTemp, a, q(catalog.ColDeleted),
		s.inList(t, alias, keys), whereAnd, order, limit)
	st, err := x.ParseOne(sql)
	if err != nil {
		return nil, fmt.Errorf("internal: %w (%s)", err, sql)
	}
	up := st.(*ast.UpdateStmt)
	target, _ := tableSourceOf(up.TableRefs)
	if _, err := x.Rewrite(st, target); err != nil {
		return nil, err
	}
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	return s.execMain(out, false)
}

// ---------------------------------------------------------------------------
// SELECT

func (s *Session) doSelect(x *rewrite.Ctx, st ast.StmtNode, sql string, args []any, binary bool) (*mysql.Result, error) {
	if sel, ok := st.(*ast.SelectStmt); ok && sel.LockInfo != nil && sel.LockInfo.LockType != ast.SelectLockNone && sel.From != nil {
		ts, tn := tableSourceOf(sel.From)
		var t *catalog.Table
		if tn != nil {
			t = x.ManagedTable(tn)
		}
		if t != nil {
			if shared, skip, ok := nonBlockingLock(sel.LockInfo.LockType); ok {
				// Also under autocommit: the rows locked by others are
				// skipped (or refused) even though our locks end with the
				// statement.
				if err := s.lockForSelectNonBlocking(x, sel, t, aliasOf(ts, tn), shared, skip); err != nil {
					return nil, err
				}
			} else if lt := sel.LockInfo.LockType; lt != ast.SelectLockForUpdate && lt != ast.SelectLockForShare {
				return nil, rewrite.Unsupported("FOR UPDATE WAIT n on branched tables")
			} else if s.inTx {
				if err := s.lockForSelect(x, sel, t, aliasOf(ts, tn)); err != nil {
					return nil, err
				}
			}
			// Locks are held on logical lock records; the read itself is a
			// plain READ COMMITTED read issued after the locks were granted.
			sel.LockInfo = nil
		} else if directManaged(x, sel.From.TableRefs) {
			return nil, rewrite.Unsupported("SELECT ... FOR UPDATE/SHARE over joins involving branched tables")
		}
	}
	return s.generic(x, st, sql, args, binary)
}

func (s *Session) lockForSelect(x *rewrite.Ctx, sel *ast.SelectStmt, t *catalog.Table, alias string) error {
	where, err := restoreOpt(x, " WHERE ", sel.Where)
	if err != nil {
		return err
	}
	order, limit := "", ""
	if sel.GroupBy == nil && sel.Having == nil && !sel.Distinct {
		if order, err = restoreOpt(x, " ", sel.OrderBy); err != nil {
			return err
		}
		if limit, err = restoreOpt(x, " ", sel.Limit); err != nil {
			return err
		}
	}
	keys, err := s.candidates(x, t, alias, where, order, limit)
	if err != nil {
		return err
	}
	// A primary-key equality also locks a key that does not exist (yet), so a
	// concurrent INSERT of that key waits, like InnoDB's lock on a unique
	// index lookup.
	point := pointKeyFromWhere(sel.Where, t, alias)
	if point != nil {
		keys = append(keys, point)
	}
	lock := s.lockKeys
	if sel.LockInfo.LockType == ast.SelectLockForShare {
		lock = s.lockKeysShared
	}
	if err := lock(t, keys); err != nil {
		return err
	}
	// In REPEATABLE READ the range stays locked (gap/next-key locks); a
	// primary-key equality is covered by the key lock alone, as in InnoDB.
	// Registered once the key locks are held, so a transaction still queued
	// for a key never owns a range.
	if s.rangeLocking() && point == nil {
		return s.lockRange(t, alias, sel.Where, x)
	}
	return nil
}

func pointKeyFromWhere(where ast.ExprNode, t *catalog.Table, alias string) key {
	if where == nil {
		return nil
	}
	k := make(key, len(t.PK))
	found := 0
	for _, c := range rewrite.Conjuncts(where) {
		col, val := rewrite.EqualityConst(c)
		if col == nil || (col.Table.O != "" && !strings.EqualFold(col.Table.O, alias)) {
			continue
		}
		i := t.PKIndex(col.Name.O)
		if i < 0 || k[i] != "" {
			continue
		}
		v, _ := rewrite.ConstValue(val)
		s, err := canonicalKey(v, t.PKKind[i])
		if err != nil {
			return nil
		}
		k[i] = s
		found++
	}
	if found != len(t.PK) {
		return nil
	}
	return k
}

// ---------------------------------------------------------------------------
// UPDATE / DELETE

func (s *Session) doUpdate(x *rewrite.Ctx, n *ast.UpdateStmt, sql string, args []any) (*mysql.Result, error) {
	ts, tn := tableSourceOf(n.TableRefs)
	if tn == nil || n.MultipleTable {
		if n.TableRefs != nil && directManaged(x, n.TableRefs.TableRefs) {
			return s.doUpdateMulti(x, n)
		}
		return s.generic(x, n, sql, args, false)
	}
	t := x.ManagedTable(tn)
	if t == nil {
		return s.generic(x, n, sql, args, false)
	}
	if n.With != nil {
		return nil, rewrite.Unsupported("WITH ... UPDATE on branched tables")
	}
	alias := aliasOf(ts, tn)
	if err := s.safeUpdate(t, n.Where, n.Limit); err != nil {
		return nil, err
	}
	nodes := []ast.Node{n.Where}
	for _, a := range n.List {
		nodes = append(nodes, a.Expr)
	}
	if err := selfReference(t, alias, nodes...); err != nil {
		return nil, err
	}
	for _, a := range n.List {
		if t.PKIndex(a.Column.Name.O) >= 0 {
			return s.doUpdateKeys(x, n, t, alias)
		}
	}
	var sets []string
	for _, a := range n.List {
		c := a.Column
		if c.Table.O != "" && !strings.EqualFold(c.Table.O, alias) {
			// A single-table UPDATE has no other table.
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s.%s' in 'field list'", c.Table.O, c.Name.O))
		}
		if catalog.IsMetaColumn(c.Name.O) || !t.HasColumn(c.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
		}
		if err := checkNoMetaRefs(a.Expr, alias); err != nil {
			return nil, err
		}
		as, err := x.Restore(a)
		if err != nil {
			return nil, err
		}
		sets = append(sets, as)
	}
	ignore := ""
	if n.IgnoreErr {
		ignore = "IGNORE "
	}
	assigned := map[string]bool{}
	for _, a := range n.List {
		assigned[strings.ToLower(a.Column.Name.O)] = true
	}
	var chk writeChecks
	for _, u := range t.Uniques {
		if u.TouchedBy(assigned) {
			chk.uniques = append(chk.uniques, u)
		}
	}
	for _, f := range t.FKs {
		for _, c := range f.Cols {
			if assigned[strings.ToLower(c)] {
				chk.childFKs = append(chk.childFKs, f)
				break
			}
		}
	}
	for _, ref := range s.p.cat.Children(t.Name) {
		for _, c := range ref.FK.ParentCols {
			if assigned[strings.ToLower(c)] && s.fkChecks {
				return nil, rewrite.Unsupported("updating columns of a branched table that a foreign key references")
			}
		}
	}
	return s.updateLike(x, t, alias, n.Where, n.Order, n.Limit, ignore, strings.Join(sets, ", "), chk)
}

func (s *Session) doDelete(x *rewrite.Ctx, n *ast.DeleteStmt, sql string, args []any) (*mysql.Result, error) {
	ts, tn := tableSourceOf(n.TableRefs)
	if tn == nil || n.IsMultiTable {
		if n.TableRefs != nil && directManaged(x, n.TableRefs.TableRefs) {
			return s.doDeleteMulti(x, n)
		}
		return s.generic(x, n, sql, args, false)
	}
	t := x.ManagedTable(tn)
	if t == nil {
		return s.generic(x, n, sql, args, false)
	}
	if n.With != nil {
		return nil, rewrite.Unsupported("WITH ... DELETE on branched tables")
	}
	alias := aliasOf(ts, tn)
	if err := s.safeUpdate(t, n.Where, n.Limit); err != nil {
		return nil, err
	}
	if err := selfReference(t, alias, n.Where); err != nil {
		return nil, err
	}
	ignore := ""
	if n.IgnoreErr {
		ignore = "IGNORE "
	}
	// A delete is an update that writes a tombstone.
	return s.updateLike(x, t, alias, n.Where, n.Order, n.Limit, ignore, fmt.Sprintf("%s.%s = 1", q(alias), q(catalog.ColDeleted)), writeChecks{parent: true})
}

func (s *Session) updateLike(x *rewrite.Ctx, t *catalog.Table, alias string, whereN ast.ExprNode, orderN *ast.OrderByClause, limitN *ast.Limit, ignore, set string, chk writeChecks) (*mysql.Result, error) {
	where, err := restoreOpt(x, " WHERE ", whereN)
	if err != nil {
		return nil, err
	}
	whereAnd := ""
	if whereN != nil {
		w, _ := x.Restore(whereN)
		whereAnd = " AND (" + w + ")"
	}
	order, err := restoreOpt(x, " ", orderN)
	if err != nil {
		return nil, err
	}
	limit, err := restoreOpt(x, " ", limitN)
	if err != nil {
		return nil, err
	}
	return s.writeTx(func() (*mysql.Result, error) {
		rangeLock := func() error {
			if s.rangeLocking() && pointKeyFromWhere(whereN, t, alias) == nil {
				return s.lockRange(t, alias, whereN, x)
			}
			return nil
		}
		// 1. which logical rows does the statement address (latest committed
		//    state + own writes)?
		keys, err := s.candidates(x, t, alias, where, order, limit)
		if err != nil {
			return nil, err
		}
		if len(keys) == 0 {
			return &mysql.Result{}, rangeLock() // an empty range stays empty
		}
		// 2. serialize with other writers of those rows in this branch; in
		//    REPEATABLE READ also lock the range (after the keys are held).
		if err := s.lockKeys(t, keys); err != nil {
			return nil, err
		}
		if err := rangeLock(); err != nil {
			return nil, err
		}
		s.txWrites[t.Name] = t
		// 3. re-read after the lock (READ COMMITTED sees the winner's commit)
		//    and copy the visible versions into this branch.
		if err := s.copyUp(x, t, alias, keys, whereAnd); err != nil {
			return nil, err
		}
		// 4. apply the statement natively to our own rows; WHERE is
		//    re-evaluated, like InnoDB's semi-consistent read.
		r, err := s.nativeOnOwnRows(x, t, alias, ignore, set, keys, whereAnd, order, limit)
		if err != nil {
			return nil, err
		}
		// 5. logical constraints the statement may have violated.
		if err := s.checkUniques(x, t, chk.uniques, ignore != ""); err != nil {
			return nil, err
		}
		if err := s.checkChildFKs(x, t, chk.childFKs); err != nil {
			return nil, err
		}
		if chk.parent {
			if err := s.checkParentFKs(x, t); err != nil {
				return nil, err
			}
		}
		return r, nil
	})
}

func checkNoMetaRefs(e ast.Node, alias string) error {
	var bad string
	e.Accept(&colVisitor{fn: func(c *ast.ColumnName) {
		if catalog.IsMetaColumn(c.Name.O) && (c.Table.O == "" || strings.EqualFold(c.Table.O, alias)) {
			bad = c.Name.O
		}
	}})
	if bad != "" {
		return mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", bad))
	}
	return nil
}

type colVisitor struct{ fn func(*ast.ColumnName) }

func (v *colVisitor) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		return n, true
	}
	if c, ok := n.(*ast.ColumnName); ok {
		v.fn(c)
	}
	return n, false
}
func (v *colVisitor) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// ---------------------------------------------------------------------------
// INSERT

func (s *Session) insertTarget(x *rewrite.Ctx, n *ast.InsertStmt) *catalog.Table {
	_, tn := tableSourceOf(n.Table)
	if tn == nil {
		return nil
	}
	return x.ManagedTable(tn)
}

func dupError(t *catalog.Table, k key) error {
	return &mysql.MyError{Code: mysql.ER_DUP_ENTRY, State: "23000",
		Message: fmt.Sprintf("Duplicate entry '%s' for key '%s.PRIMARY'", strings.Join(k, "-"), t.Name)}
}

func isAutoValue(e ast.ExprNode) bool {
	if _, ok := e.(*ast.DefaultExpr); ok {
		return true
	}
	v, ok := rewrite.ConstValue(e)
	if !ok {
		return false
	}
	switch x := v.(type) {
	case nil:
		return true
	case int64:
		return x == 0
	case uint64:
		return x == 0
	}
	return false
}

// canonicalKey converts a literal to the text form MySQL returns for the
// column, so keys from INSERT literals and from SELECT results compare equal.
func canonicalKey(v any, k catalog.KeyKind) (string, error) {
	var s string
	switch x := v.(type) {
	case int64:
		s = strconv.FormatInt(x, 10)
	case uint64:
		s = strconv.FormatUint(x, 10)
	case float64:
		if k == catalog.KeyString || x != math.Trunc(x) {
			return "", fmt.Errorf("unsupported")
		}
		s = strconv.FormatFloat(x, 'f', 0, 64)
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		// Hex and bit literals (0x80, b'101'): a byte string, which a
		// numeric column receives as a big-endian integer.
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
			b := rv.Bytes()
			if k == catalog.KeyString {
				s = string(b)
				break
			}
			if len(b) > 8 {
				return "", fmt.Errorf("unsupported")
			}
			var u uint64
			for _, c := range b {
				u = u<<8 | uint64(c)
			}
			s = strconv.FormatUint(u, 10)
			break
		}
		if st, ok := v.(fmt.Stringer); ok {
			s = st.String()
		} else {
			return "", fmt.Errorf("unsupported key literal %T", v)
		}
	}
	switch k {
	case catalog.KeyInt:
		i, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(i, 10), nil
	case catalog.KeyUint:
		u, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return "", err
		}
		return strconv.FormatUint(u, 10), nil
	}
	return s, nil
}

func (s *Session) doInsert(x *rewrite.Ctx, n *ast.InsertStmt, t *catalog.Table) (*mysql.Result, error) {
	if len(n.PartitionNames) > 0 {
		return nil, rewrite.Unsupported("PARTITION selection on branched tables")
	}
	seenCol := map[string]bool{}
	for _, c := range n.Columns {
		if catalog.IsMetaColumn(c.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
		}
		if seenCol[c.Name.L] {
			return nil, mysql.NewError(1110, fmt.Sprintf("Column '%s' specified twice", c.Name.O))
		}
		seenCol[c.Name.L] = true
	}
	for _, a := range n.OnDuplicate {
		if catalog.IsMetaColumn(a.Column.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", a.Column.Name.O))
		}
		if err := checkNoMetaRefs(a.Expr, t.Name); err != nil {
			return nil, err
		}
		for _, ref := range s.p.cat.Children(t.Name) {
			for _, c := range ref.FK.ParentCols {
				if strings.EqualFold(c, a.Column.Name.O) && s.fkChecks {
					return nil, rewrite.Unsupported("updating columns of a branched table that a foreign key references")
				}
			}
		}
	}
	upsert := len(n.OnDuplicate) > 0
	if upsert && n.Select != nil {
		if err := s.ambiguousUpsert(x, n, t); err != nil {
			return nil, err
		}
	}
	if n.Select == nil {
		var exprs []ast.Node
		for _, row := range n.Lists {
			for _, e := range row {
				exprs = append(exprs, e)
			}
		}
		if err := selfReference(t, t.Name, exprs...); err != nil {
			return nil, err
		}
	}
	for _, a := range n.OnDuplicate {
		if t.PKIndex(a.Column.Name.O) >= 0 || (n.Select != nil && len(sourceRefs(a.Expr, t)) > 0) {
			return s.writeTx(func() (*mysql.Result, error) { return s.upsertMovingKeys(x, n, t) })
		}
	}
	// Fast path: INSERT ... SELECT that generates every key (AUTO_INCREMENT
	// column omitted) needs no per-row key handling.
	if n.Select != nil && !upsert && !n.IsReplace && t.AutoInc != "" && len(t.PK) == 1 && strings.EqualFold(t.PK[0], t.AutoInc) && len(n.Columns) > 0 {
		omitted := true
		for _, c := range n.Columns {
			if strings.EqualFold(c.Name.O, t.AutoInc) {
				omitted = false
			}
		}
		if omitted {
			return s.insertSelectAuto(x, n, t)
		}
	}
	return s.writeTx(func() (*mysql.Result, error) { return s.insertRows(x, n, t) })
}

func (s *Session) insertSelectAuto(x *rewrite.Ctx, n *ast.InsertStmt, t *catalog.Table) (*mysql.Result, error) {
	ignore := ""
	if n.IgnoreErr {
		ignore = "IGNORE "
	}
	return s.writeTx(func() (*mysql.Result, error) {
		// The source becomes a derived table: its columns need unique names.
		if sel, ok := n.Select.(*ast.SelectStmt); ok && sel.Fields != nil {
			for i, f := range sel.Fields.Fields {
				if f.WildCard == nil {
					f.AsName = ast.NewCIStr(fmt.Sprintf("_bm_c%d", i))
				}
			}
		}
		if _, err := x.Rewrite(n.Select); err != nil {
			return nil, err
		}
		src, err := x.Restore(n.Select)
		if err != nil {
			return nil, err
		}
		var qc []string
		for _, c := range n.Columns {
			qc = append(qc, q(c.Name.O))
		}
		sql := fmt.Sprintf("INSERT %sINTO %s (%s, %s, %s, %s) SELECT `_bm_src`.*, %d, %d, 0 FROM (%s) AS `_bm_src`",
			ignore, q(t.Name), strings.Join(qc, ", "), q(catalog.ColBranch), q(catalog.ColRevision), q(catalog.ColDeleted),
			s.branch.ID, s.txTemp, src)
		s.txWrites[t.Name] = t
		r, err := s.execMain(sql, false)
		if err != nil {
			return nil, err
		}
		if err := s.checkUniques(x, t, t.Uniques, n.IgnoreErr); err != nil {
			return nil, err
		}
		return r, s.checkChildFKs(x, t, t.FKs)
	})
}

// evalExpr evaluates a constant expression once (UUID(), NOW(), ? + 1, a
// scalar subquery over branched tables...) and returns it as a literal.
func (s *Session) evalExpr(x *rewrite.Ctx, e ast.ExprNode) (ast.ExprNode, error) {
	bad := false
	e.Accept(&colVisitor{fn: func(*ast.ColumnName) { bad = true }})
	if bad {
		return nil, rewrite.Unsupported("primary key values computed from other columns in INSERT into branched tables")
	}
	txt, err := x.Restore(e)
	if err != nil {
		return nil, err
	}
	st, err := x.ParseOne("SELECT " + txt)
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
	r, err := s.exec(out, false)
	if err != nil {
		return nil, err
	}
	if null, _ := r.IsNull(0, 0); null {
		return ast.NewValueExpr(nil, "", ""), nil
	}
	v, _ := r.GetString(0, 0)
	return ast.NewValueExpr(v, "", ""), nil
}

// materializeSelect runs the (rewritten) SELECT of an INSERT ... SELECT and
// turns its rows into a VALUES list, so they take the per-row key path.
func (s *Session) materializeSelect(x *rewrite.Ctx, n *ast.InsertStmt) error {
	if _, err := x.Rewrite(n.Select); err != nil {
		return err
	}
	src, err := x.Restore(n.Select)
	if err != nil {
		return err
	}
	r, err := s.exec(src, false)
	if err != nil {
		return err
	}
	s.collectWarnings(r)
	n.Lists = nil
	for i := 0; i < r.RowNumber(); i++ {
		var row []ast.ExprNode
		for j := 0; j < r.ColumnNumber(); j++ {
			if null, _ := r.IsNull(i, j); null {
				row = append(row, ast.NewValueExpr(nil, "", ""))
				continue
			}
			v, _ := r.GetString(i, j)
			row = append(row, ast.NewValueExpr(v, "", ""))
		}
		n.Lists = append(n.Lists, row)
	}
	n.Select = nil
	return nil
}

// insertRows is the general INSERT / INSERT IGNORE / INSERT ... ON DUPLICATE
// KEY UPDATE / REPLACE path, run inside writeTx.
func (s *Session) insertRows(x *rewrite.Ctx, n *ast.InsertStmt, t *catalog.Table) (*mysql.Result, error) {
	upsert := len(n.OnDuplicate) > 0
	fromSelect := n.Select != nil
	if n.Select != nil {
		if err := s.materializeSelect(x, n); err != nil {
			return nil, err
		}
		if len(n.Lists) == 0 {
			return &mysql.Result{}, nil
		}
	}
	// INSERT INTO t () VALUES (), ...: no columns, every column defaulted.
	allDefaults := len(n.Columns) == 0 && len(n.Lists) > 0
	for _, row := range n.Lists {
		allDefaults = allDefaults && len(row) == 0
	}
	if len(n.Columns) == 0 && !allDefaults {
		for _, c := range t.Columns {
			n.Columns = append(n.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
		}
	}
	colIdx := func(name string) int {
		for j, c := range n.Columns {
			if strings.EqualFold(c.Name.O, name) {
				return j
			}
		}
		return -1
	}
	for r, row := range n.Lists {
		if len(row) != len(n.Columns) {
			return nil, mysql.NewDefaultError(mysql.ER_WRONG_VALUE_COUNT_ON_ROW, r+1)
		}
	}

	// 1. primary key of each row (nil: generated by AUTO_INCREMENT)
	rowKey := func(row []ast.ExprNode) (key, error) {
		k := key{}
		for i, p := range t.PK {
			idx := colIdx(p)
			var e ast.ExprNode
			if idx >= 0 {
				e = row[idx]
			}
			if strings.EqualFold(p, t.AutoInc) && (e == nil || isAutoValue(e)) {
				return nil, nil
			}
			if _, isDefault := e.(*ast.DefaultExpr); e == nil || isDefault {
				if i < len(t.PKNoDefault) && t.PKNoDefault[i] {
					if !fromSelect && strings.Contains(s.sqlMode, "STRICT_") && !n.IgnoreErr {
						return nil, mysql.NewError(1364, fmt.Sprintf("Field '%s' doesn't have a default value", p))
					}
					// No default: MySQL inserts the type's implicit default.
					implicit := ""
					if t.PKKind[i] != catalog.KeyString {
						implicit = "0"
					}
					k = append(k, implicit)
					continue
				}
				if i >= len(t.PKDefault) || t.PKDefault[i] == nil {
					return nil, rewrite.Unsupported(fmt.Sprintf("omitting primary key column '%s' (no literal default) in INSERT into a branched table", p))
				}
				cs, err := canonicalKey(*t.PKDefault[i], t.PKKind[i])
				if err != nil {
					return nil, rewrite.Unsupported(fmt.Sprintf("primary key default %q for column '%s'", *t.PKDefault[i], p))
				}
				k = append(k, cs)
				continue
			}
			if !rewrite.IsConst(e) {
				lit, err := s.evalExpr(x, e)
				if err != nil {
					return nil, err
				}
				row[idx] = lit
				e = lit
			}
			v, _ := rewrite.ConstValue(e)
			if v == nil {
				return nil, mysql.NewError(1048, fmt.Sprintf("Column '%s' cannot be null", p))
			}
			cs, err := canonicalKey(v, t.PKKind[i])
			if errors.Is(err, strconv.ErrRange) {
				return nil, mysql.NewError(1264, fmt.Sprintf("Out of range value for column '%s' at row 1", p))
			}
			if err != nil {
				return nil, rewrite.Unsupported(fmt.Sprintf("primary key value %v for column '%s'", v, p))
			}
			k = append(k, cs)
		}
		return k, nil
	}
	// uniqueMatch: the visible row (other than pk) holding row's value of u.
	uniqueMatch := func(u *catalog.UniqueKey, row []ast.ExprNode) (key, error) {
		var conds []string
		for _, c := range u.Cols {
			idx := colIdx(c)
			if idx < 0 {
				return nil, nil // defaulted: not checked up front
			}
			e := row[idx]
			if v, ok := rewrite.ConstValue(e); ok && v == nil {
				return nil, nil // NULL never conflicts
			}
			if _, isDefault := e.(*ast.DefaultExpr); isDefault {
				return nil, nil
			}
			txt, err := x.Restore(e)
			if err != nil {
				return nil, err
			}
			conds = append(conds, fmt.Sprintf("`_bm_u`.%s = (%s)", q(c), txt))
		}
		keys, err := s.candidates(x, t, "_bm_u", " WHERE "+strings.Join(conds, " AND "), "", " LIMIT 1")
		if err != nil || len(keys) == 0 {
			return nil, err
		}
		return keys[0], nil
	}

	keys := make([]key, len(n.Lists))
	for r, row := range n.Lists {
		k, err := rowKey(row)
		if err != nil {
			return nil, err
		}
		keys[r] = k
	}
	// An upsert whose rows collide with each other: MySQL applies the rows
	// one by one (a later row updates the row an earlier one inserted), so
	// run it that way.
	if upsert && len(n.Lists) > 1 && s.rowsCollide(t, n, keys, colIdx) {
		return s.upsertMovingKeys(x, n, t)
	}

	// 2. what each row conflicts with: its key, then each UNIQUE key in order
	var lockSet []key
	for _, k := range keys {
		if k != nil {
			lockSet = append(lockSet, k)
		}
	}
	if err := s.lockKeys(t, lockSet); err != nil {
		return nil, err
	}
	visible := map[string]bool{}
	if len(lockSet) > 0 {
		existing, err := s.candidates(x, t, "_bm_e", " WHERE "+s.inList(t, "_bm_e", lockSet), "", "")
		if err != nil {
			return nil, err
		}
		if err := s.warmWeights(t, existing); err != nil {
			return nil, err
		}
		for _, k := range existing {
			visible[s.kid(t, k)] = true
		}
	}
	keep := make([]bool, len(n.Lists))
	var updateKeys, replaceKeys []key
	seen := map[string]bool{}
	replaced := map[string]int{}
	var deleted uint64
	for r, row := range n.Lists {
		keep[r] = true
		k := keys[r]
		if n.IsReplace && k != nil {
			// The same key twice in one REPLACE: MySQL deletes the first new
			// row again (1 insert + 1 delete) and inserts the second.
			if prev, ok := replaced[s.kid(t, k)]; ok {
				keep[prev] = false
				deleted += 2
			}
			replaced[s.kid(t, k)] = r
		}
		var conflicts []key
		if k != nil && visible[s.kid(t, k)] {
			conflicts = append(conflicts, k)
		}
		if upsert || n.IsReplace || n.IgnoreErr {
			for _, u := range t.Uniques {
				if upsert && len(conflicts) > 0 {
					break // MySQL updates the first conflicting row
				}
				m, err := uniqueMatch(u, row)
				if err != nil {
					return nil, err
				}
				if m != nil && (k == nil || s.kid(t, m) != s.kid(t, k)) {
					conflicts = append(conflicts, m)
				}
			}
		}
		if k != nil && !upsert && !n.IsReplace {
			if seen[s.kid(t, k)] {
				conflicts = append(conflicts, k) // same key twice in one statement
			}
			seen[s.kid(t, k)] = true
		}
		switch {
		case len(conflicts) == 0:
		case upsert:
			target := conflicts[0]
			if k == nil || s.kid(t, target) != s.kid(t, k) {
				// Conflict on a UNIQUE key: aim the row at that row's key, so
				// the native ON DUPLICATE KEY UPDATE fires on it.
				for i, p := range t.PK {
					idx := colIdx(p)
					if idx < 0 {
						n.Columns = append(n.Columns, &ast.ColumnName{Name: ast.NewCIStr(p)})
						for rr := range n.Lists {
							n.Lists[rr] = append(n.Lists[rr], ast.NewValueExpr(nil, "", ""))
						}
						idx = len(n.Columns) - 1
						row = n.Lists[r]
					}
					row[idx] = ast.NewValueExpr(target[i], "", "")
				}
				keys[r] = target
			}
			updateKeys = append(updateKeys, target)
		case n.IsReplace:
			replaceKeys = append(replaceKeys, conflicts...)
		case n.IgnoreErr:
			keep[r] = false
			// MySQL reports each skipped row as a warning.
			var me error
			if s.kid(t, conflicts[0]) == s.kid(t, keys[r]) || keys[r] == nil {
				me = dupError(t, conflicts[0])
			} else {
				me = s.uniqueDupError(x, t, row, colIdx)
			}
			e := me.(*mysql.MyError)
			s.extraWarnings = append(s.extraWarnings, warning{"Warning", int64(e.Code), e.Message})
		default:
			if s.kid(t, conflicts[0]) == s.kid(t, keys[r]) || keys[r] == nil {
				return nil, dupError(t, conflicts[0])
			}
			return nil, s.uniqueDupError(x, t, row, colIdx)
		}
	}
	var extra []key
	extra = append(extra, updateKeys...)
	extra = append(extra, replaceKeys...)
	if err := s.lockKeys(t, extra); err != nil {
		return nil, err
	}
	s.txWrites[t.Name] = t

	// 3. REPLACE: tombstone every conflicting row first (that is a DELETE:
	// foreign keys referencing them are checked).
	if len(replaceKeys) > 0 {
		alias := t.Name
		if err := s.copyUp(x, t, alias, replaceKeys, ""); err != nil {
			return nil, err
		}
		r, err := s.nativeOnOwnRows(x, t, alias, "", fmt.Sprintf("%s.%s = 1", q(alias), q(catalog.ColDeleted)), replaceKeys, "", "", "")
		if err != nil {
			return nil, err
		}
		deleted += r.AffectedRows
		if err := s.checkParentFKs(x, t); err != nil {
			return nil, err
		}
	}
	// ON DUPLICATE KEY UPDATE: the rows to update become our own rows, so
	// MySQL's native upsert finds and updates them.
	if len(updateKeys) > 0 {
		if err := s.copyUp(x, t, t.Name, updateKeys, ""); err != nil {
			return nil, err
		}
	}
	// Our own uncommitted tombstones for the inserted keys would collide
	// physically; the new rows supersede them.
	var keyed []key
	for r, k := range keys {
		if k != nil && keep[r] {
			keyed = append(keyed, k)
		}
	}
	if len(keyed) > 0 {
		if _, err := s.exec(fmt.Sprintf("DELETE FROM %s WHERE %s = %d AND %s = %d AND %s = 1 AND %s",
			q(t.Name), q(catalog.ColBranch), s.branch.ID, q(catalog.ColRevision), s.txTemp, q(catalog.ColDeleted), s.inList(t, "", keyed)), false); err != nil {
			return nil, err
		}
	}

	// 4. the INSERT itself, natively
	var lists [][]ast.ExprNode
	for r, row := range n.Lists {
		if !keep[r] {
			continue
		}
		lists = append(lists, append(row, ast.NewValueExpr(s.branch.ID, "", ""), ast.NewValueExpr(s.txTemp, "", ""), ast.NewValueExpr(int64(0), "", "")))
	}
	if len(lists) == 0 {
		return &mysql.Result{AffectedRows: deleted}, nil
	}
	n.Columns = append(n.Columns, &ast.ColumnName{Name: ast.NewCIStr(catalog.ColBranch)},
		&ast.ColumnName{Name: ast.NewCIStr(catalog.ColRevision)}, &ast.ColumnName{Name: ast.NewCIStr(catalog.ColDeleted)})
	n.Lists = lists
	n.Setlist = false
	n.IsReplace = false
	if _, err := x.Rewrite(n); err != nil {
		return nil, err
	}
	out, err := x.Restore(n)
	if err != nil {
		return nil, err
	}
	r, err := s.execMain(out, false)
	if err != nil {
		return nil, err
	}
	r.AffectedRows += deleted
	if err := s.checkUniques(x, t, t.Uniques, n.IgnoreErr); err != nil {
		return nil, err
	}
	return r, s.checkChildFKs(x, t, t.FKs)
}

// uniqueDupError builds MySQL's duplicate-entry error for a row that
// conflicts on a UNIQUE key.
func (s *Session) uniqueDupError(x *rewrite.Ctx, t *catalog.Table, row []ast.ExprNode, colIdx func(string) int) error {
	for _, u := range t.Uniques {
		var vals []string
		ok := true
		for _, c := range u.Cols {
			idx := colIdx(c)
			if idx < 0 {
				ok = false
				break
			}
			v, isConst := rewrite.ConstValue(row[idx])
			if !isConst {
				ok = false
				break
			}
			vals = append(vals, fmt.Sprint(v))
		}
		if ok {
			return &mysql.MyError{Code: mysql.ER_DUP_ENTRY, State: "23000",
				Message: fmt.Sprintf("Duplicate entry '%s' for key '%s.%s'", strings.Join(vals, "-"), t.Name, u.Name)}
		}
	}
	return &mysql.MyError{Code: mysql.ER_DUP_ENTRY, State: "23000", Message: fmt.Sprintf("Duplicate entry for a unique key of '%s'", t.Name)}
}

// checkUniques enforces logical UNIQUE keys after the statement has written
// its rows (uncommitted, revision = txTemp). For each key: lock the values
// the transaction now holds (collation-aware, in this branch), then look for a
// visible row of a different logical key with the same value. Rows with a
// NULL in the key never conflict, as in MySQL. Checking after the write lets
// MySQL apply the column's type and collation to the stored values; the
// statement is rolled back by the caller's savepoint on a conflict.
//
// Unlike InnoDB, which checks row by row, the check runs once per statement,
// so an UPDATE that swaps two values in one statement succeeds.
func (s *Session) checkUniques(x *rewrite.Ctx, t *catalog.Table, uniques []*catalog.UniqueKey, ignore bool) error {
	const o = "`_bm_o`"
	own := fmt.Sprintf("%s.%s = %d AND %s.%s = %d AND %s.%s = 0", o, q(catalog.ColBranch), s.branch.ID,
		o, q(catalog.ColRevision), s.txTemp, o, q(catalog.ColDeleted))
	for _, u := range uniques {
		var notNull, canon, same, show []string
		for i, c := range u.Cols {
			notNull = append(notNull, fmt.Sprintf("%s.%s IS NOT NULL", o, q(c)))
			canon = append(canon, fmt.Sprintf(u.Canon[i], o+"."+q(c)))
			same = append(same, fmt.Sprintf("`_bm_v`.%s = %s.%s", q(c), o, q(c)))
			show = append(show, fmt.Sprintf("%s.%s", o, q(c)))
		}
		where := own + " AND " + strings.Join(notNull, " AND ")

		// 1. lock the values in this branch
		r, err := s.exec(fmt.Sprintf("SELECT DISTINCT %s FROM %s AS %s WHERE %s", strings.Join(canon, ", "), q(t.Name), o, where), false)
		if err != nil {
			return err
		}
		var keys []key
		for i := 0; i < r.RowNumber(); i++ {
			k := key{"\x00unique", u.Name}
			for j := range u.Cols {
				v, _ := r.GetString(i, j)
				k = append(k, v)
			}
			keys = append(keys, k)
		}
		if len(keys) == 0 {
			continue
		}
		if err := s.lockKeys(t, keys); err != nil {
			return err
		}

		// 2. another visible row with the same value?
		var differentPK []string
		for _, p := range t.PK {
			differentPK = append(differentPK, fmt.Sprintf("`_bm_v`.%s = %s.%s", q(p), o, q(p)))
		}
		sql := fmt.Sprintf("SELECT CONCAT_WS('-', %s) FROM %s AS %s WHERE %s AND EXISTS (SELECT 1 FROM %s AS `_bm_v` WHERE %s AND NOT (%s)) LIMIT 1",
			strings.Join(show, ", "), q(t.Name), o, where, q(t.Name), strings.Join(same, " AND "), strings.Join(differentPK, " AND "))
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
		r, err = s.exec(out, false)
		if err != nil {
			return err
		}
		if r.RowNumber() > 0 {
			if ignore {
				return rewrite.Unsupported("INSERT IGNORE / UPDATE IGNORE that would violate a logical UNIQUE key")
			}
			v, _ := r.GetString(0, 0)
			return &mysql.MyError{Code: mysql.ER_DUP_ENTRY, State: "23000",
				Message: fmt.Sprintf("Duplicate entry '%s' for key '%s.%s'", v, t.Name, u.Name)}
		}
	}
	return nil
}

// writeChecks lists the logical constraints a write must verify.
type writeChecks struct {
	uniques  []*catalog.UniqueKey
	childFKs []*catalog.ForeignKey // FKs of the written table whose columns may have changed
	parent   bool                  // rows were deleted: check FKs that reference this table
}

// ownRows is the WHERE clause selecting this transaction's uncommitted rows.
func (s *Session) ownRows(alias string, deleted int) string {
	return fmt.Sprintf("%s.%s = %d AND %s.%s = %d AND %s.%s = %d", alias, q(catalog.ColBranch), s.branch.ID,
		alias, q(catalog.ColRevision), s.txTemp, alias, q(catalog.ColDeleted), deleted)
}

// runCheck runs a generated SELECT whose outer table stays physical and whose
// other managed tables read through the branch; it reports the first row.
func (s *Session) runCheck(x *rewrite.Ctx, sql string) (string, bool, error) {
	st, err := x.ParseOne(sql)
	if err != nil {
		return "", false, fmt.Errorf("internal: %w (%s)", err, sql)
	}
	outer, _ := tableSourceOf(st.(*ast.SelectStmt).From)
	if _, err := x.Rewrite(st, outer); err != nil {
		return "", false, err
	}
	out, err := x.Restore(st)
	if err != nil {
		return "", false, err
	}
	r, err := s.exec(out, false)
	if err != nil || r.RowNumber() == 0 {
		return "", false, err
	}
	v, _ := r.GetString(0, 0)
	return v, true, nil
}

// lockReferenced locks, in the parent's lock namespace, the parent keys that
// the rows selected by `from`/`where` refer to through cols (mapped onto
// parentCols): the PK lock when the FK references the parent's primary key
// (the lock a parent DELETE takes), else the unique-value lock.
func (s *Session) lockReferenced(pt *catalog.Table, cols, parentCols []string, from, where string) error {
	const o = "`_bm_o`"
	byParent := map[string]string{}
	for i, pc := range parentCols {
		byParent[strings.ToLower(pc)] = cols[i]
	}
	var exprs []string
	var prefix key
	var kinds []catalog.KeyKind
	if strings.EqualFold(strings.Join(pt.PK, ","), strings.Join(parentCols, ",")) || sameSet(pt.PK, parentCols) {
		for i, p := range pt.PK {
			exprs = append(exprs, o+"."+q(byParent[strings.ToLower(p)]))
			kinds = append(kinds, pt.PKKind[i])
		}
	} else {
		var uk *catalog.UniqueKey
		for _, u := range pt.Uniques {
			if sameSet(u.Cols, parentCols) {
				uk = u
			}
		}
		if uk == nil {
			return fmt.Errorf("internal: no key of %s matches %v", pt.Name, parentCols)
		}
		prefix = key{"\x00unique", uk.Name}
		for i, c := range uk.Cols {
			exprs = append(exprs, fmt.Sprintf(uk.Canon[i], o+"."+q(byParent[strings.ToLower(c)])))
		}
	}
	r, err := s.exec(fmt.Sprintf("SELECT DISTINCT %s FROM %s WHERE %s", strings.Join(exprs, ", "), from, where), false)
	if err != nil {
		return err
	}
	var keys []key
	for i := 0; i < r.RowNumber(); i++ {
		k := append(key{}, prefix...)
		for j := range exprs {
			v, _ := r.GetString(i, j)
			if kinds != nil {
				if cv, err := canonicalKey(v, kinds[j]); err == nil {
					v = cv
				}
			}
			k = append(k, v)
		}
		keys = append(keys, k)
	}
	return s.lockKeys(pt, keys)
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := map[string]bool{}
	for _, x := range a {
		m[strings.ToLower(x)] = true
	}
	for _, x := range b {
		if !m[strings.ToLower(x)] {
			return false
		}
	}
	return true
}

// checkChildFKs: every row this transaction wrote with a non-NULL foreign key
// must find a visible parent. The parent key is locked first, with the lock a
// parent DELETE takes, so a concurrent delete either sees this row or this
// check sees the delete.
func (s *Session) checkChildFKs(x *rewrite.Ctx, t *catalog.Table, fks []*catalog.ForeignKey) error {
	if !s.fkChecks {
		return nil
	}
	const o = "`_bm_o`"
	for _, fk := range fks {
		pt := s.p.cat.Table(fk.Parent)
		if pt == nil {
			return fmt.Errorf("internal: parent %s of %s is not managed", fk.Parent, t.Name)
		}
		var notNull, match, show []string
		for i, c := range fk.Cols {
			notNull = append(notNull, fmt.Sprintf("%s.%s IS NOT NULL", o, q(c)))
			match = append(match, fmt.Sprintf("`_bm_p`.%s = %s.%s", q(fk.ParentCols[i]), o, q(c)))
			show = append(show, fmt.Sprintf("%s.%s", o, q(c)))
		}
		where := s.ownRows(o, 0) + " AND " + strings.Join(notNull, " AND ")
		from := q(t.Name) + " AS " + o
		if err := s.lockReferenced(pt, fk.Cols, fk.ParentCols, from, where); err != nil {
			return err
		}
		_, bad, err := s.runCheck(x, fmt.Sprintf("SELECT CONCAT_WS('-', %s) FROM %s WHERE %s AND NOT EXISTS (SELECT 1 FROM %s AS `_bm_p` WHERE %s) LIMIT 1",
			strings.Join(show, ", "), from, where, q(pt.Name), strings.Join(match, " AND ")))
		if err != nil {
			return err
		}
		if bad {
			return &mysql.MyError{Code: 1452, State: "23000", Message: "Cannot add or update a child row: a foreign key constraint fails (" + fk.Describe(s.p.cat.DB, t.Name) + ")"}
		}
	}
	return nil
}

// checkParentFKs applies the foreign keys that reference rows this
// transaction deleted (its tombstones): RESTRICT refuses while a visible child
// references them; CASCADE deletes those children (and, recursively, theirs);
// SET NULL clears their foreign-key columns.
func (s *Session) checkParentFKs(x *rewrite.Ctx, t *catalog.Table) error {
	return s.applyParentFKs(x, t, 0)
}

func (s *Session) applyParentFKs(x *rewrite.Ctx, t *catalog.Table, depth int) error {
	return s.applyParentFKsMode(x, t, depth, false)
}

// applyParentFKsMode: with keyUpdate the tombstones are primary keys moved by
// an UPDATE, so the foreign keys' ON UPDATE rule applies (RESTRICT, MySQL's
// default; other rules are refused).
func (s *Session) applyParentFKsMode(x *rewrite.Ctx, t *catalog.Table, depth int, keyUpdate bool) error {
	if !s.fkChecks {
		return nil
	}
	if depth > 15 {
		return mysql.NewError(3008, "Foreign key cascade delete/update exceeds max depth of 15.")
	}
	const o = "`_bm_o`"
	for _, ref := range s.p.cat.Children(t.Name) {
		where := s.ownRows(o, 1)
		from := q(t.Name) + " AS " + o
		// Deleted keys are PK-locked by the delete; a UNIQUE-key reference
		// also needs the unique-value lock children take.
		if !sameSet(t.PK, ref.FK.ParentCols) {
			if err := s.lockReferenced(t, ref.FK.ParentCols, ref.FK.ParentCols, from, where); err != nil {
				return err
			}
		}
		var match []string
		for i, c := range ref.FK.Cols {
			match = append(match, fmt.Sprintf("`_bm_c`.%s = %s.%s", q(c), o, q(ref.FK.ParentCols[i])))
		}
		if keyUpdate && ref.FK.OnUpdate != "" && ref.FK.OnUpdate != "RESTRICT" {
			if cascadableUpdate(t, ref) {
				continue // done by cascadeKeyMoves
			}
			return rewrite.Unsupported(fmt.Sprintf("changing a primary key referenced by foreign key %s with ON UPDATE %s", ref.FK.Name, ref.FK.OnUpdate))
		}
		if ref.FK.OnDelete == "RESTRICT" || keyUpdate {
			_, bad, err := s.runCheck(x, fmt.Sprintf("SELECT 1 FROM %s WHERE %s AND EXISTS (SELECT 1 FROM %s AS `_bm_c` WHERE %s) LIMIT 1",
				from, where, q(ref.Child.Name), strings.Join(match, " AND ")))
			if err != nil {
				return err
			}
			if bad {
				return &mysql.MyError{Code: 1451, State: "23000", Message: "Cannot delete or update a parent row: a foreign key constraint fails (" + ref.FK.Describe(s.p.cat.DB, ref.Child.Name) + ")"}
			}
			continue
		}
		// CASCADE / SET NULL: the visible children referencing deleted rows.
		child := ref.Child
		var pk []string
		for _, p := range child.PK {
			pk = append(pk, "`_bm_c`."+q(p))
		}
		keys, err := s.queryKeysSkipping(x, fmt.Sprintf("SELECT %s FROM %s AS `_bm_c` WHERE EXISTS (SELECT 1 FROM %s WHERE %s AND %s)",
			strings.Join(pk, ", "), q(child.Name), from, where, strings.Join(match, " AND ")), o)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			continue
		}
		if err := s.lockKeys(child, keys); err != nil {
			return err
		}
		s.txWrites[child.Name] = child
		if err := s.copyUp(x, child, child.Name, keys, ""); err != nil {
			return err
		}
		set := fmt.Sprintf("%s.%s = 1", q(child.Name), q(catalog.ColDeleted))
		if ref.FK.OnDelete == "SET NULL" {
			var sets []string
			for _, c := range ref.FK.Cols {
				sets = append(sets, fmt.Sprintf("%s.%s = NULL", q(child.Name), q(c)))
			}
			set = strings.Join(sets, ", ")
		}
		if _, err := s.nativeOnOwnRows(x, child, child.Name, "", set, keys, "", "", ""); err != nil {
			return err
		}
		if ref.FK.OnDelete == "CASCADE" {
			if err := s.applyParentFKs(x, child, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// queryKeysSkipping runs a generated key query in which the table source
// aliased skip stays physical.
func (s *Session) queryKeysSkipping(x *rewrite.Ctx, sql, skip string) ([]key, error) {
	st, err := x.ParseOne(sql)
	if err != nil {
		return nil, fmt.Errorf("internal: %w (%s)", err, sql)
	}
	var keep []*ast.TableSource
	st.Accept(&tsFinder{alias: strings.Trim(skip, "`"), found: &keep})
	if _, err := x.Rewrite(st, keep...); err != nil {
		return nil, err
	}
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	r, err := s.exec(out, false)
	if err != nil && s.ignoreErrs && isSubqueryRows(err) {
		if sel, ok := st.(*ast.SelectStmt); ok && sel.Fields != nil {
			for i, f := range sel.Fields.Fields {
				f.AsName = ast.NewCIStr(fmt.Sprintf("_bm_k%d", i))
			}
			if out, err = x.Restore(st); err != nil {
				return nil, err
			}
		}
		r, err = s.selectIgnoring(out)
	}
	if err != nil {
		return nil, err
	}
	var keys []key
	for i := 0; i < r.RowNumber(); i++ {
		k := make(key, r.ColumnNumber())
		for j := range k {
			k[j], _ = r.GetString(i, j)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

type tsFinder struct {
	alias string
	found *[]*ast.TableSource
}

func (f *tsFinder) Enter(n ast.Node) (ast.Node, bool) {
	if ts, ok := n.(*ast.TableSource); ok && strings.EqualFold(ts.AsName.O, f.alias) {
		*f.found = append(*f.found, ts)
	}
	return n, false
}
func (f *tsFinder) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// ---------------------------------------------------------------------------
// Multi-table UPDATE / DELETE

type source struct {
	ts    *ast.TableSource
	tn    *ast.TableName
	alias string
	t     *catalog.Table // nil: not branched
}

func collectSources(x *rewrite.Ctx, n ast.ResultSetNode, out *[]*source) {
	switch v := n.(type) {
	case *ast.Join:
		collectSources(x, v.Left, out)
		if v.Right != nil {
			collectSources(x, v.Right, out)
		}
	case *ast.TableSource:
		if tn, ok := v.Source.(*ast.TableName); ok {
			*out = append(*out, &source{ts: v, tn: tn, alias: aliasOf(v, tn), t: x.ManagedTable(tn)})
		}
	}
}

// multiTarget is one branched table a multi-table statement writes.
type multiTarget struct {
	*source
	keys []key
	chk  writeChecks
}

// prepareTargets finds, locks and copies up the rows each branched target
// will write; restrictions then limit the native statement to those rows.
func (s *Session) prepareTargets(x *rewrite.Ctx, targets []*multiTarget, join, where string) ([]string, error) {
	var restrictions []string
	for _, tg := range targets {
		var cols []string
		for _, p := range tg.t.PK {
			cols = append(cols, q(tg.alias)+"."+q(p))
		}
		keys, err := s.queryKeys(x, fmt.Sprintf("SELECT DISTINCT %s FROM %s%s", strings.Join(cols, ", "), join, where))
		if err != nil {
			return nil, err
		}
		tg.keys = keys
		a := q(tg.alias)
		if err := s.lockKeys(tg.t, keys); err != nil {
			return nil, err
		}
		// REPEATABLE READ / SERIALIZABLE: the condition spans other tables,
		// so the range locked against phantoms is the whole target table in
		// the branch (conservative; InnoDB locks the gaps it scans).
		if s.rangeLocking() && !s.serialLocked[tg.t.Name] {
			if err := s.lockRange(tg.t, "_bm_any", nil, x); err != nil {
				return nil, err
			}
			if s.serialLocked == nil {
				s.serialLocked = map[string]bool{}
			}
			s.serialLocked[tg.t.Name] = true
		}
		if len(keys) == 0 {
			restrictions = append(restrictions, "FALSE")
			continue
		}
		s.txWrites[tg.t.Name] = tg.t
		if err := s.copyUp(x, tg.t, tg.alias, keys, ""); err != nil {
			return nil, err
		}
		restrictions = append(restrictions, fmt.Sprintf("%s.%s = %d AND %s.%s = %d AND %s.%s = 0 AND %s",
			a, q(catalog.ColBranch), s.branch.ID, a, q(catalog.ColRevision), s.txTemp, a, q(catalog.ColDeleted), s.inList(tg.t, tg.alias, keys)))
	}
	return restrictions, nil
}

// runNativeMulti runs a generated multi-table UPDATE whose target table
// sources stay physical while every other branched table reads through the
// branch.
func (s *Session) runNativeMulti(x *rewrite.Ctx, sql string, targets []*multiTarget) (*mysql.Result, error) {
	st, err := x.ParseOne(sql)
	if err != nil {
		return nil, fmt.Errorf("internal: %w (%s)", err, sql)
	}
	up := st.(*ast.UpdateStmt)
	var srcs []*source
	collectSources(x, up.TableRefs.TableRefs, &srcs)
	var skip []*ast.TableSource
	for _, src := range srcs {
		for _, tg := range targets {
			if strings.EqualFold(src.alias, tg.alias) {
				skip = append(skip, src.ts)
			}
		}
	}
	if _, err := x.Rewrite(st, skip...); err != nil {
		return nil, err
	}
	// A source reading the same table as a target (a self-join) must be
	// materialized, or MySQL refuses with 1093; a LIMIT keeps the derived
	// table from being merged.
	for _, src := range srcs {
		sel, ok := src.ts.Source.(*ast.SelectStmt)
		if !ok || src.t == nil {
			continue
		}
		for _, tg := range targets {
			if tg.t.Name == src.t.Name {
				sel.Limit = &ast.Limit{Count: ast.NewValueExpr(uint64(math.MaxUint64), "", "")}
			}
		}
	}
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	return s.execMain(out, false)
}

func (s *Session) finishTargets(x *rewrite.Ctx, targets []*multiTarget) error {
	for _, tg := range targets {
		if err := s.checkUniques(x, tg.t, tg.chk.uniques, false); err != nil {
			return err
		}
		if err := s.checkChildFKs(x, tg.t, tg.chk.childFKs); err != nil {
			return err
		}
		if tg.chk.parent {
			if err := s.checkParentFKs(x, tg.t); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Session) doUpdateMulti(x *rewrite.Ctx, n *ast.UpdateStmt) (*mysql.Result, error) {
	if n.With != nil {
		return nil, rewrite.Unsupported("WITH ... UPDATE on branched tables")
	}
	var srcs []*source
	collectSources(x, n.TableRefs.TableRefs, &srcs)
	byAlias := map[string]*source{}
	for _, src := range srcs {
		byAlias[strings.ToLower(src.alias)] = src
	}
	assigned := map[*source]map[string]bool{}
	var sets []string
	var pkMove *source
	for _, a := range n.List {
		c := a.Column
		var src *source
		if c.Table.O != "" {
			src = byAlias[c.Table.L]
		} else {
			for _, cand := range srcs {
				if cand.t != nil && cand.t.HasColumn(c.Name.O) {
					if src != nil {
						return nil, rewrite.Unsupported("unqualified column '" + c.Name.O + "' in a multi-table UPDATE of branched tables")
					}
					src = cand
				}
			}
		}
		if src == nil {
			return nil, rewrite.Unsupported("an UPDATE assignment whose table cannot be determined; qualify the column")
		}
		if src.t != nil {
			if catalog.IsMetaColumn(c.Name.O) {
				return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
			}
			if src.t.PKIndex(c.Name.O) >= 0 {
				pkMove = src
			}
			for _, ref := range s.p.cat.Children(src.t.Name) {
				for _, pc := range ref.FK.ParentCols {
					if strings.EqualFold(pc, c.Name.O) && s.fkChecks {
						return nil, rewrite.Unsupported("updating columns of a branched table that a foreign key references")
					}
				}
			}
		}
		if assigned[src] == nil {
			assigned[src] = map[string]bool{}
		}
		assigned[src][strings.ToLower(c.Name.O)] = true
		if c.Table.O == "" {
			c.Table = ast.NewCIStr(src.alias)
		}
		as, err := x.Restore(a)
		if err != nil {
			return nil, err
		}
		sets = append(sets, as)
	}
	if pkMove != nil {
		if len(assigned) > 1 {
			return nil, rewrite.Unsupported("a multi-table UPDATE changing primary keys and also assigning other tables")
		}
		from, err := x.Restore(n.TableRefs.TableRefs)
		if err != nil {
			return nil, err
		}
		return s.doUpdateKeysFrom(x, n, pkMove.t, pkMove.alias, from)
	}
	var targets []*multiTarget
	for _, src := range srcs {
		cols := assigned[src]
		if src.t == nil || cols == nil {
			continue
		}
		tg := &multiTarget{source: src}
		for _, u := range src.t.Uniques {
			if u.TouchedBy(cols) {
				tg.chk.uniques = append(tg.chk.uniques, u)
			}
		}
		for _, f := range src.t.FKs {
			for _, c := range f.Cols {
				if cols[strings.ToLower(c)] {
					tg.chk.childFKs = append(tg.chk.childFKs, f)
					break
				}
			}
		}
		targets = append(targets, tg)
	}
	join, err := x.Restore(n.TableRefs.TableRefs)
	if err != nil {
		return nil, err
	}
	where, err := restoreOpt(x, " WHERE ", n.Where)
	if err != nil {
		return nil, err
	}
	ignore := ""
	if n.IgnoreErr {
		ignore = "IGNORE "
	}
	return s.writeTx(func() (*mysql.Result, error) {
		restr, err := s.prepareTargets(x, targets, join, where)
		if err != nil {
			return nil, err
		}
		cond := strings.Join(restr, " AND ")
		if where != "" {
			cond = "(" + strings.TrimPrefix(where, " WHERE ") + ") AND " + cond
		}
		if cond == "" {
			cond = "TRUE"
		}
		r, err := s.runNativeMulti(x, fmt.Sprintf("UPDATE %s%s SET %s WHERE %s", ignore, join, strings.Join(sets, ", "), cond), targets)
		if err != nil {
			return nil, err
		}
		return r, s.finishTargets(x, targets)
	})
}

func (s *Session) doDeleteMulti(x *rewrite.Ctx, n *ast.DeleteStmt) (*mysql.Result, error) {
	if n.With != nil {
		return nil, rewrite.Unsupported("WITH ... DELETE on branched tables")
	}
	var srcs []*source
	collectSources(x, n.TableRefs.TableRefs, &srcs)
	var targets []*multiTarget
	unmanagedTarget := false
	for _, tn := range n.Tables.Tables {
		var match *source
		for _, src := range srcs {
			if strings.EqualFold(src.alias, tn.Name.O) {
				match = src
			}
		}
		if match == nil {
			return nil, mysql.NewError(1109, fmt.Sprintf("Unknown table '%s' in MULTI DELETE", tn.Name.O))
		}
		if match.t == nil {
			unmanagedTarget = true
			continue
		}
		targets = append(targets, &multiTarget{source: match, chk: writeChecks{parent: true}})
	}
	if unmanagedTarget && len(targets) > 0 {
		return nil, rewrite.Unsupported("a multi-table DELETE from branched and unbranched tables together")
	}
	for _, tg := range targets {
		if err := s.safeUpdate(tg.t, n.Where, n.Limit); err != nil {
			return nil, err
		}
	}
	for _, tg := range targets {
		if err := selfReference(tg.t, tg.alias, n.Where); err != nil {
			return nil, err
		}
	}
	if len(targets) == 0 {
		// Only unbranched tables are deleted from; branched ones are read.
		return s.generic(x, n, "", nil, false)
	}
	join, err := x.Restore(n.TableRefs.TableRefs)
	if err != nil {
		return nil, err
	}
	where, err := restoreOpt(x, " WHERE ", n.Where)
	if err != nil {
		return nil, err
	}
	ignore := ""
	if n.IgnoreErr {
		ignore = "IGNORE "
	}
	var sets []string
	for _, tg := range targets {
		sets = append(sets, fmt.Sprintf("%s.%s = 1", q(tg.alias), q(catalog.ColDeleted)))
	}
	return s.writeTx(func() (*mysql.Result, error) {
		restr, err := s.prepareTargets(x, targets, join, where)
		if err != nil {
			return nil, err
		}
		cond := strings.Join(restr, " AND ")
		if where != "" {
			cond = "(" + strings.TrimPrefix(where, " WHERE ") + ") AND " + cond
		}
		// A tombstone is an UPDATE of is_deleted: MySQL's multi-table UPDATE
		// counts the rows changed, which equals the rows a DELETE removes.
		r, err := s.runNativeMulti(x, fmt.Sprintf("UPDATE %s%s SET %s WHERE %s", ignore, join, strings.Join(sets, ", "), cond), targets)
		if err != nil {
			return nil, err
		}
		return r, s.finishTargets(x, targets)
	})
}

// doUpdateKeys runs an UPDATE that assigns primary key columns. In a branch a
// changed key is a moved row: compute every matching row's new values (one
// SELECT over the visible rows, MySQL's left-to-right assignment order),
// tombstone the old rows, then insert the new versions through the normal
// INSERT path (duplicate keys, UNIQUE and child FK checks; swapping keys
// works). Foreign keys referencing a moved key apply ON UPDATE RESTRICT.
func (s *Session) doUpdateKeys(x *rewrite.Ctx, n *ast.UpdateStmt, t *catalog.Table, alias string) (*mysql.Result, error) {
	return s.doUpdateKeysFrom(x, n, t, alias, "")
}

// doUpdateKeysFrom: from is the join of a multi-table UPDATE (each target row
// is updated once, from its first matching join row), "" for one table.
func (s *Session) doUpdateKeysFrom(x *rewrite.Ctx, n *ast.UpdateStmt, t *catalog.Table, alias, from string) (*mysql.Result, error) {
	exprs := map[string]string{} // column -> SQL of its new value
	var order []string
	for _, a := range n.List {
		c := a.Column
		if c.Table.O != "" && !strings.EqualFold(c.Table.O, alias) {
			// A single-table UPDATE has no other table.
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s.%s' in 'field list'", c.Table.O, c.Name.O))
		}
		if catalog.IsMetaColumn(c.Name.O) || !t.HasColumn(c.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
		}
		// Earlier assignments are visible to later ones (MySQL single-table
		// UPDATE semantics): substitute them.
		a.Expr.Accept(&colSubst{alias: alias, exprs: exprs, x: x})
		e, err := x.Restore(a.Expr)
		if err != nil {
			return nil, err
		}
		key := strings.ToLower(c.Name.O)
		if _, seen := exprs[key]; !seen {
			order = append(order, key)
		}
		exprs[key] = "(" + e + ")"
	}
	a := q(alias)
	var sel, oldVals []string
	for _, p := range t.PK {
		sel = append(sel, a+"."+q(p))
	}
	for _, c := range t.Columns {
		if e, ok := exprs[strings.ToLower(c)]; ok {
			sel = append(sel, e)
			oldVals = append(oldVals, a+"."+q(c))
		} else {
			sel = append(sel, a+"."+q(c))
		}
	}
	sel = append(sel, oldVals...)
	where, err := restoreOpt(x, " WHERE ", n.Where)
	if err != nil {
		return nil, err
	}
	ord, err := restoreOpt(x, " ", n.Order)
	if err != nil {
		return nil, err
	}
	if ord == "" && from == "" {
		// MySQL updates in the order it reads the rows: primary key order
		// for a table scan.
		var pk []string
		for _, p := range t.PK {
			pk = append(pk, a+"."+q(p))
		}
		ord = " ORDER BY " + strings.Join(pk, ", ")
	}
	lim, err := restoreOpt(x, " ", n.Limit)
	if err != nil {
		return nil, err
	}
	if from == "" {
		from = q(t.Name) + " AS " + a
	}
	query := fmt.Sprintf("SELECT %s FROM %s%s%s%s", strings.Join(sel, ", "), from, where, ord, lim)
	return s.writeTx(func() (*mysql.Result, error) {
		st, err := x.ParseOne(query)
		if err != nil {
			return nil, fmt.Errorf("internal: %w (%s)", err, query)
		}
		if _, err := x.Rewrite(st); err != nil {
			return nil, err
		}
		out, err := x.Restore(st)
		if err != nil {
			return nil, err
		}
		r, err := s.exec(out, false)
		if err != nil {
			return nil, err
		}
		np, nc := len(t.PK), len(t.Columns)
		var oldKeys []key
		var rows [][]ast.ExprNode
		var changed uint64
		var rowChanged []bool
		var rowNew []key
		seenKey := map[string]bool{}
		for i := 0; i < r.RowNumber(); i++ {
			k := make(key, np)
			for j := range k {
				k[j], _ = r.GetString(i, j)
			}
			if seenKey[s.kid(t, k)] {
				continue
			}
			seenKey[s.kid(t, k)] = true
			oldKeys = append(oldKeys, k)
			nk := make(key, np)
			for j, pcol := range t.PK {
				for ci, c := range t.Columns {
					if strings.EqualFold(c, pcol) {
						nk[j], _ = r.GetString(i, np+ci)
					}
				}
				if cv, err := canonicalKey(nk[j], t.PKKind[j]); err == nil {
					nk[j] = cv
				}
			}
			rowNew = append(rowNew, nk)
			var row []ast.ExprNode
			var newAssigned []string
			for j := 0; j < nc; j++ {
				if null, _ := r.IsNull(i, np+j); null {
					row = append(row, ast.NewValueExpr(nil, "", ""))
					if _, ok := exprs[strings.ToLower(t.Columns[j])]; ok {
						newAssigned = append(newAssigned, "\x00NULL")
					}
					continue
				}
				v, _ := r.GetString(i, np+j)
				row = append(row, ast.NewValueExpr(v, "", ""))
				if _, ok := exprs[strings.ToLower(t.Columns[j])]; ok {
					newAssigned = append(newAssigned, v)
				}
			}
			ch := false
			for j := range oldVals {
				ov := "\x00NULL"
				if null, _ := r.IsNull(i, np+nc+j); !null {
					ov, _ = r.GetString(i, np+nc+j)
				}
				if ov != newAssigned[j] {
					ch = true
					break
				}
			}
			if ch {
				changed++
			}
			rowChanged = append(rowChanged, ch)
			rows = append(rows, row)
		}
		if len(rows) == 0 {
			return &mysql.Result{}, nil
		}
		// MySQL changes the rows one at a time, checking each new key
		// against the keys present at that moment: moving onto a key that a
		// later row would vacate still fails (1062), or skips the row with
		// IGNORE.
		newKeys := rowNew
		for i := range rows {
			for j := range oldKeys[i] {
				if cv, err := canonicalKey(oldKeys[i][j], t.PKKind[j]); err == nil {
					oldKeys[i][j] = cv
				}
			}
		}
		if err := s.lockKeys(t, append(append([]key{}, oldKeys...), newKeys...)); err != nil {
			return nil, err
		}
		occupied := map[string]bool{}
		present, err := s.candidates(x, t, "_bm_e", " WHERE "+s.inList(t, "_bm_e", newKeys), "", "")
		if err != nil {
			return nil, err
		}
		if err := s.warmWeights(t, present); err != nil {
			return nil, err
		}
		for _, k := range present {
			occupied[s.kid(t, k)] = true
		}
		var skipped uint64
		keptRows, keptOld, keptNew := rows[:0:0], oldKeys[:0:0], newKeys[:0:0]
		var keptChanged []bool
		for i := range rows {
			ok, nk := s.kid(t, oldKeys[i]), s.kid(t, newKeys[i])
			if ok != nk {
				if occupied[nk] {
					if !n.IgnoreErr {
						return nil, dupError(t, newKeys[i])
					}
					skipped++
					continue
				}
				delete(occupied, ok)
				occupied[nk] = true
			}
			keptRows, keptOld = append(keptRows, rows[i]), append(keptOld, oldKeys[i])
			keptNew = append(keptNew, newKeys[i])
			keptChanged = append(keptChanged, rowChanged[i])
		}
		matched := uint64(len(rows))
		rows, oldKeys, changed = keptRows, keptOld, 0
		for _, c := range keptChanged {
			if c {
				changed++
			}
		}
		if len(rows) == 0 {
			return &mysql.Result{StatusMessage: fmt.Sprintf("Rows matched: %d  Changed: 0  Warnings: %d", matched, skipped), Warnings: uint16(skipped)}, nil
		}
		s.txWrites[t.Name] = t
		// 1. the old versions go (tombstones in the branch)
		if err := s.copyUp(x, t, t.Name, oldKeys, ""); err != nil {
			return nil, err
		}
		if _, err := s.nativeOnOwnRows(x, t, t.Name, "", fmt.Sprintf("%s.%s = 1", q(t.Name), q(catalog.ColDeleted)), oldKeys, "", "", ""); err != nil {
			return nil, err
		}
		// 2. the new versions come, with every INSERT check
		ins := &ast.InsertStmt{
			Table: &ast.TableRefsClause{TableRefs: &ast.Join{Left: &ast.TableSource{Source: &ast.TableName{Name: ast.NewCIStr(t.Name)}}}},
			Lists: rows,
		}
		for _, c := range t.Columns {
			ins.Columns = append(ins.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
		}
		if _, err := s.insertRows(x, ins, t); err != nil {
			return nil, err
		}
		// 3. references to keys that moved: ON UPDATE CASCADE / SET NULL
		// follow the key, RESTRICT refuses
		var moves [][2]key
		for i := range oldKeys {
			if s.kid(t, keptNew[i]) != s.kid(t, oldKeys[i]) {
				moves = append(moves, [2]key{oldKeys[i], keptNew[i]})
			}
		}
		if err := s.cascadeKeyMoves(x, t, moves); err != nil {
			return nil, err
		}
		if err := s.applyParentFKsMode(x, t, 0, true); err != nil {
			return nil, err
		}
		return &mysql.Result{AffectedRows: changed, Warnings: uint16(skipped),
			StatusMessage: fmt.Sprintf("Rows matched: %d  Changed: %d  Warnings: %d", matched, changed, skipped)}, nil
	})
}

// colSubst replaces references to already-assigned columns by their new
// value expressions.
type colSubst struct {
	alias string
	exprs map[string]string
	x     *rewrite.Ctx
}

func (c *colSubst) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		return n, true
	}
	return n, false
}

func (c *colSubst) Leave(n ast.Node) (ast.Node, bool) {
	ce, ok := n.(*ast.ColumnNameExpr)
	if !ok || (ce.Name.Table.O != "" && !strings.EqualFold(ce.Name.Table.O, c.alias)) {
		return n, true
	}
	e, ok := c.exprs[strings.ToLower(ce.Name.Name.O)]
	if !ok {
		return n, true
	}
	st, err := c.x.ParseOne("SELECT " + e)
	if err != nil {
		return n, true
	}
	return st.(*ast.SelectStmt).Fields.Fields[0].Expr, true
}

// cascadableUpdate: ON UPDATE CASCADE / SET NULL references to a table's
// primary key that the proxy can follow when the key moves (the child's
// referencing columns are not part of its own primary key).
func cascadableUpdate(t *catalog.Table, ref catalog.ChildRef) bool {
	if !sameSet(t.PK, ref.FK.ParentCols) {
		return false
	}
	for _, c := range ref.FK.Cols {
		if ref.Child.PKIndex(c) >= 0 {
			return false
		}
	}
	return true
}

// cascadeKeyMoves applies ON UPDATE CASCADE / SET NULL for primary keys that
// moved from moves[i][0] to moves[i][1].
func (s *Session) cascadeKeyMoves(x *rewrite.Ctx, t *catalog.Table, moves [][2]key) error {
	if !s.fkChecks || len(moves) == 0 {
		return nil
	}
	for _, ref := range s.p.cat.Children(t.Name) {
		if ref.FK.OnUpdate == "" || ref.FK.OnUpdate == "RESTRICT" || !cascadableUpdate(t, ref) {
			continue
		}
		child := ref.Child
		var pk []string
		for _, p := range child.PK {
			pk = append(pk, "`_bm_c`."+q(p))
		}
		// Find every move's children first, then rewrite them: a key that
		// moves onto another moving key (a swap) must not be followed twice.
		type job struct {
			keys []key
			set  string
		}
		var jobs []job
		for _, mv := range moves {
			var match, sets []string
			for i, c := range ref.FK.Cols {
				j := t.PKIndex(ref.FK.ParentCols[i])
				match = append(match, fmt.Sprintf("`_bm_c`.%s = %s", q(c), catalog.QuoteString(mv[0][j], s.noBackslash)))
				if ref.FK.OnUpdate == "SET NULL" {
					sets = append(sets, fmt.Sprintf("%s.%s = NULL", q(child.Name), q(c)))
				} else {
					sets = append(sets, fmt.Sprintf("%s.%s = %s", q(child.Name), q(c), catalog.QuoteString(mv[1][j], s.noBackslash)))
				}
			}
			keys, err := s.queryKeys(x, fmt.Sprintf("SELECT %s FROM %s AS `_bm_c` WHERE %s",
				strings.Join(pk, ", "), q(child.Name), strings.Join(match, " AND ")))
			if err != nil {
				return err
			}
			if len(keys) > 0 {
				jobs = append(jobs, job{keys, strings.Join(sets, ", ")})
			}
		}
		for _, jb := range jobs {
			if err := s.lockKeys(child, jb.keys); err != nil {
				return err
			}
			s.txWrites[child.Name] = child
			if err := s.copyUp(x, child, child.Name, jb.keys, ""); err != nil {
				return err
			}
			if _, err := s.nativeOnOwnRows(x, child, child.Name, "", jb.set, jb.keys, "", "", ""); err != nil {
				return err
			}
		}
		if len(jobs) > 0 {
			if err := s.checkUniques(x, child, child.Uniques, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// upsertMovingKeys runs INSERT ... ON DUPLICATE KEY UPDATE whose update
// assigns primary-key columns, row by row as MySQL defines it: a row that
// conflicts with no visible row is inserted; otherwise the first conflicting
// row (primary key, then each UNIQUE key) is updated - possibly moving its
// key - through the UPDATE path, with VALUES(col) bound to the row's values.
func (s *Session) upsertMovingKeys(x *rewrite.Ctx, n *ast.InsertStmt, t *catalog.Table) (*mysql.Result, error) {
	var assigns []string
	var refs []*ast.ColumnName // columns of the INSERT's SELECT used by the update
	for _, a := range n.OnDuplicate {
		for _, c := range sourceRefs(a.Expr, t) {
			if n.Select == nil {
				return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
			}
			refs = append(refs, c)
		}
		txt, err := x.Restore(a)
		if err != nil {
			return nil, err
		}
		assigns = append(assigns, txt)
	}
	var refVals [][]ast.ExprNode
	if n.Select != nil {
		if len(refs) > 0 {
			sel, ok := n.Select.(*ast.SelectStmt)
			if !ok || sel.Fields == nil {
				// MySQL: columns of a UNION can't be referred to.
				return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", refs[0].Name.O))
			}
			// MySQL: a grouped / aggregated SELECT's columns can't be used.
			agg := sel.GroupBy != nil
			for _, f := range sel.Fields.Fields {
				if f.Expr != nil {
					f.Expr.Accept(&aggFinder{found: &agg})
				}
			}
			if agg {
				return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", refs[0].Name.O))
			}
			for i, c := range refs {
				cc := *c
				sel.Fields.Fields = append(sel.Fields.Fields, &ast.SelectField{
					Expr: &ast.ColumnNameExpr{Name: &cc}, AsName: ast.NewCIStr(fmt.Sprintf("_bm_ref%d", i))})
			}
		}
		if err := s.materializeSelect(x, n); err != nil {
			return nil, err
		}
		if len(refs) > 0 {
			for i, row := range n.Lists {
				cut := len(row) - len(refs)
				refVals = append(refVals, row[cut:])
				n.Lists[i] = row[:cut]
			}
		}
	}
	if len(n.Columns) == 0 {
		for _, c := range t.Columns {
			n.Columns = append(n.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
		}
	}
	colIdx := func(name string) int {
		for j, c := range n.Columns {
			if strings.EqualFold(c.Name.O, name) {
				return j
			}
		}
		return -1
	}
	var affected uint64
	var lastID uint64
	for ri, row := range n.Lists {
		if len(row) != len(n.Columns) {
			return nil, mysql.NewDefaultError(mysql.ER_WRONG_VALUE_COUNT_ON_ROW, 1)
		}
		for i, e := range row {
			if _, isDefault := e.(*ast.DefaultExpr); !isDefault && !rewrite.IsConst(e) {
				lit, err := s.evalExpr(x, e)
				if err != nil {
					return nil, err
				}
				row[i] = lit
			}
		}
		// The first conflicting visible row.
		var target key
		groups := [][]string{t.PK}
		for _, u := range t.Uniques {
			groups = append(groups, u.Cols)
		}
		for _, cols := range groups {
			var conds []string
			for _, c := range cols {
				i := colIdx(c)
				if i < 0 {
					conds = nil
					break
				}
				v, ok := rewrite.ConstValue(row[i])
				if !ok || v == nil {
					conds = nil
					break
				}
				txt, err := x.Restore(row[i])
				if err != nil {
					return nil, err
				}
				conds = append(conds, fmt.Sprintf("`_bm_u`.%s = %s", q(c), txt))
			}
			if conds == nil {
				continue
			}
			keys, err := s.candidates(x, t, "_bm_u", " WHERE "+strings.Join(conds, " AND "), "", " LIMIT 1")
			if err != nil {
				return nil, err
			}
			if len(keys) > 0 {
				target = keys[0]
				break
			}
		}
		if target == nil {
			ins := &ast.InsertStmt{Table: n.Table, Columns: n.Columns, Lists: [][]ast.ExprNode{row}, IgnoreErr: n.IgnoreErr}
			r, err := s.insertRows(x, ins, t)
			if err != nil {
				return nil, err
			}
			affected += r.AffectedRows
			if r.InsertId != 0 {
				lastID = r.InsertId
			}
			continue
		}
		var where []string
		for i, p := range t.PK {
			where = append(where, fmt.Sprintf("%s = %s", q(p), catalog.QuoteString(target[i], s.noBackslash)))
		}
		sql := fmt.Sprintf("UPDATE %s SET %s WHERE %s", q(t.Name), strings.Join(assigns, ", "), strings.Join(where, " AND "))
		st, err := x.ParseOne(sql)
		if err != nil {
			return nil, fmt.Errorf("internal: %w (%s)", err, sql)
		}
		upd := st.(*ast.UpdateStmt)
		upd.IgnoreErr = n.IgnoreErr
		vals := map[string]ast.ExprNode{}
		for i, c := range n.Columns {
			vals[strings.ToLower(c.Name.O)] = row[i]
		}
		upd.Accept(&valuesBinder{vals: vals})
		if refVals != nil {
			upd.Accept(&refBinder{refs: refs, vals: refVals[ri]})
		}
		r, err := s.doUpdate(x, upd, sql, nil)
		if err != nil {
			return nil, err
		}
		if changedRows(r) > 0 {
			affected += 2
		}
	}
	return &mysql.Result{AffectedRows: affected, InsertId: lastID}, nil
}

// changedRows: the "Changed" count of an UPDATE result.
func changedRows(r *mysql.Result) uint64 {
	if r == nil {
		return 0
	}
	var matched, changed, warnings uint64
	if _, err := fmt.Sscanf(r.StatusMessage, "Rows matched: %d  Changed: %d  Warnings: %d", &matched, &changed, &warnings); err == nil {
		return changed
	}
	return r.AffectedRows
}

// valuesBinder replaces VALUES(col) with the inserted row's value.
type valuesBinder struct{ vals map[string]ast.ExprNode }

func (v *valuesBinder) Enter(n ast.Node) (ast.Node, bool) { return n, false }
func (v *valuesBinder) Leave(n ast.Node) (ast.Node, bool) {
	if ve, ok := n.(*ast.ValuesExpr); ok && ve.Column != nil {
		if e, ok := v.vals[strings.ToLower(ve.Column.Name.Name.O)]; ok {
			return e, true
		}
		return ast.NewValueExpr(nil, "", ""), true
	}
	return n, true
}

func isSubqueryRows(err error) bool {
	var me *mysql.MyError
	return errors.As(unwrapMyError(err), &me) && me.Code == 1242
}

// selectIgnoring evaluates a key query the way UPDATE/DELETE IGNORE evaluate
// their WHERE: errors such as "Subquery returns more than 1 row" become
// warnings and skip the row (CREATE TEMPORARY TABLE ... IGNORE SELECT does
// exactly that).
func (s *Session) selectIgnoring(sql string) (*mysql.Result, error) {
	const tmp = "`_bm_ignore_keys`"
	if _, err := s.be.Execute("DROP TEMPORARY TABLE IF EXISTS " + tmp); err != nil {
		return nil, err
	}
	if _, err := s.exec("CREATE TEMPORARY TABLE "+tmp+" IGNORE AS "+sql, false); err != nil {
		return nil, err
	}
	defer s.be.Execute("DROP TEMPORARY TABLE IF EXISTS " + tmp)
	return s.exec("SELECT * FROM "+tmp, false)
}

// sourceRefs: columns in an ON DUPLICATE KEY UPDATE expression that are not
// the target table's (columns of the INSERT ... SELECT source).
func sourceRefs(e ast.ExprNode, t *catalog.Table) []*ast.ColumnName {
	var out []*ast.ColumnName
	e.Accept(&odkuRefs{t: t, out: &out})
	return out
}

type odkuRefs struct {
	t   *catalog.Table
	out *[]*ast.ColumnName
}

func (v *odkuRefs) Enter(n ast.Node) (ast.Node, bool) {
	switch c := n.(type) {
	case *ast.SubqueryExpr, *ast.ValuesExpr:
		return n, true
	case *ast.ColumnName:
		if (c.Table.O != "" && !strings.EqualFold(c.Table.O, v.t.Name)) || (c.Table.O == "" && !v.t.HasColumn(c.Name.O)) {
			*v.out = append(*v.out, c)
		}
	}
	return n, false
}
func (v *odkuRefs) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// refBinder replaces source-column references with the row's values.
type refBinder struct {
	refs []*ast.ColumnName
	vals []ast.ExprNode
}

func (v *refBinder) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		return n, true
	}
	return n, false
}
func (v *refBinder) Leave(n ast.Node) (ast.Node, bool) {
	if ce, ok := n.(*ast.ColumnNameExpr); ok {
		for i, r := range v.refs {
			if strings.EqualFold(r.Name.O, ce.Name.Name.O) && strings.EqualFold(r.Table.O, ce.Name.Table.O) {
				return v.vals[i], true
			}
		}
	}
	return n, true
}

type aggFinder struct{ found *bool }

func (f *aggFinder) Enter(n ast.Node) (ast.Node, bool) {
	switch n.(type) {
	case *ast.SubqueryExpr:
		return n, true
	case *ast.AggregateFuncExpr:
		*f.found = true
		return n, true
	}
	return n, false
}
func (f *aggFinder) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// selfReference: MySQL refuses an UPDATE/DELETE whose subqueries read the
// target table directly (not through a materialized derived table), 1093.
func selfReference(t *catalog.Table, alias string, nodes ...ast.Node) error {
	f := &selfRefFinder{name: t.Name}
	for _, n := range nodes {
		if n == nil || reflect.ValueOf(n).IsNil() {
			continue
		}
		n.Accept(f)
		if f.found {
			return mysql.NewError(1093, fmt.Sprintf("You can't specify target table '%s' for update in FROM clause", alias))
		}
	}
	return nil
}

type selfRefFinder struct {
	name  string
	depth int
	found bool
}

func (f *selfRefFinder) Enter(n ast.Node) (ast.Node, bool) {
	switch v := n.(type) {
	case *ast.SubqueryExpr:
		f.depth++
	case *ast.TableSource:
		switch v.Source.(type) {
		case *ast.SelectStmt, *ast.SetOprStmt:
			return n, true // derived table: materialized, allowed
		}
	case *ast.TableName:
		if f.depth > 0 && strings.EqualFold(v.Name.O, f.name) {
			f.found = true
		}
	}
	return n, f.found
}

func (f *selfRefFinder) Leave(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		f.depth--
	}
	return n, true
}

// Key identity. Keys are compared (and locked) by their collation weight for
// string key columns with a non-binary collation, as MySQL compares them:
// 'abc' and 'ABC' are one logical row under a _ci collation.

func needsWeights(t *catalog.Table) bool {
	for _, c := range t.PKCollation {
		if c != "" {
			return true
		}
	}
	return false
}

// kid is a key's identity in t (the lock key of its weighed form).
func (s *Session) kid(t *catalog.Table, k key) string {
	if !needsWeights(t) || len(k) != len(t.PK) || (len(k) == 1 && k[0] == lockTablesKey[0]) {
		return string(lockKey(k))
	}
	if err := s.warmWeights(t, []key{k}); err != nil {
		return string(lockKey(k))
	}
	w := make(key, len(k))
	for i, v := range k {
		w[i] = v
		if c := t.PKCollation[i]; c != "" {
			w[i] = "\x00w" + s.weights[c+"\x00"+v]
		}
	}
	return string(lockKey(w))
}

// warmWeights computes the missing collation weights of keys' string parts
// with one query.
func (s *Session) warmWeights(t *catalog.Table, keys []key) error {
	if !needsWeights(t) {
		return nil
	}
	if s.weights == nil || len(s.weights) > 100000 {
		s.weights = map[string]string{}
	}
	var exprs, ids []string
	seen := map[string]bool{}
	for _, k := range keys {
		if len(k) != len(t.PK) || (len(k) == 1 && k[0] == lockTablesKey[0]) {
			continue
		}
		for i, v := range k {
			c := t.PKCollation[i]
			id := c + "\x00" + v
			if c == "" || seen[id] {
				continue
			}
			if _, ok := s.weights[id]; ok {
				continue
			}
			seen[id] = true
			cs := strings.SplitN(c, "_", 2)[0]
			exprs = append(exprs, fmt.Sprintf("HEX(WEIGHT_STRING(CONVERT(X'%s' USING %s) COLLATE %s))", hex.EncodeToString([]byte(v)), cs, c))
			ids = append(ids, id)
		}
	}
	for i := 0; i < len(exprs); i += 500 {
		j := min(i+500, len(exprs))
		r, err := s.be.Execute("SELECT " + strings.Join(exprs[i:j], ", "))
		if err != nil {
			return err
		}
		for c := i; c < j; c++ {
			s.weights[ids[c]], _ = r.GetString(0, c-i)
		}
	}
	return nil
}

// rowsCollide: two rows of one INSERT share a primary key or a UNIQUE value.
func (s *Session) rowsCollide(t *catalog.Table, n *ast.InsertStmt, keys []key, colIdx func(string) int) bool {
	seen := map[string]bool{}
	for _, k := range keys {
		if k == nil {
			continue
		}
		id := s.kid(t, k)
		if seen[id] {
			return true
		}
		seen[id] = true
	}
	for _, u := range t.Uniques {
		vals := map[string]bool{}
		for _, row := range n.Lists {
			var parts []string
			ok := true
			for _, c := range u.Cols {
				i := colIdx(c)
				if i < 0 {
					ok = false
					break
				}
				v, isConst := rewrite.ConstValue(row[i])
				if !isConst || v == nil {
					ok = false
					break
				}
				parts = append(parts, strings.ToLower(strings.TrimRight(fmt.Sprint(v), " ")))
			}
			if !ok {
				continue
			}
			id := strings.Join(parts, "\x00")
			if vals[id] {
				return true
			}
			vals[id] = true
		}
	}
	return false
}

// safeUpdate: with sql_safe_updates, MySQL refuses single-table UPDATE and
// DELETE that have neither a WHERE using a key column nor a LIMIT (1175).
func (s *Session) safeUpdate(t *catalog.Table, where ast.ExprNode, limit *ast.Limit) error {
	if !s.safeUpdates || limit != nil {
		return nil
	}
	if where != nil {
		keyed := false
		where.Accept(&colVisitor{fn: func(c *ast.ColumnName) {
			if t.PKIndex(c.Name.O) >= 0 {
				keyed = true
			}
			for _, d := range t.IndexDefs {
				if len(d) > 0 && strings.EqualFold(strings.SplitN(d[0], "(", 2)[0], c.Name.O) {
					keyed = true
				}
			}
		}})
		if keyed {
			return nil
		}
	}
	return mysql.NewError(1175, "You are using safe update mode and you tried to update a table without a WHERE that uses a KEY column. ")
}

// ambiguousUpsert: in INSERT ... SELECT ... ON DUPLICATE KEY UPDATE, an
// unqualified column that both the target and a table of the SELECT have is
// ambiguous (1052), as in MySQL.
func (s *Session) ambiguousUpsert(x *rewrite.Ctx, n *ast.InsertStmt, t *catalog.Table) error {
	var unq []string
	for _, a := range n.OnDuplicate {
		a.Expr.Accept(&odkuUnqualified{t: t, out: &unq})
	}
	if len(unq) == 0 {
		return nil
	}
	sel, ok := n.Select.(*ast.SelectStmt)
	if !ok || sel.From == nil || sel.GroupBy != nil || sel.Distinct {
		return nil // the SELECT's columns can't be referred to: no ambiguity
	}
	agg := false
	for _, f := range sel.Fields.Fields {
		if f.Expr != nil {
			f.Expr.Accept(&aggFinder{found: &agg})
		}
	}
	if agg {
		return nil
	}
	var srcs []*source
	collectSources(x, sel.From.TableRefs, &srcs)
	for _, src := range srcs {
		var cols []string
		if src.t != nil {
			cols = src.t.Columns
		} else if src.tn != nil {
			name := q(src.tn.Name.O)
			if src.tn.Schema.O != "" {
				name = q(src.tn.Schema.O) + "." + name
			}
			cols, _ = s.columnNames("SELECT * FROM " + name)
		}
		for _, c := range cols {
			for _, u := range unq {
				if strings.EqualFold(c, u) {
					return mysql.NewError(1052, fmt.Sprintf("Column '%s' in field list is ambiguous", u))
				}
			}
		}
	}
	return nil
}

type odkuUnqualified struct {
	t   *catalog.Table
	out *[]string
}

func (v *odkuUnqualified) Enter(n ast.Node) (ast.Node, bool) {
	switch c := n.(type) {
	case *ast.SubqueryExpr, *ast.ValuesExpr:
		return n, true
	case *ast.ColumnName:
		if c.Table.O == "" && v.t.HasColumn(c.Name.O) {
			*v.out = append(*v.out, c.Name.O)
		}
	}
	return n, false
}
func (v *odkuUnqualified) Leave(n ast.Node) (ast.Node, bool) { return n, true }
