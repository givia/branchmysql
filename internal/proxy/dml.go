package proxy

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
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
	for _, k := range keys {
		h := hex.EncodeToString(lockKey(k))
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
	var src []string
	for _, c := range t.Columns {
		src = append(src, q(alias)+"."+q(c))
	}
	var dst []string
	for _, c := range t.Columns {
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
			switch sel.LockInfo.LockType {
			case ast.SelectLockForUpdate, ast.SelectLockForShare:
			default:
				return nil, rewrite.Unsupported("NOWAIT / SKIP LOCKED / WAIT n on branched tables")
			}
			if s.inTx {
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
	if k := pointKeyFromWhere(sel.Where, t, alias); k != nil {
		keys = append(keys, k)
	}
	return s.lockKeys(t, keys)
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
			return nil, rewrite.Unsupported("multi-table UPDATE involving branched tables")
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
	var sets []string
	for _, a := range n.List {
		c := a.Column
		if c.Table.O != "" && !strings.EqualFold(c.Table.O, alias) {
			return nil, rewrite.Unsupported("UPDATE assigning columns of another table")
		}
		if catalog.IsMetaColumn(c.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
		}
		if t.PKIndex(c.Name.O) >= 0 {
			return nil, rewrite.Unsupported("updating primary key columns of branched tables")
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
			return nil, rewrite.Unsupported("multi-table DELETE involving branched tables")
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
		// 1. which logical rows does the statement address (latest committed
		//    state + own writes)?
		keys, err := s.candidates(x, t, alias, where, order, limit)
		if err != nil {
			return nil, err
		}
		if len(keys) == 0 {
			return &mysql.Result{}, nil
		}
		// 2. serialize with other writers of those rows in this branch.
		if err := s.lockKeys(t, keys); err != nil {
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
	if n.IsReplace {
		return nil, rewrite.Unsupported("REPLACE on branched tables")
	}
	if len(n.OnDuplicate) > 0 {
		return nil, rewrite.Unsupported("INSERT ... ON DUPLICATE KEY UPDATE on branched tables")
	}
	if len(n.PartitionNames) > 0 {
		return nil, rewrite.Unsupported("PARTITION selection on branched tables")
	}
	cols := []string{}
	for _, c := range n.Columns {
		if catalog.IsMetaColumn(c.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list'", c.Name.O))
		}
		cols = append(cols, c.Name.O)
	}
	// INSERT INTO t () VALUES (), ...: no columns, every column defaulted.
	allDefaults := len(n.Columns) == 0 && len(n.Lists) > 0 && n.Select == nil
	for _, row := range n.Lists {
		allDefaults = allDefaults && len(row) == 0
	}
	if len(cols) == 0 && !allDefaults {
		cols = append(cols, t.Columns...)
	}
	pkIdx := make([]int, len(t.PK))
	for i, p := range t.PK {
		pkIdx[i] = -1
		for j, c := range cols {
			if strings.EqualFold(c, p) {
				pkIdx[i] = j
			}
		}
	}
	ignore := ""
	if n.IgnoreErr {
		ignore = "IGNORE "
	}
	metaCols := []*ast.ColumnName{{Name: ast.NewCIStr(catalog.ColBranch)}, {Name: ast.NewCIStr(catalog.ColRevision)}, {Name: ast.NewCIStr(catalog.ColDeleted)}}

	if n.Select != nil {
		for i, p := range t.PK {
			if pkIdx[i] >= 0 || !strings.EqualFold(p, t.AutoInc) {
				return nil, rewrite.Unsupported("INSERT ... SELECT into branched tables unless the primary key is an omitted AUTO_INCREMENT column")
			}
		}
		return s.writeTx(func() (*mysql.Result, error) {
			if _, err := x.Rewrite(n.Select); err != nil {
				return nil, err
			}
			src, err := x.Restore(n.Select)
			if err != nil {
				return nil, err
			}
			var qc []string
			for _, c := range cols {
				qc = append(qc, q(c))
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

	rowKeys := make([]key, len(n.Lists))
	for r, row := range n.Lists {
		if len(row) != len(cols) {
			return nil, mysql.NewDefaultError(mysql.ER_WRONG_VALUE_COUNT_ON_ROW, r+1)
		}
		k := key{}
		for i, p := range t.PK {
			idx := pkIdx[i]
			var e ast.ExprNode
			if idx >= 0 {
				e = row[idx]
			}
			if strings.EqualFold(p, t.AutoInc) && (e == nil || isAutoValue(e)) {
				k = nil
				break
			}
			if _, isDefault := e.(*ast.DefaultExpr); e == nil || isDefault {
				// The column's literal default is the key MySQL will store.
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
			v, ok := rewrite.ConstValue(e)
			if !ok {
				return nil, rewrite.Unsupported("non-literal primary key values in INSERT into branched tables")
			}
			cs, err := canonicalKey(v, t.PKKind[i])
			if err != nil {
				return nil, rewrite.Unsupported(fmt.Sprintf("primary key literal %v for column '%s'", v, p))
			}
			k = append(k, cs)
		}
		rowKeys[r] = k
	}

	return s.writeTx(func() (*mysql.Result, error) {
		keep := make([]bool, len(n.Lists))
		seen := map[string]bool{}
		var keyed []key
		for r, k := range rowKeys {
			keep[r] = true
			if k == nil {
				continue
			}
			lk := string(lockKey(k))
			if seen[lk] {
				if !n.IgnoreErr {
					return nil, dupError(t, k)
				}
				keep[r] = false
				continue
			}
			seen[lk] = true
			keyed = append(keyed, k)
		}
		if len(keyed) > 0 {
			if err := s.lockKeys(t, keyed); err != nil {
				return nil, err
			}
			// Visible (not deleted) rows anywhere in the chain are duplicates.
			existing, err := s.candidates(x, t, "_bm_e", " WHERE "+s.inList(t, "_bm_e", keyed), "", "")
			if err != nil {
				return nil, err
			}
			exists := map[string]bool{}
			for _, k := range existing {
				exists[string(lockKey(k))] = true
			}
			for r, k := range rowKeys {
				if k != nil && keep[r] && exists[string(lockKey(k))] {
					if !n.IgnoreErr {
						return nil, dupError(t, k)
					}
					keep[r] = false
				}
			}
			// Our own uncommitted tombstones for these keys would collide
			// physically; they are superseded by the new rows.
			if _, err := s.exec(fmt.Sprintf("DELETE FROM %s WHERE %s = %d AND %s = %d AND %s",
				q(t.Name), q(catalog.ColBranch), s.branch.ID, q(catalog.ColRevision), s.txTemp, s.inList(t, "", keyed)), false); err != nil {
				return nil, err
			}
		}
		var lists [][]ast.ExprNode
		for r, row := range n.Lists {
			if !keep[r] {
				continue
			}
			row = append(row, ast.NewValueExpr(s.branch.ID, "", ""), ast.NewValueExpr(s.txTemp, "", ""), ast.NewValueExpr(int64(0), "", ""))
			lists = append(lists, row)
		}
		if len(lists) == 0 {
			return &mysql.Result{}, nil
		}
		if len(n.Columns) == 0 && !allDefaults {
			for _, c := range t.Columns {
				n.Columns = append(n.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
			}
		}
		n.Columns = append(n.Columns, metaCols...)
		n.Lists = lists
		n.Setlist = false
		if _, err := x.Rewrite(n); err != nil {
			return nil, err
		}
		out, err := x.Restore(n)
		if err != nil {
			return nil, err
		}
		s.txWrites[t.Name] = t
		r, err := s.execMain(out, false)
		if err != nil {
			return nil, err
		}
		if err := s.checkUniques(x, t, t.Uniques, n.IgnoreErr); err != nil {
			return nil, err
		}
		return r, s.checkChildFKs(x, t, t.FKs)
	})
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

// checkParentFKs: rows this transaction deleted (tombstones) must not be
// referenced by any visible child row.
func (s *Session) checkParentFKs(x *rewrite.Ctx, t *catalog.Table) error {
	if !s.fkChecks {
		return nil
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
		_, bad, err := s.runCheck(x, fmt.Sprintf("SELECT 1 FROM %s WHERE %s AND EXISTS (SELECT 1 FROM %s AS `_bm_c` WHERE %s) LIMIT 1",
			from, where, q(ref.Child.Name), strings.Join(match, " AND ")))
		if err != nil {
			return err
		}
		if bad {
			return &mysql.MyError{Code: 1451, State: "23000", Message: "Cannot delete or update a parent row: a foreign key constraint fails (" + ref.FK.Describe(s.p.cat.DB, ref.Child.Name) + ")"}
		}
	}
	return nil
}
