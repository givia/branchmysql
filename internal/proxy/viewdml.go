package proxy

import (
	"fmt"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/opcode"

	"github.com/givia/branchmysql/internal/rewrite"
)

// Writes through logical views. MySQL lets a "merge" view be written to: one
// base table, no aggregation, DISTINCT, GROUP BY, HAVING, LIMIT or set
// operation, plain columns. Such a view in an UPDATE/DELETE/INSERT target
// position becomes its base table and its WHERE clause is added to the
// statement (requalified to the statement's alias), so the normal branched
// write path applies. Writing through any other logical view gets MySQL's
// "not updatable" error.

// viewCols maps a merge view's column names to their definitions over the
// base table (SQL text, qualified with the view's alias for the base table);
// nil means the view exposes the base columns unchanged.
type viewCols struct {
	order []string          // view column names, in order
	expr  map[string]string // lower name -> definition
	plain map[string]string // lower name -> base column, for plain columns
}

// mergeView returns the base table, WHERE and column mapping of a mergeable
// logical view.
func (s *Session) mergeView(x *rewrite.Ctx, tn *ast.TableName) (*ast.TableName, ast.ExprNode, string, *viewCols, bool) {
	var cols *viewCols
	for depth := 0; depth < 16; depth++ {
		lv := x.LogicalView(tn)
		if lv == nil {
			return tn, nil, "", cols, true
		}
		if cols != nil || lv.Temptable {
			return nil, nil, "", nil, false // renaming views over views: not handled
		}
		if lv.Check {
			return nil, nil, "", nil, false // WITH CHECK OPTION: not enforced, so not written through
		}
		st, err := x.ParseOne(lv.SQL)
		if err != nil {
			return nil, nil, "", nil, false
		}
		sel, ok := st.(*ast.SelectStmt)
		if !ok || sel.Distinct || sel.GroupBy != nil || sel.Having != nil || sel.Limit != nil || sel.OrderBy != nil ||
			sel.With != nil || len(sel.WindowSpecs) > 0 || sel.From == nil || sel.Fields == nil {
			return nil, nil, "", nil, false
		}
		ts, base := tableSourceOf(sel.From)
		if base == nil {
			return nil, nil, "", nil, false
		}
		identity := len(lv.Cols) == 0
		for _, f := range sel.Fields.Fields {
			if f.WildCard != nil {
				continue
			}
			c, ok := f.Expr.(*ast.ColumnNameExpr)
			if !ok || (f.AsName.O != "" && f.AsName.L != c.Name.Name.L) {
				identity = false
			}
		}
		if !identity {
			cols = &viewCols{expr: map[string]string{}, plain: map[string]string{}}
			var names, defs []string
			var plains []string
			for _, f := range sel.Fields.Fields {
				if f.WildCard != nil {
					bt := x.ManagedTable(base)
					if bt == nil {
						return nil, nil, "", nil, false
					}
					for _, c := range bt.Columns {
						names, defs, plains = append(names, c), append(defs, q(c)), append(plains, c)
					}
					continue
				}
				txt, err := x.Restore(f.Expr)
				if err != nil {
					return nil, nil, "", nil, false
				}
				name, plain := f.AsName.O, ""
				if c, ok := f.Expr.(*ast.ColumnNameExpr); ok {
					plain = c.Name.Name.O
					if name == "" {
						name = plain
					}
				}
				if name == "" {
					name = txt // MySQL names it after the expression
				}
				names, defs, plains = append(names, name), append(defs, txt), append(plains, plain)
			}
			if len(lv.Cols) > 0 {
				if len(lv.Cols) != len(names) {
					return nil, nil, "", nil, false
				}
				names = lv.Cols
			}
			for i, n := range names {
				cols.order = append(cols.order, n)
				cols.expr[strings.ToLower(n)] = defs[i]
				if plains[i] != "" {
					cols.plain[strings.ToLower(n)] = plains[i]
				}
			}
		}
		// Subqueries in the WHERE are fine as long as they don't read the
		// view's own base table (MySQL's rule for updatable views).
		if sel.Where != nil && hasSubquery(sel.Where) {
			for _, other := range rewrite.TableNames(sel.Where) {
				if strings.EqualFold(other.Name.O, base.Name.O) {
					return nil, nil, "", nil, false
				}
			}
		}
		from := base.Name.L
		if ts.AsName.L != "" {
			from = ts.AsName.L
		}
		if inner := x.LogicalView(base); inner != nil {
			// A view over a view: only the innermost WHERE is kept below,
			// so require the outer one to have none.
			if sel.Where != nil || cols != nil {
				return nil, nil, "", nil, false
			}
			tn = base
			continue
		}
		return base, sel.Where, from, cols, true
	}
	return nil, nil, "", nil, false
}

func hasSubquery(e ast.Node) bool {
	found := false
	e.Accept(&subqFinder{found: &found})
	return found
}

type subqFinder struct{ found *bool }

func (f *subqFinder) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		*f.found = true
		return n, true
	}
	return n, false
}
func (f *subqFinder) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// requalifier points the columns of a view's WHERE at the statement's alias
// of the base table: every column outside subqueries, and inside subqueries
// the columns qualified with the view's own name for its base table.
type requalifier struct {
	alias ast.CIStr
	from  string
	depth int
}

func (r *requalifier) Enter(n ast.Node) (ast.Node, bool) {
	switch c := n.(type) {
	case *ast.SubqueryExpr:
		r.depth++
	case *ast.ColumnName:
		if r.depth == 0 || (c.Table.L != "" && c.Table.L == r.from) {
			c.Schema, c.Table = ast.CIStr{}, r.alias
		}
	}
	return n, false
}
func (r *requalifier) Leave(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		r.depth--
	}
	return n, true
}

func andExpr(a, b ast.ExprNode) ast.ExprNode {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &ast.BinaryOperationExpr{Op: opcode.LogicAnd, L: &ast.ParenthesesExpr{Expr: a}, R: &ast.ParenthesesExpr{Expr: b}}
}

func hasOuterJoin(n ast.ResultSetNode) bool {
	j, ok := n.(*ast.Join)
	if !ok {
		return false
	}
	if j.Right != nil && (j.Tp == ast.LeftJoin || j.Tp == ast.RightJoin) {
		return true
	}
	return hasOuterJoin(j.Left) || (j.Right != nil && hasOuterJoin(j.Right))
}

// viewMap: how to translate references to a written view's columns.
type viewMap struct {
	alias string
	from  string
	cols  *viewCols
	name  string // the view's name, for errors
}

// expandViewTargets rewrites logical views in the top-level table references
// of a DML statement into their base tables; it returns the extra WHERE and
// the column mappings of views that rename or compute columns.
func (s *Session) expandViewTargets(x *rewrite.Ctx, refs *ast.TableRefsClause, kind string, targets map[string]bool, assigned ...*ast.Assignment) (ast.ExprNode, []*viewMap, error) {
	if refs == nil || refs.TableRefs == nil {
		return nil, nil, nil
	}
	var maps []*viewMap
	var srcs []*source
	collectSources(x, refs.TableRefs, &srcs)
	var cond ast.ExprNode
	for _, src := range srcs {
		if x.LogicalView(src.tn) == nil {
			continue
		}
		isTarget := targets == nil || targets[src.alias] || targets[src.tn.Name.L]
		if lv := x.LogicalView(src.tn); isTarget && lv.Check && !lv.Temptable {
			return nil, nil, rewrite.Unsupported("writing through a view WITH CHECK OPTION over branched tables")
		}
		base, where, from, cols, ok := s.mergeView(x, src.tn)
		if ok && cols != nil && len(srcs) > 1 && kind == "DELETE" {
			ok = false // nothing to map in a DELETE target, but keep it simple
		}
		if !ok {
			if isTarget {
				return nil, nil, mysql.NewError(1288, fmt.Sprintf("The target table %s of the %s is not updatable", src.tn.Name.O, kind))
			}
			continue // read-only use: the rewriter expands it as a derived table
		}
		if where != nil && hasOuterJoin(refs.TableRefs) {
			return nil, nil, rewrite.Unsupported("writing through a view with a WHERE clause inside an outer join")
		}
		if cols != nil {
			maps = append(maps, &viewMap{alias: src.alias, from: from, cols: cols, name: src.tn.Name.O})
		}
		alias := ast.NewCIStr(src.alias)
		src.ts.Source = &ast.TableName{Name: base.Name, Schema: base.Schema}
		src.ts.AsName = alias
		if where != nil {
			where.Accept(&requalifier{alias: alias, from: from})
			cond = andExpr(cond, where)
		}
	}
	return cond, maps, nil
}

// prepareViewDML applies expandViewTargets to INSERT/UPDATE/DELETE.
func (s *Session) prepareViewDML(x *rewrite.Ctx, st ast.StmtNode) error {
	switch n := st.(type) {
	case *ast.UpdateStmt:
		targets := map[string]bool{}
		for _, a := range n.List {
			if a.Column.Table.L != "" {
				targets[a.Column.Table.L] = true
			}
		}
		if len(targets) == 0 {
			targets = nil // single-table form: the one table is the target
		}
		cond, maps, err := s.expandViewTargets(x, n.TableRefs, "UPDATE", targets, n.List...)
		if err != nil {
			return err
		}
		for _, m := range maps {
			if err := m.assignments(n.List); err != nil {
				return err
			}
			for _, a := range n.List {
				a.Expr = m.exprs(x, a.Expr)
			}
			n.Where = m.exprs(x, n.Where)
			if n.Order != nil {
				for _, it := range n.Order.Items {
					it.Expr = m.exprs(x, it.Expr)
				}
			}
			if n.TableRefs != nil {
				m.joinConditions(x, n.TableRefs.TableRefs)
			}
		}
		n.Where = andExpr(n.Where, cond)
	case *ast.DeleteStmt:
		var targets map[string]bool
		if n.IsMultiTable && n.Tables != nil {
			targets = map[string]bool{}
			for _, tn := range n.Tables.Tables {
				targets[tn.Name.L] = true
			}
		}
		cond, maps, err := s.expandViewTargets(x, n.TableRefs, "DELETE", targets)
		if err != nil {
			return err
		}
		for _, m := range maps {
			n.Where = m.exprs(x, n.Where)
			if n.Order != nil {
				for _, it := range n.Order.Items {
					it.Expr = m.exprs(x, it.Expr)
				}
			}
		}
		n.Where = andExpr(n.Where, cond)
	case *ast.InsertStmt:
		if ts, tn := tableSourceOf(n.Table); tn != nil && x.LogicalView(tn) != nil {
			name := tn.Name.O
			var maps []*viewMap
			if base, cols, ok := s.joinViewInsert(x, tn); ok {
				// MySQL inserts into a join view when every column comes
				// from one of its tables.
				ts.Source = &ast.TableName{Name: base.Name, Schema: base.Schema}
				maps = []*viewMap{{cols: cols, name: name}}
			} else {
				var err error
				_, maps, err = s.expandViewTargets(x, n.Table, "INSERT", nil)
				if err != nil {
					return err
				}
			}
			ts.AsName = ast.CIStr{} // INSERT targets take no alias
			for _, m := range maps {
				m.alias = ""
				if len(n.Columns) == 0 {
					for _, c := range m.cols.order {
						if m.cols.plain[strings.ToLower(c)] == "" {
							return mysql.NewError(1471, fmt.Sprintf("The target table %s of the INSERT is not insertable-into", name))
						}
						n.Columns = append(n.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
					}
				}
				for _, c := range n.Columns {
					b, err := m.column(c.Name.O)
					if err != nil {
						return err
					}
					c.Name, c.Table = ast.NewCIStr(b), ast.CIStr{}
				}
				if err := m.assignments(n.OnDuplicate); err != nil {
					return err
				}
				for _, a := range n.OnDuplicate {
					a.Expr = m.exprs(x, a.Expr)
				}
			}
		}
	}
	return nil
}

// column maps a view column assigned by a statement to its base column.
func (m *viewMap) column(name string) (string, error) {
	l := strings.ToLower(name)
	if _, ok := m.cols.expr[l]; !ok {
		return name, nil // not a view column: MySQL reports it later
	}
	if b := m.cols.plain[l]; b != "" {
		return b, nil
	}
	return "", mysql.NewError(1348, fmt.Sprintf("Column '%s' is not updatable", name))
}

func (m *viewMap) assignments(list []*ast.Assignment) error {
	for _, a := range list {
		if a.Column.Table.O != "" && !strings.EqualFold(a.Column.Table.O, m.alias) {
			continue
		}
		b, err := m.column(a.Column.Name.O)
		if err != nil {
			return err
		}
		a.Column.Name = ast.NewCIStr(b)
		if m.alias != "" {
			a.Column.Table = ast.NewCIStr(m.alias)
		}
	}
	return nil
}

// exprs replaces references to the view's columns in e with their
// definitions over the base table.
func (m *viewMap) exprs(x *rewrite.Ctx, e ast.ExprNode) ast.ExprNode {
	if e == nil {
		return nil
	}
	v := &viewColMapper{m: m, x: x}
	out, _ := e.Accept(v)
	return out.(ast.ExprNode)
}

type viewColMapper struct {
	m     *viewMap
	x     *rewrite.Ctx
	depth int
}

func (v *viewColMapper) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		return n, true
	}
	return n, false
}

func (v *viewColMapper) Leave(n ast.Node) (ast.Node, bool) {
	ce, ok := n.(*ast.ColumnNameExpr)
	if !ok || (ce.Name.Table.O != "" && !strings.EqualFold(ce.Name.Table.O, v.m.alias)) {
		return n, true
	}
	def, ok := v.m.cols.expr[ce.Name.Name.L]
	if !ok {
		return n, true
	}
	st, err := v.x.ParseOne("SELECT " + def)
	if err != nil {
		return n, true
	}
	e := st.(*ast.SelectStmt).Fields.Fields[0].Expr
	if v.m.alias != "" {
		e.Accept(&requalifier{alias: ast.NewCIStr(v.m.alias), from: v.m.from})
	} else {
		e.Accept(&unqualifier{})
	}
	return &ast.ParenthesesExpr{Expr: e}, true
}

type unqualifier struct{}

func (unqualifier) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.SubqueryExpr); ok {
		return n, true
	}
	if c, ok := n.(*ast.ColumnName); ok {
		c.Schema, c.Table = ast.CIStr{}, ast.CIStr{}
	}
	return n, false
}
func (unqualifier) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// joinViewInsert: a logical view over a join (no aggregation etc.) whose
// columns are all plain columns of one of its tables, as the target of an
// INSERT.
func (s *Session) joinViewInsert(x *rewrite.Ctx, tn *ast.TableName) (*ast.TableName, *viewCols, bool) {
	lv := x.LogicalView(tn)
	if lv == nil || lv.Temptable || lv.Check {
		return nil, nil, false
	}
	st, err := x.ParseOne(lv.SQL)
	if err != nil {
		return nil, nil, false
	}
	sel, ok := st.(*ast.SelectStmt)
	if !ok || sel.Distinct || sel.GroupBy != nil || sel.Having != nil || sel.Limit != nil || sel.With != nil ||
		sel.From == nil || sel.Fields == nil {
		return nil, nil, false
	}
	if j := sel.From.TableRefs; j == nil || j.Right == nil {
		return nil, nil, false
	}
	var srcs []*source
	collectSources(x, sel.From.TableRefs, &srcs)
	var target *source
	cols := &viewCols{expr: map[string]string{}, plain: map[string]string{}}
	var names []string
	for _, f := range sel.Fields.Fields {
		c, ok := f.Expr.(*ast.ColumnNameExpr)
		if f.WildCard != nil || !ok {
			return nil, nil, false
		}
		var src *source
		for _, cand := range srcs {
			if c.Name.Table.L != "" && strings.EqualFold(cand.alias, c.Name.Table.O) {
				src = cand
			} else if c.Name.Table.L == "" && cand.t != nil && cand.t.HasColumn(c.Name.Name.O) {
				if src != nil {
					return nil, nil, false // ambiguous
				}
				src = cand
			}
		}
		if src == nil || src.t == nil || (target != nil && src != target) {
			return nil, nil, false
		}
		target = src
		name := f.AsName.O
		if name == "" {
			name = c.Name.Name.O
		}
		names = append(names, name)
		cols.expr[strings.ToLower(name)] = q(c.Name.Name.O)
		cols.plain[strings.ToLower(name)] = c.Name.Name.O
	}
	if len(lv.Cols) > 0 {
		if len(lv.Cols) != len(names) {
			return nil, nil, false
		}
		renamed := &viewCols{expr: map[string]string{}, plain: map[string]string{}}
		for i, n := range lv.Cols {
			renamed.expr[strings.ToLower(n)] = cols.expr[strings.ToLower(names[i])]
			renamed.plain[strings.ToLower(n)] = cols.plain[strings.ToLower(names[i])]
		}
		cols, names = renamed, lv.Cols
	}
	cols.order = names
	return target.tn, cols, true
}

// joinConditions maps view column references in ON clauses.
func (m *viewMap) joinConditions(x *rewrite.Ctx, n ast.ResultSetNode) {
	j, ok := n.(*ast.Join)
	if !ok || j == nil {
		return
	}
	if j.On != nil {
		j.On.Expr = m.exprs(x, j.On.Expr)
	}
	if j.Left != nil {
		m.joinConditions(x, j.Left)
	}
	if j.Right != nil {
		m.joinConditions(x, j.Right)
	}
}
