package proxy

import (
	"fmt"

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

// mergeView returns the base table and WHERE of a mergeable logical view.
func (s *Session) mergeView(x *rewrite.Ctx, tn *ast.TableName) (*ast.TableName, ast.ExprNode, bool) {
	for depth := 0; depth < 16; depth++ {
		lv := x.LogicalView(tn)
		if lv == nil {
			return tn, nil, true
		}
		if len(lv.Cols) > 0 {
			return nil, nil, false
		}
		st, err := x.ParseOne(lv.SQL)
		if err != nil {
			return nil, nil, false
		}
		sel, ok := st.(*ast.SelectStmt)
		if !ok || sel.Distinct || sel.GroupBy != nil || sel.Having != nil || sel.Limit != nil || sel.OrderBy != nil ||
			sel.With != nil || len(sel.WindowSpecs) > 0 || sel.From == nil || sel.Fields == nil {
			return nil, nil, false
		}
		ts, base := tableSourceOf(sel.From)
		if base == nil {
			return nil, nil, false
		}
		for _, f := range sel.Fields.Fields {
			if f.WildCard != nil {
				continue
			}
			c, ok := f.Expr.(*ast.ColumnNameExpr)
			if !ok || (f.AsName.O != "" && f.AsName.L != c.Name.Name.L) {
				return nil, nil, false
			}
		}
		if sel.Where != nil && hasSubquery(sel.Where) {
			return nil, nil, false
		}
		_ = ts
		if inner := x.LogicalView(base); inner != nil {
			// A view over a view: only the innermost WHERE is kept below,
			// so require the outer one to have none.
			if sel.Where != nil {
				return nil, nil, false
			}
			tn = base
			continue
		}
		return base, sel.Where, true
	}
	return nil, nil, false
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

type requalifier struct{ alias ast.CIStr }

func (r *requalifier) Enter(n ast.Node) (ast.Node, bool) {
	if c, ok := n.(*ast.ColumnName); ok {
		c.Schema, c.Table = ast.CIStr{}, r.alias
	}
	return n, false
}
func (r *requalifier) Leave(n ast.Node) (ast.Node, bool) { return n, true }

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

// expandViewTargets rewrites logical views in the top-level table references
// of a DML statement into their base tables; it returns the extra WHERE.
func (s *Session) expandViewTargets(x *rewrite.Ctx, refs *ast.TableRefsClause, kind string, targets map[string]bool) (ast.ExprNode, error) {
	if refs == nil || refs.TableRefs == nil {
		return nil, nil
	}
	var srcs []*source
	collectSources(x, refs.TableRefs, &srcs)
	var cond ast.ExprNode
	for _, src := range srcs {
		if x.LogicalView(src.tn) == nil {
			continue
		}
		base, where, ok := s.mergeView(x, src.tn)
		isTarget := targets == nil || targets[src.alias] || targets[src.tn.Name.L]
		if !ok {
			if isTarget {
				return nil, mysql.NewError(1288, fmt.Sprintf("The target table %s of the %s is not updatable", src.tn.Name.O, kind))
			}
			continue // read-only use: the rewriter expands it as a derived table
		}
		if where != nil && hasOuterJoin(refs.TableRefs) {
			return nil, rewrite.Unsupported("writing through a view with a WHERE clause inside an outer join")
		}
		alias := ast.NewCIStr(src.alias)
		src.ts.Source = &ast.TableName{Name: base.Name, Schema: base.Schema}
		src.ts.AsName = alias
		if where != nil {
			where.Accept(&requalifier{alias: alias})
			cond = andExpr(cond, where)
		}
	}
	return cond, nil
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
		cond, err := s.expandViewTargets(x, n.TableRefs, "UPDATE", targets)
		if err != nil {
			return err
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
		cond, err := s.expandViewTargets(x, n.TableRefs, "DELETE", targets)
		if err != nil {
			return err
		}
		n.Where = andExpr(n.Where, cond)
	case *ast.InsertStmt:
		if ts, tn := tableSourceOf(n.Table); tn != nil && x.LogicalView(tn) != nil {
			if _, err := s.expandViewTargets(x, n.Table, "INSERT", nil); err != nil {
				return err
			}
			ts.AsName = ast.CIStr{} // INSERT targets take no alias
		}
	}
	return nil
}
