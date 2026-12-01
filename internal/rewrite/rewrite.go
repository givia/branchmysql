package rewrite

import (
	"fmt"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/opcode"
	driver "github.com/pingcap/tidb/pkg/parser/test_driver"

	"github.com/givia/branchmysql/internal/catalog"
)

// Special table names understood by the rewriter inside SQL that the proxy
// generates itself. They never come from applications (the _bm_ prefix is
// reserved).
const (
	// MetaViewName is replaced by the visible-rows view of Ctx.MetaTable that
	// also exposes _bm_branch and _bm_rev.
	MetaViewName = "_bm_meta_view"
)

// Ctx carries everything needed to rewrite statements for one session.
type Ctx struct {
	Cat         *catalog.Catalog
	CurrentDB   string
	Chain       []catalog.Level
	Opts        Options
	Parser      *parser.Parser
	NoBackslash bool

	// MetaTable is the table behind MetaViewName (set for generated SQL).
	MetaTable *catalog.Table

	// InfoSchema, when set, returns a replacement SELECT for an
	// information_schema table (lower-case name), or "" to leave it.
	InfoSchema func(table string) string

	// ColumnNames, when set, returns the result column names of a SELECT
	// (MySQL's own expansion of *).
	ColumnNames func(sql string) ([]string, error)

	// Shadowed holds the session's temporary tables ("db.name", lower
	// case): they hide branched tables and views of the same name.
	Shadowed map[string]bool
}

func (x *Ctx) shadowed(schema, name string) bool {
	return x.Shadowed[strings.ToLower(schema+"."+name)]
}

// Unsupported builds the error returned for SQL the PoC refuses to run.
func Unsupported(what string) error {
	return mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, "BranchMySQL does not support "+what)
}

// LogicalView resolves a table name to a logical view, or nil.
func (x *Ctx) LogicalView(tn *ast.TableName) *catalog.View {
	schema := tn.Schema.O
	if schema == "" {
		schema = x.CurrentDB
	}
	if schema != x.Cat.DB || x.shadowed(schema, tn.Name.O) {
		return nil
	}
	return x.Cat.View(tn.Name.O)
}

// applyViewColumns names a view's columns from CREATE VIEW v (a, b, ...).
func applyViewColumns(rs ast.ResultSetNode, cols []string) error {
	var sel *ast.SelectStmt
	switch s := rs.(type) {
	case *ast.SelectStmt:
		sel = s
	case *ast.SetOprStmt:
		if s.SelectList != nil && len(s.SelectList.Selects) > 0 {
			sel, _ = s.SelectList.Selects[0].(*ast.SelectStmt)
		}
	}
	if sel == nil || sel.Fields == nil || len(sel.Fields.Fields) != len(cols) {
		return Unsupported("a view column list that doesn't match its SELECT list")
	}
	for i, f := range sel.Fields.Fields {
		if f.WildCard != nil {
			return Unsupported("a view column list with SELECT *")
		}
		f.AsName = ast.NewCIStr(cols[i])
	}
	return nil
}

// ManagedTable resolves a table name to a managed table, or nil.
func (x *Ctx) ManagedTable(tn *ast.TableName) *catalog.Table {
	schema := tn.Schema.O
	if schema == "" {
		schema = x.CurrentDB
	}
	if schema != x.Cat.DB || x.shadowed(schema, tn.Name.O) {
		return nil
	}
	return x.Cat.Table(tn.Name.O)
}

// Restore renders an AST node back to SQL.
func (x *Ctx) Restore(n ast.Node) (string, error) {
	flags := format.RestoreStringSingleQuotes | format.RestoreKeyWordUppercase | format.RestoreNameBackQuotes | format.RestoreStringWithoutDefaultCharset
	if !x.NoBackslash {
		flags |= format.RestoreStringEscapeBackslash
	}
	var sb strings.Builder
	if err := n.Restore(format.NewRestoreCtx(flags, &sb)); err != nil {
		return "", err
	}
	return sb.String(), nil
}

// ParseOne parses a single statement.
func (x *Ctx) ParseOne(sql string) (ast.StmtNode, error) {
	stmts, _, err := x.Parser.Parse(sql, "", "")
	if err != nil {
		return nil, err
	}
	if len(stmts) != 1 {
		return nil, Unsupported("multiple statements in one query")
	}
	return stmts[0], nil
}

// Result of a rewrite.
type Result struct {
	Changed bool
	Tables  map[string]*catalog.Table // managed tables read
	Aliases map[string]*catalog.Table // derived-table alias -> managed table
}

// Rewrite replaces managed table references in read positions of n.
// skip lists table sources that must stay physical (write targets of
// generated DML).
func (x *Ctx) Rewrite(n ast.Node, skip ...*ast.TableSource) (*Result, error) {
	v := &visitor{x: x, ctes: map[string]bool{}, skip: map[*ast.TableSource]bool{}, res: &Result{Tables: map[string]*catalog.Table{}, Aliases: map[string]*catalog.Table{}}}
	for _, s := range skip {
		v.skip[s] = true
	}
	n.Accept(&rowidFinder{found: &v.rowid, name: "_rowid"})
	n.Accept(&rowidFinder{found: &v.hiddenKey, name: catalog.HiddenPK})
	n.Accept(v)
	if v.err != nil {
		return nil, v.err
	}
	if v.res.Changed {
		n.Accept(&parenUnwrapper{})
	}
	return v.res, nil
}

// parenUnwrapper drops the parentheses of a single parenthesized table in a
// join, "a LEFT JOIN (b) ON ...": once b is a derived table, MySQL does not
// accept "((SELECT ...) AS b)" there.
type parenUnwrapper struct{}

func (parenUnwrapper) Enter(n ast.Node) (ast.Node, bool) {
	if j, ok := n.(*ast.Join); ok {
		for _, side := range []*ast.ResultSetNode{&j.Left, &j.Right} {
			if inner, ok := (*side).(*ast.Join); ok && inner != nil && inner.Right == nil && inner.Left != nil {
				if ts, ok := inner.Left.(*ast.TableSource); ok {
					if _, derived := ts.Source.(*ast.SelectStmt); derived {
						*side = ts
					}
				}
			}
		}
	}
	return n, false
}
func (parenUnwrapper) Leave(n ast.Node) (ast.Node, bool) { return n, true }

type visitor struct {
	depth  int
	x      *Ctx
	frames []ast.Node
	ctes   map[string]bool
	skip   map[*ast.TableSource]bool
	res    *Result
	err    error
	rowid  bool // the statement uses _rowid
	// hiddenKey: the statement (the proxy's own) uses the invisible row id
	// of tables without a primary key.
	hiddenKey bool
}

type rowidFinder struct {
	found *bool
	name  string
}

func (f *rowidFinder) Enter(n ast.Node) (ast.Node, bool) {
	if c, ok := n.(*ast.ColumnName); ok && c.Name.L == f.name {
		*f.found = true
	}
	return n, *f.found
}
func (f *rowidFinder) Leave(n ast.Node) (ast.Node, bool) { return n, true }

func (v *visitor) addWith(w *ast.WithClause) {
	if w == nil {
		return
	}
	for _, c := range w.CTEs {
		v.ctes[c.Name.L] = true
	}
}

func (v *visitor) Enter(n ast.Node) (ast.Node, bool) {
	if v.err != nil {
		return n, true
	}
	switch n := n.(type) {
	case *ast.SelectStmt:
		v.addWith(n.With)
		v.frames = append(v.frames, n)
	case *ast.SetOprStmt:
		v.addWith(n.With)
		v.frames = append(v.frames, n)
	case *ast.UpdateStmt:
		v.addWith(n.With)
		v.frames = append(v.frames, n)
	case *ast.DeleteStmt:
		v.addWith(n.With)
		v.frames = append(v.frames, n)
	case *ast.InsertStmt:
		// The INSERT target is a write position, never a read.
		if n.Table != nil && n.Table.TableRefs != nil {
			if ts, ok := n.Table.TableRefs.Left.(*ast.TableSource); ok {
				v.skip[ts] = true
			}
		}
		v.frames = append(v.frames, n)
	case *ast.TableSource:
		if v.skip[n] {
			return n, true
		}
		tn, ok := n.Source.(*ast.TableName)
		if !ok {
			return n, false
		}
		if tn.Schema.L == "information_schema" && v.x.InfoSchema != nil {
			if sql := v.x.InfoSchema(tn.Name.L); sql != "" {
				stmt, err := v.x.ParseOne(sql)
				if err != nil {
					v.err = fmt.Errorf("internal: parse information_schema view: %w", err)
					return n, true
				}
				if n.AsName.L == "" {
					n.AsName = tn.Name
				}
				n.Source = stmt.(ast.ResultSetNode)
				v.res.Changed = true
				return n, true
			}
		}
		if lv := v.x.LogicalView(tn); lv != nil {
			if v.depth > 32 {
				v.err = fmt.Errorf("views nested too deeply")
				return n, true
			}
			stmt, err := v.x.ParseOne(lv.SQL)
			if err != nil {
				v.err = fmt.Errorf("internal: parse view %s: %w", lv.Name, err)
				return n, true
			}
			rs, ok := stmt.(ast.ResultSetNode)
			if !ok {
				v.err = fmt.Errorf("internal: view %s is not a SELECT", lv.Name)
				return n, true
			}
			if len(lv.Cols) > 0 {
				if err := applyViewColumns(rs, lv.Cols); err != nil {
					// SELECT * (or a list MySQL expands differently): ask
					// MySQL for the columns, then rename them by position.
					wrapped, werr := v.renameViewColumns(lv)
					if werr != nil {
						v.err = werr
						return n, true
					}
					rs = wrapped
				}
			}
			if n.AsName.L == "" {
				n.AsName = tn.Name
			}
			n.Source = rs
			v.res.Changed = true
			v.depth++
			// Visit the view's SELECT too: its own tables and views are rewritten.
			return n, false
		}
		var t *catalog.Table
		meta := false
		if tn.Schema.O == "" && tn.Name.O == MetaViewName && v.x.MetaTable != nil {
			t, meta = v.x.MetaTable, true
		} else {
			if tn.Schema.O == "" && v.ctes[tn.Name.L] {
				return n, true
			}
			t = v.x.ManagedTable(tn)
		}
		if t == nil {
			return n, true
		}
		if len(tn.PartitionNames) > 0 {
			v.err = Unsupported("PARTITION selection on branched tables")
			return n, true
		}
		if sel, ok := v.top().(*ast.SelectStmt); ok && sel.LockInfo != nil && sel.LockInfo.LockType != ast.SelectLockNone {
			v.err = Unsupported("locking reads (FOR UPDATE / FOR SHARE) in this position on branched tables")
			return n, true
		}
		alias := n.AsName
		if alias.L == "" {
			alias = tn.Name
		}
		view := &View{Table: t, Chain: v.x.Chain, Meta: meta}
		// MySQL's _rowid names a single-column integer primary key.
		view.RowID = v.rowid && len(t.PK) == 1 && len(t.PKKind) == 1 && t.PKKind[0] != catalog.KeyString
		view.HiddenKey = v.hiddenKey && t.HiddenKey()
		if v.x.Opts.PointLookups {
			view.Point = v.pointKey(t, alias.L)
		}
		sql := view.SQL(v.x.Opts)
		if len(tn.IndexHints) > 0 {
			// Index hints apply to the physical scan (the index names are
			// the application's), so MySQL also validates them (1176, 1221).
			var hints []string
			flags := format.RestoreKeyWordUppercase | format.RestoreNameBackQuotes
			for _, h := range tn.IndexHints {
				var sb strings.Builder
				if err := h.Restore(format.NewRestoreCtx(flags, &sb)); err != nil {
					v.err = err
					return n, true
				}
				hints = append(hints, sb.String())
			}
			from := q(t.Name) + " AS `_bm_t`"
			sql = strings.ReplaceAll(sql, from, from+" "+strings.Join(hints, " "))
		}
		stmt, err := v.x.ParseOne(sql)
		if err != nil {
			v.err = fmt.Errorf("internal: parse view: %w (%s)", err, sql)
			return n, true
		}
		n.Source = stmt.(*ast.SelectStmt)
		n.AsName = alias
		v.res.Changed = true
		v.res.Tables[t.Name] = t
		v.res.Aliases[alias.O] = t
		return n, true
	}
	return n, false
}

func (v *visitor) Leave(n ast.Node) (ast.Node, bool) {
	switch n.(type) {
	case *ast.SelectStmt, *ast.SetOprStmt, *ast.UpdateStmt, *ast.DeleteStmt, *ast.InsertStmt:
		v.frames = v.frames[:len(v.frames)-1]
	}
	return n, v.err == nil
}

func (v *visitor) top() ast.Node {
	if len(v.frames) == 0 {
		return nil
	}
	return v.frames[len(v.frames)-1]
}

// pointKey returns one constant per PK column if the enclosing SELECT's
// WHERE clause has top-level conjuncts alias.pk = constant for all of them.
// Equality on a column is null-rejecting, so restricting the derived table to
// that key cannot change the result even under outer joins.
func (v *visitor) pointKey(t *catalog.Table, alias string) []string {
	sel, ok := v.top().(*ast.SelectStmt)
	if !ok || sel.Where == nil || sel.From == nil {
		return nil
	}
	single := false
	if j := sel.From.TableRefs; j != nil && j.Right == nil {
		_, single = j.Left.(*ast.TableSource)
	}
	vals := make([]string, len(t.PK))
	found := 0
	for _, c := range Conjuncts(sel.Where) {
		col, val := EqualityConst(c)
		if col == nil {
			continue
		}
		if col.Table.L != "" && col.Table.L != alias {
			continue
		}
		if col.Table.L == "" && !single {
			continue
		}
		i := t.PKIndex(col.Name.O)
		if i < 0 || vals[i] != "" {
			continue
		}
		s, err := v.x.Restore(val)
		if err != nil {
			return nil
		}
		vals[i] = s
		found++
	}
	if found != len(t.PK) {
		return nil
	}
	return vals
}

// Conjuncts splits an expression on top-level AND.
func Conjuncts(e ast.ExprNode) []ast.ExprNode {
	switch x := e.(type) {
	case *ast.BinaryOperationExpr:
		if x.Op == opcode.LogicAnd {
			return append(Conjuncts(x.L), Conjuncts(x.R)...)
		}
	case *ast.ParenthesesExpr:
		return Conjuncts(x.Expr)
	}
	return []ast.ExprNode{e}
}

// EqualityConst matches `column = constant` (either side).
func EqualityConst(e ast.ExprNode) (*ast.ColumnName, ast.ExprNode) {
	b, ok := e.(*ast.BinaryOperationExpr)
	if !ok || b.Op != opcode.EQ {
		return nil, nil
	}
	if c, ok := b.L.(*ast.ColumnNameExpr); ok && IsConst(b.R) {
		return c.Name, b.R
	}
	if c, ok := b.R.(*ast.ColumnNameExpr); ok && IsConst(b.L) {
		return c.Name, b.L
	}
	return nil, nil
}

// IsConst reports whether e is a literal (optionally negated).
func IsConst(e ast.ExprNode) bool {
	switch x := e.(type) {
	case *driver.ParamMarkerExpr:
		return false
	case ast.ValueExpr:
		return true
	case *ast.UnaryOperationExpr:
		return x.Op == opcode.Minus && IsConst(x.V)
	case *ast.ParenthesesExpr:
		return IsConst(x.Expr)
	}
	return false
}

// ConstValue extracts the Go value of a constant expression.
func ConstValue(e ast.ExprNode) (any, bool) {
	switch x := e.(type) {
	case *driver.ParamMarkerExpr:
		return nil, false
	case ast.ValueExpr:
		return x.GetValue(), true
	case *ast.ParenthesesExpr:
		return ConstValue(x.Expr)
	case *ast.UnaryOperationExpr:
		if x.Op != opcode.Minus {
			return nil, false
		}
		v, ok := ConstValue(x.V)
		if !ok {
			return nil, false
		}
		switch n := v.(type) {
		case int64:
			return -n, true
		case uint64:
			if n <= 1<<63 {
				return -int64(n), true
			}
		}
	}
	return nil, false
}

// TableNames collects every table name referenced anywhere in n.
func TableNames(n ast.Node) []*ast.TableName {
	c := &nameCollector{}
	n.Accept(c)
	return c.names
}

type nameCollector struct{ names []*ast.TableName }

func (c *nameCollector) Enter(n ast.Node) (ast.Node, bool) {
	if tn, ok := n.(*ast.TableName); ok {
		c.names = append(c.names, tn)
	}
	return n, false
}
func (c *nameCollector) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// CountParams counts ? markers.
func CountParams(n ast.Node) int {
	c := &paramCounter{}
	n.Accept(c)
	return c.n
}

type paramCounter struct{ n int }

func (c *paramCounter) Enter(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*driver.ParamMarkerExpr); ok {
		c.n++
	}
	return n, false
}
func (c *paramCounter) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// BindParams replaces ? markers (in order of appearance) with literals.
func BindParams(n ast.Node, args []any) error {
	b := &binder{args: args}
	n.Accept(b)
	if b.err != nil {
		return b.err
	}
	if b.i != len(args) {
		return fmt.Errorf("statement has %d parameters, got %d", b.i, len(args))
	}
	return nil
}

type binder struct {
	args []any
	i    int
	err  error
}

func (b *binder) Enter(n ast.Node) (ast.Node, bool) { return n, false }
func (b *binder) Leave(n ast.Node) (ast.Node, bool) {
	if pm, ok := n.(*driver.ParamMarkerExpr); ok {
		if b.i >= len(b.args) {
			b.err = fmt.Errorf("not enough parameters")
			return n, false
		}
		v := b.args[b.i]
		b.i++
		_ = pm
		return ast.NewValueExpr(v, "", ""), true
	}
	return n, true
}

// PreserveFieldNames gives every unaliased expression in a select list an
// alias equal to its original text. MySQL names such result columns after the
// text as written; after rewriting, the restored text would differ (quoting,
// keyword case) and so would the column names clients see. Plain column
// references keep their natural name. Call before Rewrite, so only the
// application's own SELECTs are affected.
func PreserveFieldNames(n ast.Node) {
	n.Accept(&fieldNamer{})
}

type fieldNamer struct{}

func (f *fieldNamer) Enter(n ast.Node) (ast.Node, bool) {
	if fl, ok := n.(*ast.FieldList); ok {
		for _, field := range fl.Fields {
			if field.WildCard != nil || field.AsName.O != "" || field.Expr == nil {
				continue
			}
			if _, isCol := field.Expr.(*ast.ColumnNameExpr); isCol {
				continue
			}
			// A literal is named after its value ('0' -> 0), which the
			// rewrite doesn't change.
			if _, isLit := field.Expr.(ast.ValueExpr); isLit {
				continue
			}
			if txt := strings.TrimSpace(field.Text()); txt != "" {
				field.AsName = ast.NewCIStr(txt)
			}
		}
	}
	return n, false
}
func (f *fieldNamer) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// renameViewColumns builds SELECT c1 AS col1, ... FROM (<view>) for a view
// whose column list renames a SELECT * by position.
func (v *visitor) renameViewColumns(lv *catalog.View) (ast.ResultSetNode, error) {
	if v.x.ColumnNames == nil {
		return nil, Unsupported("a view column list over SELECT *")
	}
	names, err := v.x.ColumnNames(lv.SQL)
	if err != nil {
		return nil, err
	}
	if len(names) != len(lv.Cols) {
		return nil, mysql.NewError(1353, "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts")
	}
	var fields []string
	for i, n := range names {
		fields = append(fields, "`_bm_vc`."+q(n)+" AS "+q(lv.Cols[i]))
	}
	st, err := v.x.ParseOne("SELECT " + strings.Join(fields, ", ") + " FROM (" + lv.SQL + ") AS `_bm_vc`")
	if err != nil {
		return nil, err
	}
	return st.(ast.ResultSetNode), nil
}
