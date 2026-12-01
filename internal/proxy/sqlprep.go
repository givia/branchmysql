package proxy

import (
	"fmt"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// SQL-level prepared statements (PREPARE / EXECUTE / DEALLOCATE PREPARE) are
// emulated per session: MySQL would execute the stored text without the
// proxy seeing it, bypassing branching. EXECUTE binds the user variables'
// values and runs the text through the normal path.

type sqlPrepared struct {
	text   string
	native bool // unparseable text not touching branched tables: MySQL keeps it
}

func (s *Session) doPrepare(x *rewrite.Ctx, n *ast.PrepareStmt, sql string) (*mysql.Result, error) {
	text := n.SQLText
	if n.SQLVar != nil {
		r, err := s.be.Execute("SELECT @" + catalog.QuoteIdent(n.SQLVar.Name))
		if err != nil {
			return nil, err
		}
		if null, _ := r.IsNull(0, 0); null {
			return nil, mysql.NewError(1064, "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'NULL' at line 1")
		}
		text, _ = r.GetString(0, 0)
	}
	if s.sqlPrep == nil {
		s.sqlPrep = map[string]*sqlPrepared{}
	}
	name := strings.ToLower(n.Name)
	stmts, _, err := s.parser.Parse(text, "", "")
	if err != nil || len(stmts) != 1 {
		if s.mentionsManaged(text) {
			if err == nil {
				err = fmt.Errorf("one statement expected")
			}
			return nil, rewrite.Unsupported(fmt.Sprintf("this prepared statement on branched tables (parser: %v)", err))
		}
		r, err := s.passthrough(sql, nil, false)
		if err == nil {
			s.sqlPrep[name] = &sqlPrepared{text: text, native: true}
		}
		return r, err
	}
	if !s.touchesManaged(x, stmts[0]) {
		// Nothing branched: MySQL prepares and executes it natively, with
		// its own parameter checks.
		r, err := s.passthrough(sql, nil, false)
		if err == nil {
			s.sqlPrep[name] = &sqlPrepared{text: text, native: true}
		}
		return r, err
	}
	// Let MySQL check the statement as written (prepare-time errors such as
	// duplicate columns); it is never executed there. Not with logical views:
	// MySQL would see their physical placeholders, which differ.
	if !s.usesLogicalView(x, stmts[0]) {
		check := text
		// INSERT without a column list: the physical table has more columns.
		if ins, ok := stmts[0].(*ast.InsertStmt); ok && len(ins.Columns) == 0 && !ins.Setlist {
			if _, tn := tableSourceOf(ins.Table); tn != nil {
				if t := x.ManagedTable(tn); t != nil {
					for _, c := range t.Columns {
						ins.Columns = append(ins.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
					}
					if txt, err := x.Restore(ins); err == nil {
						check = txt
					}
				}
			}
		}
		if _, err := s.be.Execute("PREPARE `_bm_check` FROM " + catalog.QuoteString(check, s.noBackslash)); err != nil {
			return nil, err
		}
		_, _ = s.be.Execute("DEALLOCATE PREPARE `_bm_check`")
	}
	if prev := s.sqlPrep[name]; prev != nil && prev.native {
		_, _ = s.be.Execute("DEALLOCATE PREPARE " + catalog.QuoteIdent(n.Name))
	}
	s.sqlPrep[name] = &sqlPrepared{text: text}
	return &mysql.Result{StatusMessage: "Statement prepared"}, nil
}

func (s *Session) doExecute(n *ast.ExecuteStmt, sql string) (*mysql.Result, error) {
	var err error
	p := s.sqlPrep[strings.ToLower(n.Name)]
	if p == nil {
		return nil, mysql.NewError(1243, fmt.Sprintf("Unknown prepared statement handler (%s) given to EXECUTE", n.Name))
	}
	if p.native {
		return s.passthrough(sql, nil, false)
	}
	args := []any{}
	if len(n.UsingVars) > 0 {
		var vars []string
		for _, v := range n.UsingVars {
			ve, ok := v.(*ast.VariableExpr)
			if !ok || ve.IsSystem {
				return nil, rewrite.Unsupported("EXECUTE ... USING with something other than user variables")
			}
			vars = append(vars, "@"+catalog.QuoteIdent(ve.Name))
		}
		r, err := s.be.Execute("SELECT " + strings.Join(vars, ", "))
		if err != nil {
			return nil, err
		}
		for i := range vars {
			if null, _ := r.IsNull(0, i); null {
				args = append(args, nil)
				continue
			}
			v, _ := r.GetValue(0, i)
			switch x := v.(type) {
			case []byte:
				args = append(args, string(x))
			default:
				args = append(args, x)
			}
		}
	}
	stmts, _, _ := s.parser.Parse(p.text, "", "")
	if want := rewrite.CountParams(stmts[0]); want != len(args) {
		return nil, mysql.NewError(1210, "Incorrect arguments to EXECUTE")
	}
	// Column names come from the text as prepared (max(a), not MAX(`a`)).
	rewrite.PreserveFieldNames(stmts[0])
	// Substitute the values in the parsed statement and run it as a plain
	// query (text rows, as the client expects from COM_QUERY).
	if err := rewrite.BindParams(stmts[0], args); err != nil {
		return nil, err
	}
	var text string
	if ex, ok := stmts[0].(*ast.ExplainStmt); ok {
		// Restoring an ExplainStmt adds TiDB's FORMAT = 'row': keep the
		// prepared text's own EXPLAIN prefix.
		inner, err := s.ctx().Restore(ex.Stmt)
		if err != nil {
			return nil, err
		}
		text = explainPrefix.FindString(p.text) + inner
	} else if text, err = s.ctx().Restore(stmts[0]); err != nil {
		return nil, err
	}
	return s.handle0(text, nil, false)
}

func (s *Session) doDeallocate(n *ast.DeallocateStmt, sql string) (*mysql.Result, error) {
	name := strings.ToLower(n.Name)
	p := s.sqlPrep[name]
	if p == nil {
		return nil, mysql.NewError(1243, fmt.Sprintf("Unknown prepared statement handler (%s) given to DEALLOCATE PREPARE", n.Name))
	}
	delete(s.sqlPrep, name)
	if p.native {
		return s.passthrough(sql, nil, false)
	}
	return &mysql.Result{}, nil
}

// doCreateLike copies a branched table's application-level definition
// (as SHOW CREATE TABLE shows it; foreign keys are not copied, as in MySQL).
func (s *Session) doCreateLike(x *rewrite.Ctx, n *ast.CreateTableStmt, src *catalog.Table) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	keep, err := s.logicalBody(src)
	if err != nil {
		return nil, err
	}
	head := "CREATE "
	if n.TemporaryKeyword != ast.TemporaryNone {
		head += "TEMPORARY "
	}
	head += "TABLE "
	if n.IfNotExists {
		head += "IF NOT EXISTS "
	}
	name := catalog.QuoteIdent(n.Table.Name.O)
	if n.Table.Schema.O != "" {
		name = catalog.QuoteIdent(n.Table.Schema.O) + "." + name
	}
	res, err := s.exec(head+name+" (\n"+strings.Join(keep, "\n"), false)
	if err != nil {
		return nil, err
	}
	s.captureWarnings(res)
	if n.TemporaryKeyword != ast.TemporaryNone {
		if s.tempTables == nil {
			s.tempTables = map[string]bool{}
		}
		s.tempTables[s.tempKey(n.Table)] = true
	}
	if s.p.cfg.AutoManage && n.TemporaryKeyword == ast.TemporaryNone && (n.Table.Schema.O == "" || n.Table.Schema.O == s.p.cat.DB) {
		if err := s.p.cat.ManageTables(s.be, []string{n.Table.Name.O}); err != nil {
			s.logf("auto-manage %s: not branched: %v", n.Table.Name.O, err)
		}
	}
	return res, nil
}

// doCreateWithFKs creates a table whose foreign keys reference branched
// tables: the physical constraints can't exist (the parents' keys include
// branch and revision), so the table is created without them and branched
// right away, keeping them as logical foreign keys.
func (s *Session) doCreateWithFKs(x *rewrite.Ctx, n *ast.CreateTableStmt) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	if n.TemporaryKeyword != ast.TemporaryNone || (n.Table.Schema.O != "" && n.Table.Schema.O != s.p.cat.DB) {
		return nil, rewrite.Unsupported("temporary or cross-database tables with foreign keys to branched tables")
	}
	var fks []*catalog.ForeignKey
	var keep []*ast.Constraint
	seq := 0
	for _, c := range n.Constraints {
		if c.Tp != ast.ConstraintForeignKey {
			keep = append(keep, c)
			continue
		}
		seq++
		parent := x.ManagedTable(c.Refer.Table)
		if parent == nil {
			return nil, rewrite.Unsupported("a table with foreign keys to both branched and unbranched tables")
		}
		fk := &catalog.ForeignKey{Name: c.Name, Parent: parent.Name, OnDelete: "RESTRICT", OnUpdate: "RESTRICT"}
		if c.Refer.OnUpdate != nil {
			switch c.Refer.OnUpdate.ReferOpt {
			case ast.ReferOptionCascade:
				fk.OnUpdate = "CASCADE"
			case ast.ReferOptionSetNull:
				fk.OnUpdate = "SET NULL"
			}
		}
		if fk.Name == "" {
			fk.Name = fmt.Sprintf("%s_ibfk_%d", n.Table.Name.O, seq)
		}
		for _, k := range c.Keys {
			fk.Cols = append(fk.Cols, k.Column.Name.O)
		}
		for _, k := range c.Refer.IndexPartSpecifications {
			fk.ParentCols = append(fk.ParentCols, k.Column.Name.O)
		}
		if len(fk.ParentCols) == 0 {
			fk.ParentCols = parent.PK
		}
		if c.Refer.OnDelete != nil {
			switch c.Refer.OnDelete.ReferOpt {
			case ast.ReferOptionCascade:
				fk.OnDelete = "CASCADE"
			case ast.ReferOptionSetNull:
				fk.OnDelete = "SET NULL"
			case ast.ReferOptionNoOption, ast.ReferOptionRestrict, ast.ReferOptionNoAction:
			default:
				return nil, rewrite.Unsupported("ON DELETE SET DEFAULT")
			}
		}
		ok := sameSet(parent.PK, fk.ParentCols)
		for _, u := range parent.Uniques {
			ok = ok || sameSet(u.Cols, fk.ParentCols)
		}
		if !ok {
			return nil, rewrite.Unsupported(fmt.Sprintf("foreign key '%s' that does not reference a primary or UNIQUE key", fk.Name))
		}
		fks = append(fks, fk)
		// MySQL creates an index for the foreign key columns; so do we.
		keep = append(keep, &ast.Constraint{Tp: ast.ConstraintIndex, Name: fk.Name, Keys: c.Keys})
	}
	n.Constraints = keep
	r, err := s.runDDL(x, n)
	if err != nil {
		return nil, err
	}
	name := n.Table.Name.O
	if err := s.p.cat.ManageTables(s.be, []string{name}); err != nil {
		_, _ = s.be.Execute("DROP TABLE " + catalog.QuoteIdent(name))
		return nil, err
	}
	t := s.p.cat.Table(name)
	return r, s.p.cat.SetConstraints(s.be, name, t.Uniques, fks, t.IndexDefs)
}

func (s *Session) usesLogicalView(x *rewrite.Ctx, st ast.Node) bool {
	for _, tn := range rewrite.TableNames(st) {
		if x.LogicalView(tn) != nil {
			return true
		}
	}
	return false
}

// logicalBody returns the lines after "CREATE TABLE name (" of a branched
// table's application-level definition, foreign keys left out.
func (s *Session) logicalBody(src *catalog.Table) ([]string, error) {
	r, err := s.showCreateTable("SHOW CREATE TABLE "+catalog.QuoteIdent(s.p.cat.DB)+"."+catalog.QuoteIdent(src.Name), src)
	if err != nil {
		return nil, err
	}
	// The rebuilt result holds raw rows only (what is sent to clients).
	if len(r.RowDatas) != 1 {
		return nil, fmt.Errorf("internal: SHOW CREATE TABLE %s returned %d rows", src.Name, len(r.RowDatas))
	}
	vals, err := r.RowDatas[0].Parse(r.Fields, false, nil)
	if err != nil {
		return nil, err
	}
	ddl := string(vals[col(r, "Create Table")].AsString())
	lines := strings.Split(ddl, "\n")
	var keep []string
	for _, l := range lines[1:] {
		if strings.HasPrefix(strings.TrimSpace(l), "CONSTRAINT ") && strings.Contains(l, "FOREIGN KEY") {
			continue
		}
		keep = append(keep, l)
	}
	// Fix the trailing comma of the last column/key line.
	for i := len(keep) - 1; i >= 0; i-- {
		if strings.HasPrefix(keep[i], ")") {
			if i > 0 {
				keep[i-1] = strings.TrimSuffix(keep[i-1], ",")
			}
			break
		}
	}
	return keep, nil
}
