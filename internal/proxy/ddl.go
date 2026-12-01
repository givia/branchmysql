package proxy

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// Schema changes on branched tables. The schema is shared by every branch
// (DDL changes the physical table); the data stays per branch. Changes that
// would break the physical layout or a logical constraint are refused.

func (s *Session) ddlPrologue() error {
	if s.inTx { // DDL commits implicitly in MySQL
		if _, err := s.commitTx(); err != nil {
			return err
		}
	}
	return nil
}

func isKeyColumn(t *catalog.Table, refs []catalog.ChildRef, col string) string {
	if t.PKIndex(col) >= 0 {
		return "primary key"
	}
	for _, u := range t.Uniques {
		for _, c := range u.Cols {
			if strings.EqualFold(c, col) {
				return "UNIQUE key " + u.Name
			}
		}
	}
	for _, f := range t.FKs {
		for _, c := range f.Cols {
			if strings.EqualFold(c, col) {
				return "foreign key " + f.Name
			}
		}
	}
	for _, r := range refs {
		for _, c := range r.FK.ParentCols {
			if strings.EqualFold(c, col) {
				return "foreign key " + r.FK.Name + " of " + r.Child.Name
			}
		}
	}
	return ""
}

// branchIndexParts turns an index's columns into the physical layout:
// (branch_id, cols..., pk... not already listed, revision DESC).
func branchIndexParts(t *catalog.Table, parts []*ast.IndexPartSpecification) ([]*ast.IndexPartSpecification, error) {
	col := func(n string, desc bool) *ast.IndexPartSpecification {
		return &ast.IndexPartSpecification{Column: &ast.ColumnName{Name: ast.NewCIStr(n)}, Desc: desc}
	}
	out := []*ast.IndexPartSpecification{col(catalog.ColBranch, false)}
	listed := map[string]bool{}
	for _, p := range parts {
		if p.Expr != nil || p.Column == nil {
			return nil, rewrite.Unsupported("functional index parts on branched tables")
		}
		if catalog.IsMetaColumn(p.Column.Name.O) {
			return nil, mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'key column'", p.Column.Name.O))
		}
		p.Desc = false
		out = append(out, p)
		// A key column already in the index (even as a prefix) is not
		// appended again: MySQL refuses duplicate columns (1060), and
		// InnoDB appends the full primary key to secondary indexes anyway.
		listed[strings.ToLower(p.Column.Name.O)] = true
	}
	for _, pk := range t.PK {
		if !listed[strings.ToLower(pk)] {
			out = append(out, col(pk, false))
		}
	}
	return append(out, col(catalog.ColRevision, true)), nil
}

func newUnique(name string, parts []*ast.IndexPartSpecification) (*catalog.UniqueKey, error) {
	u := &catalog.UniqueKey{Name: name}
	for _, p := range parts {
		if p.Length > 0 {
			return nil, rewrite.Unsupported(fmt.Sprintf("UNIQUE index '%s' on a column prefix", name))
		}
		u.Cols = append(u.Cols, p.Column.Name.O)
	}
	if u.Name == "" {
		u.Name = u.Cols[0] // MySQL's default index name
	}
	return u, nil
}

// validateUnique checks that no branch currently sees two rows with the same
// value: adding a UNIQUE key must hold in every branch.
func (s *Session) validateUnique(x *rewrite.Ctx, t *catalog.Table, u *catalog.UniqueKey) error {
	for _, c := range u.Cols {
		if !t.HasColumn(c) {
			return nil // a column added by the same ALTER: nothing to compare yet
		}
	}
	var cols, notNull []string
	for _, c := range u.Cols {
		cols = append(cols, "`_bm_d`."+q(c))
		notNull = append(notNull, "`_bm_d`."+q(c)+" IS NOT NULL")
	}
	for _, b := range s.p.cat.AllBranches() {
		chain, err := s.p.cat.Chain(b, catalog.Unbounded)
		if err != nil {
			return err
		}
		bx := *x
		bx.Chain = chain
		keys, err := s.queryKeys(&bx, fmt.Sprintf("SELECT CONCAT_WS('-', %s) FROM %s AS `_bm_d` WHERE %s GROUP BY %s HAVING COUNT(*) > 1 LIMIT 1",
			strings.Join(cols, ", "), q(t.Name), strings.Join(notNull, " AND "), strings.Join(cols, ", ")))
		if err != nil {
			return err
		}
		if len(keys) > 0 {
			return &mysql.MyError{Code: mysql.ER_DUP_ENTRY, State: "23000",
				Message: fmt.Sprintf("Duplicate entry '%s' for key '%s.%s' (in branch '%s')", keys[0][0], t.Name, u.Name, b.Name)}
		}
	}
	return nil
}

func (s *Session) runDDL(x *rewrite.Ctx, st ast.Node) (*mysql.Result, error) {
	out, err := x.Restore(st)
	if err != nil {
		return nil, err
	}
	r, err := s.exec(out, false)
	if err == nil {
		s.captureWarnings(r)
	}
	return r, err
}

func (s *Session) doAlter(x *rewrite.Ctx, n *ast.AlterTableStmt, t *catalog.Table) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	refs := s.p.cat.Children(t.Name)
	uniques := append([]*catalog.UniqueKey{}, t.Uniques...)
	fks := append([]*catalog.ForeignKey{}, t.FKs...)
	idx := copyDefs(t.IndexDefs)
	var added []*catalog.UniqueKey
	renameTo := ""
	refuse := func(what string) (*mysql.Result, error) {
		return nil, rewrite.Unsupported(what + " on branched tables")
	}
	// Index names in use after this statement's drops (MySQL names an
	// unnamed index after its first column, adding _2, _3... if taken; the
	// physical index starts with branch_id, so the proxy must name it).
	taken := map[string]bool{"primary": true}
	for name := range idx {
		taken[strings.ToLower(name)] = true
	}
	for _, sp := range n.Specs {
		if sp.Tp == ast.AlterTableDropIndex {
			delete(taken, strings.ToLower(sp.Name))
		}
	}
	autoName := func(name string, parts []*ast.IndexPartSpecification) string {
		if name != "" {
			taken[strings.ToLower(name)] = true
			return name
		}
		base := indexName("", parts)
		name = base
		for i := 2; taken[strings.ToLower(name)]; i++ {
			name = fmt.Sprintf("%s_%d", base, i)
		}
		taken[strings.ToLower(name)] = true
		return name
	}
	var keep []*ast.AlterTableSpec
	for _, sp := range n.Specs {
		switch sp.Tp {
		case ast.AlterTableOption:
			for _, o := range sp.Options {
				if o.Tp == ast.TableOptionEngine && !strings.EqualFold(o.StrValue, "InnoDB") {
					return refuse("a storage engine other than InnoDB")
				}
			}
		case ast.AlterTableAddColumns:
			for _, cd := range sp.NewColumns {
				if catalog.IsMetaColumn(cd.Name.Name.O) {
					return refuse(fmt.Sprintf("a column named '%s' (reserved)", cd.Name.Name.O))
				}
				for _, o := range cd.Options {
					switch o.Tp {
					case ast.ColumnOptionPrimaryKey, ast.ColumnOptionAutoIncrement:
						return refuse("adding a primary key or AUTO_INCREMENT column")
					case ast.ColumnOptionUniqKey:
						return refuse("an inline UNIQUE column option (use ADD UNIQUE KEY)")
					}
				}
			}
			if len(sp.NewConstraints) > 0 {
				return refuse("constraints inside ADD COLUMN")
			}
		case ast.AlterTableDropColumn:
			if why := isKeyColumn(t, refs, sp.OldColumnName.Name.O); why != "" {
				return refuse(fmt.Sprintf("dropping column '%s' (part of %s)", sp.OldColumnName.Name.O, why))
			}
		case ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			cd := sp.NewColumns[0]
			old := cd.Name.Name.O
			if sp.OldColumnName != nil {
				old = sp.OldColumnName.Name.O
			}
			if catalog.IsMetaColumn(cd.Name.Name.O) || catalog.IsMetaColumn(old) {
				return refuse("changing BranchMySQL's columns")
			}
			if !strings.EqualFold(old, cd.Name.Name.O) {
				if why := isKeyColumn(t, refs, old); why != "" {
					return refuse(fmt.Sprintf("renaming column '%s' (part of %s)", old, why))
				}
			}
			for _, o := range cd.Options {
				switch o.Tp {
				case ast.ColumnOptionPrimaryKey, ast.ColumnOptionUniqKey:
					return refuse("PRIMARY KEY or UNIQUE in a column definition")
				case ast.ColumnOptionAutoIncrement:
					if !strings.EqualFold(old, t.AutoInc) {
						return refuse("making a column AUTO_INCREMENT")
					}
				}
			}
		case ast.AlterTableRenameColumn:
			if why := isKeyColumn(t, refs, sp.OldColumnName.Name.O); why != "" {
				return refuse(fmt.Sprintf("renaming column '%s' (part of %s)", sp.OldColumnName.Name.O, why))
			}
			if catalog.IsMetaColumn(sp.NewColumnName.Name.O) {
				return refuse(fmt.Sprintf("a column named '%s' (reserved)", sp.NewColumnName.Name.O))
			}
		case ast.AlterTableAlterColumn, ast.AlterTableLock, ast.AlterTableAlgorithm, ast.AlterTableForce,
			ast.AlterTableAlterCheck, ast.AlterTableDropCheck:
		case ast.AlterTableAddConstraint:
			c := sp.Constraint
			switch c.Tp {
			case ast.ConstraintKey, ast.ConstraintIndex:
				c.Name = autoName(c.Name, c.Keys)
				idx[c.Name] = partDefs(c.Keys)
				parts, err := branchIndexParts(t, c.Keys)
				if err != nil {
					return nil, err
				}
				c.Keys = parts
			case ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex:
				u, err := newUnique(autoName(c.Name, c.Keys), c.Keys)
				if err != nil {
					return nil, err
				}
				idx[u.Name] = partDefs(c.Keys)
				parts, err := branchIndexParts(t, c.Keys)
				if err != nil {
					return nil, err
				}
				c.Name, c.Tp, c.Keys = u.Name, ast.ConstraintIndex, parts
				added = append(added, u)
				uniques = append(uniques, u)
			case ast.ConstraintCheck:
			default:
				return refuse("adding a primary key, foreign key or full-text index")
			}
		case ast.AlterTableDropIndex:
			if strings.EqualFold(sp.Name, "PRIMARY") || strings.HasPrefix(strings.ToLower(sp.Name), catalog.ReservedPrefix) {
				return refuse("dropping that index")
			}
			for _, r := range refs {
				if u := findUnique(uniques, sp.Name); u != nil && sameCols(u.Cols, r.FK.ParentCols) {
					return refuse(fmt.Sprintf("dropping UNIQUE key '%s' (referenced by foreign key %s)", sp.Name, r.FK.Name))
				}
			}
			uniques = removeUnique(uniques, sp.Name)
			delete(idx, sp.Name)
		case ast.AlterTableRenameIndex:
			if d, ok := idx[sp.FromKey.O]; ok {
				delete(idx, sp.FromKey.O)
				idx[sp.ToKey.O] = d
			}
			if u := findUnique(uniques, sp.FromKey.O); u != nil {
				nu := *u
				nu.Name = sp.ToKey.O
				uniques = append(removeUnique(uniques, sp.FromKey.O), &nu)
			}
		case ast.AlterTableDropForeignKey:
			found := false
			var rest []*catalog.ForeignKey
			for _, f := range fks {
				if strings.EqualFold(f.Name, sp.Name) {
					found = true
					continue
				}
				rest = append(rest, f)
			}
			if !found {
				return nil, mysql.NewError(1091, fmt.Sprintf("Can't DROP '%s'; check that column/key exists", sp.Name))
			}
			fks = rest
			continue // logical only: there is no physical constraint
		case ast.AlterTableDropPrimaryKey:
			return refuse("dropping the primary key")
		case ast.AlterTableRenameTable:
			if sp.NewTable.Schema.O != "" && sp.NewTable.Schema.O != s.p.cat.DB {
				return refuse("moving a table to another database")
			}
			renameTo = sp.NewTable.Name.O
		default:
			return refuse("this ALTER TABLE operation")
		}
		keep = append(keep, sp)
	}
	for _, u := range added {
		if err := s.validateUnique(x, t, u); err != nil {
			return nil, err
		}
	}
	r := &mysql.Result{}
	if len(keep) > 0 {
		n.Specs = keep
		var err error
		if r, err = s.runDDL(x, n); err != nil {
			return nil, err
		}
	}
	name := t.Name
	if renameTo != "" {
		if err := s.p.cat.RenameTable(s.be, name, renameTo); err != nil {
			return nil, err
		}
		name = renameTo
	}
	return r, s.p.cat.SetConstraints(s.be, name, uniques, fks, idx)
}

func copyDefs(m map[string][]string) map[string][]string {
	out := map[string][]string{}
	for k, v := range m {
		out[k] = v
	}
	return out
}

// partDefs records index columns as the application wrote them.
func partDefs(parts []*ast.IndexPartSpecification) []string {
	var out []string
	for _, p := range parts {
		if p.Column == nil {
			continue
		}
		d := p.Column.Name.O
		if p.Length > 0 {
			d += fmt.Sprintf("(%d)", p.Length)
		}
		out = append(out, d)
	}
	return out
}

func indexName(name string, parts []*ast.IndexPartSpecification) string {
	if name != "" || len(parts) == 0 || parts[0].Column == nil {
		return name
	}
	return parts[0].Column.Name.O
}

func findUnique(us []*catalog.UniqueKey, name string) *catalog.UniqueKey {
	for _, u := range us {
		if strings.EqualFold(u.Name, name) {
			return u
		}
	}
	return nil
}

func removeUnique(us []*catalog.UniqueKey, name string) []*catalog.UniqueKey {
	var out []*catalog.UniqueKey
	for _, u := range us {
		if !strings.EqualFold(u.Name, name) {
			out = append(out, u)
		}
	}
	return out
}

func sameCols(a, b []string) bool { return sameSet(a, b) }

func (s *Session) doCreateIndex(x *rewrite.Ctx, n *ast.CreateIndexStmt, t *catalog.Table) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	uniques := append([]*catalog.UniqueKey{}, t.Uniques...)
	idx := copyDefs(t.IndexDefs)
	idx[n.IndexName] = partDefs(n.IndexPartSpecifications)
	switch n.KeyType {
	case ast.IndexKeyTypeNone:
	case ast.IndexKeyTypeUnique:
		u, err := newUnique(n.IndexName, n.IndexPartSpecifications)
		if err != nil {
			return nil, err
		}
		if err := s.validateUnique(x, t, u); err != nil {
			return nil, err
		}
		uniques = append(uniques, u)
		n.KeyType = ast.IndexKeyTypeNone
	default:
		return nil, rewrite.Unsupported("full-text and spatial indexes on branched tables")
	}
	parts, err := branchIndexParts(t, n.IndexPartSpecifications)
	if err != nil {
		return nil, err
	}
	n.IndexPartSpecifications = parts
	r, err := s.runDDL(x, n)
	if err != nil {
		return nil, err
	}
	return r, s.p.cat.SetConstraints(s.be, t.Name, uniques, t.FKs, idx)
}

func (s *Session) doDropIndex(x *rewrite.Ctx, n *ast.DropIndexStmt, t *catalog.Table) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	if strings.EqualFold(n.IndexName, "PRIMARY") || strings.HasPrefix(strings.ToLower(n.IndexName), catalog.ReservedPrefix) {
		return nil, rewrite.Unsupported("dropping that index on branched tables")
	}
	for _, r := range s.p.cat.Children(t.Name) {
		if u := findUnique(t.Uniques, n.IndexName); u != nil && sameCols(u.Cols, r.FK.ParentCols) {
			return nil, rewrite.Unsupported(fmt.Sprintf("dropping UNIQUE key '%s' (referenced by foreign key %s)", n.IndexName, r.FK.Name))
		}
	}
	r, err := s.runDDL(x, n)
	if err != nil {
		return nil, err
	}
	idx := copyDefs(t.IndexDefs)
	delete(idx, n.IndexName)
	return r, s.p.cat.SetConstraints(s.be, t.Name, removeUnique(t.Uniques, n.IndexName), t.FKs, idx)
}

func (s *Session) doRenameTables(x *rewrite.Ctx, n *ast.RenameTableStmt) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	type ren struct{ old, new string }
	var renames []ren
	for _, tt := range n.TableToTables {
		if t := x.ManagedTable(tt.OldTable); t != nil {
			if tt.NewTable.Schema.O != "" && tt.NewTable.Schema.O != s.p.cat.DB {
				return nil, rewrite.Unsupported("moving a branched table to another database")
			}
			renames = append(renames, ren{t.Name, tt.NewTable.Name.O})
		}
	}
	r, err := s.runDDL(x, n)
	if err != nil {
		return nil, err
	}
	for _, rn := range renames {
		if err := s.p.cat.RenameTable(s.be, rn.old, rn.new); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// doCreateView creates a logical view over branched tables: the original
// SELECT is stored and expanded on every read (so each branch sees its own
// data); a physical placeholder view keeps SHOW TABLES, SHOW COLUMNS and tools
// working. Such views are not updatable.
var viewCheckOption = regexp.MustCompile(`(?is)\bWITH\s+(CASCADED\s+|LOCAL\s+)?CHECK\s+OPTION\s*;?\s*$`)

func (s *Session) doCreateView(x *rewrite.Ctx, n *ast.CreateViewStmt) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	if n.ViewName.Schema.O != "" && n.ViewName.Schema.O != s.p.cat.DB {
		return nil, rewrite.Unsupported("views over branched tables in another database")
	}
	orig, err := x.Restore(n.Select)
	if err != nil {
		return nil, err
	}
	var cols []string
	for _, c := range n.Cols {
		cols = append(cols, c.O)
	}
	if _, err := x.Rewrite(n.Select); err != nil {
		return nil, err
	}
	r, err := s.runDDL(x, n)
	if err != nil {
		return nil, err
	}
	// The parser can't tell "WITH CASCADED CHECK OPTION" from no clause.
	check := viewCheckOption.MatchString(n.Text())
	return r, s.p.cat.SaveView(s.be, &catalog.View{Name: n.ViewName.Name.O, Cols: cols, SQL: orig,
		Temptable: n.Algorithm == ast.AlgorithmTemptable, Check: check})
}

func (s *Session) doDropViews(x *rewrite.Ctx, n *ast.DropTableStmt, sql string) (*mysql.Result, error) {
	if err := s.ddlPrologue(); err != nil {
		return nil, err
	}
	r, err := s.passthrough(sql, nil, false)
	if err != nil {
		return nil, err
	}
	for _, tn := range n.Tables {
		if v := x.LogicalView(tn); v != nil {
			if err := s.p.cat.DropView(s.be, v.Name); err != nil {
				return nil, err
			}
		}
	}
	return r, nil
}
