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

// Introspection of branched tables shows the application's schema: no
// metadata columns or internal indexes, the logical primary key, the original
// index columns, and the logical UNIQUE and FOREIGN KEY constraints.

// textRows returns a text resultset's values (nil = NULL).
func textRows(r *mysql.Result) [][]*string {
	var out [][]*string
	for i := 0; i < r.RowNumber(); i++ {
		var row []*string
		for j := 0; j < r.ColumnNumber(); j++ {
			if null, _ := r.IsNull(i, j); null {
				row = append(row, nil)
				continue
			}
			v, _ := r.GetString(i, j)
			row = append(row, &v)
		}
		out = append(out, row)
	}
	return out
}

// withRows re-encodes a text resultset with new rows, keeping its columns.
func withRows(r *mysql.Result, rows [][]*string) *mysql.Result {
	rs := &mysql.Resultset{Fields: r.Fields, FieldNames: r.FieldNames}
	for _, row := range rows {
		var data []byte
		for _, v := range row {
			if v == nil {
				data = append(data, 0xfb)
			} else {
				data = append(data, mysql.PutLengthEncodedString([]byte(*v))...)
			}
		}
		rs.RowDatas = append(rs.RowDatas, data)
	}
	return &mysql.Result{Resultset: rs}
}

func col(r *mysql.Result, name string) int {
	for i, f := range r.Fields {
		if strings.EqualFold(string(f.Name), name) {
			return i
		}
	}
	return -1
}

func str(s string) *string { return &s }

func (s *Session) showColumns(sql string, t *catalog.Table) (*mysql.Result, error) {
	r, err := s.be.Execute(sql)
	if err != nil || r.Resultset == nil {
		return r, err
	}
	field, key := col(r, "Field"), col(r, "Key")
	var rows [][]*string
	for _, row := range textRows(r) {
		if field < 0 || row[field] == nil {
			continue
		}
		name := *row[field]
		if catalog.IsMetaColumn(name) {
			continue
		}
		if key >= 0 {
			switch {
			case t.PKIndex(name) >= 0:
				row[key] = str("PRI")
			case firstOfUnique(t, name):
				row[key] = str("UNI")
			case firstOfIndex(t, name):
				row[key] = str("MUL")
			default:
				row[key] = str("")
			}
		}
		rows = append(rows, row)
	}
	return withRows(r, rows), nil
}

// firstOfIndex: MySQL's MUL, the first column of a non-unique index (in the
// application's definition; physically every index starts with branch_id).
func firstOfIndex(t *catalog.Table, c string) bool {
	for _, d := range t.IndexDefs {
		if len(d) > 0 && strings.EqualFold(strings.SplitN(d[0], "(", 2)[0], c) {
			return true
		}
	}
	for _, f := range t.FKs {
		if strings.EqualFold(f.Cols[0], c) {
			return true
		}
	}
	return false
}

func firstOfUnique(t *catalog.Table, c string) bool {
	for _, u := range t.Uniques {
		if len(u.Cols) == 1 && strings.EqualFold(u.Cols[0], c) {
			return true
		}
	}
	return false
}

func (s *Session) showIndex(sql string, t *catalog.Table) (*mysql.Result, error) {
	r, err := s.be.Execute(sql)
	if err != nil || r.Resultset == nil {
		return r, err
	}
	keyName, seq, colName, nonUnique := col(r, "Key_name"), col(r, "Seq_in_index"), col(r, "Column_name"), col(r, "Non_unique")
	var rows [][]*string
	for _, row := range textRows(r) {
		if keyName < 0 || colName < 0 || row[keyName] == nil || row[colName] == nil {
			continue
		}
		ix, c := *row[keyName], *row[colName]
		pos := logicalPosition(t, ix, c)
		if pos == 0 {
			continue
		}
		if seq >= 0 {
			row[seq] = str(fmt.Sprint(pos))
		}
		if nonUnique >= 0 && findUnique(t.Uniques, ix) != nil {
			row[nonUnique] = str("0")
		}
		rows = append(rows, row)
	}
	return withRows(r, rows), nil
}

// logicalPosition is the 1-based position of column c in index ix as the
// application defined it, or 0 if the column was added by BranchMySQL.
func logicalPosition(t *catalog.Table, ix, c string) int {
	var cols []string
	if ix == "PRIMARY" {
		if t.HiddenKey() {
			return 0
		}
		cols = t.PK
	} else if strings.HasPrefix(strings.ToLower(ix), catalog.ReservedPrefix) {
		return 0
	} else if d, ok := t.IndexDefs[ix]; ok {
		for _, p := range d {
			cols = append(cols, strings.SplitN(p, "(", 2)[0])
		}
	} else if !catalog.IsMetaColumn(c) {
		return 1 // unknown index: keep its non-metadata columns
	}
	for i, x := range cols {
		if strings.EqualFold(x, c) {
			return i + 1
		}
	}
	return 0
}

var (
	autoIncOption = regexp.MustCompile(` AUTO_INCREMENT=\d+`)
	createColLine = regexp.MustCompile("^  `((?:[^`]|``)+)` ")
	createKeyLine = regexp.MustCompile("^  (UNIQUE )?KEY `((?:[^`]|``)+)` \\((.*)\\)(.*)$")
)

func (s *Session) showCreateTable(sql string, t *catalog.Table) (*mysql.Result, error) {
	r, err := s.be.Execute(sql)
	if err != nil || r.Resultset == nil {
		return r, err
	}
	rows := textRows(r)
	ddlCol := col(r, "Create Table")
	if len(rows) != 1 || ddlCol < 0 || rows[0][ddlCol] == nil {
		return r, nil
	}
	lines := strings.Split(*rows[0][ddlCol], "\n")
	var head, body, tail []string
	for i, l := range lines {
		switch {
		case i == 0:
			head = append(head, l)
		case strings.HasPrefix(l, ")"):
			tail = append(tail, lines[i:]...)
		default:
			if len(tail) == 0 {
				body = append(body, strings.TrimSuffix(l, ","))
			}
		}
		if len(tail) > 0 {
			break
		}
	}
	var out []string
	for _, l := range body {
		if m := createColLine.FindStringSubmatch(l); m != nil && !strings.HasPrefix(l, "  KEY") {
			if catalog.IsMetaColumn(strings.ReplaceAll(m[1], "``", "`")) {
				continue
			}
			out = append(out, l)
			continue
		}
		if strings.HasPrefix(l, "  PRIMARY KEY") {
			if t.HiddenKey() {
				continue // no primary key in the application's schema
			}
			var parts []string
			for _, p := range t.PK {
				parts = append(parts, catalog.QuoteIdent(p))
			}
			out = append(out, "  PRIMARY KEY ("+strings.Join(parts, ",")+")")
			continue
		}
		if m := createKeyLine.FindStringSubmatch(l); m != nil {
			name := strings.ReplaceAll(m[2], "``", "`")
			if strings.HasPrefix(strings.ToLower(name), catalog.ReservedPrefix) {
				continue
			}
			cols := m[3]
			if d, ok := t.IndexDefs[name]; ok {
				var parts []string
				for _, p := range d {
					parts = append(parts, catalog.IndexPart(p))
				}
				cols = strings.Join(parts, ",")
			}
			kind := "KEY"
			if findUnique(t.Uniques, name) != nil {
				kind = "UNIQUE KEY"
			}
			out = append(out, fmt.Sprintf("  %s %s (%s)%s", kind, catalog.QuoteIdent(name), cols, m[4]))
			continue
		}
		out = append(out, l)
	}
	for _, f := range t.FKs {
		var cc, pc []string
		for _, c := range f.Cols {
			cc = append(cc, catalog.QuoteIdent(c))
		}
		for _, c := range f.ParentCols {
			pc = append(pc, catalog.QuoteIdent(c))
		}
		out = append(out, fmt.Sprintf("  CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s)",
			catalog.QuoteIdent(f.Name), strings.Join(cc, ","), catalog.QuoteIdent(f.Parent), strings.Join(pc, ",")))
	}
	if t.HiddenKey() {
		// The table option counts the invisible row id.
		for i := range tail {
			tail[i] = autoIncOption.ReplaceAllString(tail[i], "")
		}
	}
	ddl := strings.Join(head, "\n") + "\n" + strings.Join(out, ",\n") + "\n" + strings.Join(tail, "\n")
	rows[0][ddlCol] = &ddl
	return withRows(r, rows), nil
}

// introspect answers SHOW COLUMNS / INDEX / CREATE TABLE for branched tables.
func (s *Session) introspect(x *rewrite.Ctx, n *ast.ShowStmt, sql string, binary bool) (*mysql.Result, bool, error) {
	if binary || n.Table == nil {
		return nil, false, nil
	}
	tn := n.Table
	if n.DBName != "" && tn.Schema.O == "" {
		tn = &ast.TableName{Schema: ast.NewCIStr(n.DBName), Name: tn.Name}
	}
	if v := x.LogicalView(tn); v != nil && (n.Tp == ast.ShowCreateView || n.Tp == ast.ShowCreateTable) {
		r, err := s.showCreateView(sql, v)
		return r, true, err
	}
	t := x.ManagedTable(tn)
	if t == nil {
		return nil, false, nil
	}
	var r *mysql.Result
	var err error
	switch n.Tp {
	case ast.ShowColumns:
		r, err = s.showColumns(sql, t)
	case ast.ShowIndex:
		r, err = s.showIndex(sql, t)
	case ast.ShowCreateTable:
		r, err = s.showCreateTable(sql, t)
	default:
		return nil, false, nil
	}
	return r, true, err
}

// infoSchema returns the replacement for an information_schema table, or "".
func (s *Session) infoSchema(table string) string {
	names := s.p.cat.TableNames()
	if len(names) == 0 {
		return ""
	}
	db := catalog.QuoteString(s.p.cat.DB, s.noBackslash)
	var quoted []string
	for _, n := range names {
		quoted = append(quoted, catalog.QuoteString(n, s.noBackslash))
	}
	in := strings.Join(quoted, ", ")
	meta := fmt.Sprintf("'%s', '%s', '%s', '%s', '%s'", catalog.ColBranch, catalog.ColRevision, catalog.ColDeleted, catalog.ColSuperseded, catalog.HiddenPK)
	lit := func(v string) string { return catalog.QuoteString(v, s.noBackslash) }
	switch table {
	case "columns":
		return fmt.Sprintf("SELECT * FROM information_schema.COLUMNS WHERE NOT (TABLE_SCHEMA = %s AND TABLE_NAME IN (%s) AND COLUMN_NAME IN (%s))", db, in, meta)
	case "statistics":
		// Keep the application's index columns only, renumber them (the
		// physical indexes start with branch_id) and report logical UNIQUE
		// keys as unique.
		var keep, seq, uniq []string
		for _, n := range names {
			t := s.p.cat.Table(n)
			add := func(ix, col string, i int) {
				keep = append(keep, fmt.Sprintf("(%s, %s, %s)", lit(n), lit(ix), lit(col)))
				seq = append(seq, fmt.Sprintf("WHEN TABLE_NAME = %s AND INDEX_NAME = %s AND COLUMN_NAME = %s THEN %d", lit(n), lit(ix), lit(col), i+1))
			}
			for i, p := range t.PK {
				if !t.HiddenKey() {
					add("PRIMARY", p, i)
				}
			}
			for ix, d := range t.IndexDefs {
				for i, p := range d {
					add(ix, strings.SplitN(p, "(", 2)[0], i)
				}
			}
			for _, u := range t.Uniques {
				uniq = append(uniq, fmt.Sprintf("(%s, %s)", lit(n), lit(u.Name)))
			}
		}
		seqExpr := "SEQ_IN_INDEX"
		if len(seq) > 0 {
			seqExpr = fmt.Sprintf("IF(TABLE_SCHEMA = %s, CASE %s ELSE SEQ_IN_INDEX END, SEQ_IN_INDEX)", db, strings.Join(seq, " "))
		}
		if len(keep) == 0 {
			keep = append(keep, "(NULL, NULL, NULL)")
		}
		nonUnique := "NON_UNIQUE"
		if len(uniq) > 0 {
			nonUnique = fmt.Sprintf("IF(TABLE_SCHEMA = %s AND (TABLE_NAME, INDEX_NAME) IN (%s), 0, NON_UNIQUE)", db, strings.Join(uniq, ", "))
		}
		return fmt.Sprintf("SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, %s AS NON_UNIQUE, INDEX_SCHEMA, INDEX_NAME, "+
			"%s AS SEQ_IN_INDEX, COLUMN_NAME, `COLLATION`, CARDINALITY, SUB_PART, PACKED, "+
			"NULLABLE, INDEX_TYPE, `COMMENT`, INDEX_COMMENT, IS_VISIBLE, EXPRESSION FROM information_schema.STATISTICS "+
			"WHERE NOT (TABLE_SCHEMA = %s AND TABLE_NAME IN (%s)) OR (TABLE_NAME, INDEX_NAME, COLUMN_NAME) IN (%s)",
			nonUnique, seqExpr, db, in, strings.Join(keep, ", "))
	case "key_column_usage":
		var extra []string
		for _, n := range names {
			t := s.p.cat.Table(n)
			for _, u := range t.Uniques {
				for i, c := range u.Cols {
					extra = append(extra, fmt.Sprintf("SELECT 'def', %s, %s, 'def', %s, %s, %s, %d, NULL, NULL, NULL, NULL", db, lit(u.Name), db, lit(n), lit(c), i+1))
				}
			}
			for _, f := range t.FKs {
				for i, c := range f.Cols {
					extra = append(extra, fmt.Sprintf("SELECT 'def', %s, %s, 'def', %s, %s, %s, %d, %d, %s, %s, %s",
						db, lit(f.Name), db, lit(n), lit(c), i+1, i+1, db, lit(f.Parent), lit(f.ParentCols[i])))
				}
			}
		}
		q := fmt.Sprintf("SELECT * FROM information_schema.KEY_COLUMN_USAGE WHERE NOT (TABLE_SCHEMA = %s AND TABLE_NAME IN (%s) AND COLUMN_NAME IN (%s))", db, in, meta)
		if len(extra) > 0 {
			q += " UNION ALL " + strings.Join(extra, " UNION ALL ")
		}
		return q
	case "table_constraints":
		var extra []string
		for _, n := range names {
			t := s.p.cat.Table(n)
			for _, u := range t.Uniques {
				extra = append(extra, fmt.Sprintf("SELECT 'def', %s, %s, %s, %s, 'UNIQUE', 'YES'", db, lit(u.Name), db, lit(n)))
			}
			for _, f := range t.FKs {
				extra = append(extra, fmt.Sprintf("SELECT 'def', %s, %s, %s, %s, 'FOREIGN KEY', 'YES'", db, lit(f.Name), db, lit(n)))
			}
		}
		var hidden []string
		for _, n := range names {
			if s.p.cat.Table(n).HiddenKey() {
				hidden = append(hidden, lit(n))
			}
		}
		if len(extra) == 0 && len(hidden) == 0 {
			return ""
		}
		q := "SELECT * FROM information_schema.TABLE_CONSTRAINTS"
		if len(hidden) > 0 {
			q += fmt.Sprintf(" WHERE NOT (TABLE_SCHEMA = %s AND TABLE_NAME IN (%s) AND CONSTRAINT_TYPE = 'PRIMARY KEY')", db, strings.Join(hidden, ", "))
		}
		if len(extra) > 0 {
			q += " UNION ALL " + strings.Join(extra, " UNION ALL ")
		}
		return q
	case "referential_constraints":
		var extra []string
		for _, n := range names {
			t := s.p.cat.Table(n)
			for _, f := range t.FKs {
				uname := "PRIMARY"
				if pt := s.p.cat.Table(f.Parent); pt != nil && !sameSet(pt.PK, f.ParentCols) {
					for _, u := range pt.Uniques {
						if sameSet(u.Cols, f.ParentCols) {
							uname = u.Name
						}
					}
				}
				extra = append(extra, fmt.Sprintf("SELECT 'def', %s, %s, 'def', %s, %s, 'NONE', 'RESTRICT', 'RESTRICT', %s, %s",
					db, lit(f.Name), db, lit(uname), lit(n), lit(f.Parent)))
			}
		}
		if len(extra) == 0 {
			return ""
		}
		return "SELECT * FROM information_schema.REFERENTIAL_CONSTRAINTS UNION ALL " + strings.Join(extra, " UNION ALL ")
	}
	return ""
}

// showCreateView shows a logical view's original definition.
func (s *Session) showCreateView(sql string, v *catalog.View) (*mysql.Result, error) {
	r, err := s.be.Execute(sql)
	if err != nil || r.Resultset == nil {
		return r, err
	}
	rows := textRows(r)
	c := col(r, "Create View")
	if len(rows) != 1 || c < 0 || rows[0][c] == nil {
		return r, nil
	}
	text := *rows[0][c]
	at := strings.Index(text, "VIEW "+catalog.QuoteIdent(v.Name))
	if at < 0 {
		return r, nil
	}
	as := strings.Index(text[at:], " AS ")
	if as < 0 {
		return r, nil
	}
	def := text[:at+as+4] + v.SQL
	rows[0][c] = &def
	return withRows(r, rows), nil
}
