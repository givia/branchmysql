package proxy

import (
	"fmt"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
)

// doLoadData runs LOAD DATA INFILE into a branched table in two steps: MySQL
// parses the file into a temporary table with the table's columns (no keys),
// so field/line options, column lists, user variables and SET clauses are
// MySQL's own; the rows then take the normal INSERT path (IGNORE / REPLACE /
// duplicate-key error, UNIQUE and foreign keys) into the branch.
func (s *Session) doLoadData(x *rewrite.Ctx, n *ast.LoadDataStmt, t *catalog.Table) (*mysql.Result, error) {
	if n.FileLocRef == ast.FileLocClient {
		return nil, rewrite.Unsupported("LOAD DATA LOCAL INFILE into branched tables (server-side LOAD DATA INFILE works)")
	}
	if n.Format != nil || len(n.Options) > 0 {
		return nil, rewrite.Unsupported("this LOAD DATA variant on branched tables")
	}
	body, err := s.logicalBody(t)
	if err != nil {
		return nil, err
	}
	// Columns only: no keys (every line is loaded), no AUTO_INCREMENT.
	var cols []string
	for _, l := range body {
		tl := strings.TrimSpace(l)
		if !strings.HasPrefix(tl, "`") {
			continue
		}
		tl = strings.TrimSuffix(tl, ",")
		tl = strings.Replace(tl, " AUTO_INCREMENT", "", 1)
		cols = append(cols, "  "+tl)
	}
	const tmp = "`_bm_load`"
	if _, err := s.be.Execute("DROP TEMPORARY TABLE IF EXISTS " + tmp); err != nil {
		return nil, err
	}
	if _, err := s.exec("CREATE TEMPORARY TABLE "+tmp+" (\n"+strings.Join(cols, ",\n")+"\n)", false); err != nil {
		return nil, err
	}
	defer s.be.Execute("DROP TEMPORARY TABLE IF EXISTS " + tmp)
	dup := n.OnDuplicate
	n.OnDuplicate = ast.OnDuplicateKeyHandlingError
	n.Table = &ast.TableName{Name: ast.NewCIStr("_bm_load")}
	load, err := x.Restore(n)
	if err != nil {
		return nil, err
	}
	return s.writeTx(func() (*mysql.Result, error) {
		lr, err := s.exec(load, false)
		if err != nil {
			return nil, err
		}
		s.captureWarnings(lr)
		records := lr.AffectedRows
		ins := &ast.InsertStmt{
			Table:     &ast.TableRefsClause{TableRefs: &ast.Join{Left: &ast.TableSource{Source: &ast.TableName{Name: ast.NewCIStr(t.Name)}}}},
			IgnoreErr: dup == ast.OnDuplicateKeyHandlingIgnore,
			IsReplace: dup == ast.OnDuplicateKeyHandlingReplace,
		}
		var sel []string
		for _, c := range t.Columns {
			ins.Columns = append(ins.Columns, &ast.ColumnName{Name: ast.NewCIStr(c)})
			sel = append(sel, q(c))
		}
		st, err := x.ParseOne("SELECT " + strings.Join(sel, ", ") + " FROM " + tmp)
		if err != nil {
			return nil, err
		}
		ins.Select = st.(*ast.SelectStmt)
		ir, err := s.insertRows(x, ins, t)
		if err != nil {
			return nil, err
		}
		var deleted, skipped uint64
		switch {
		case ins.IsReplace && ir.AffectedRows > records:
			deleted = ir.AffectedRows - records
		case ins.IgnoreErr && records > ir.AffectedRows:
			skipped = records - ir.AffectedRows
		}
		return &mysql.Result{AffectedRows: ir.AffectedRows, InsertId: ir.InsertId,
			StatusMessage: fmt.Sprintf("Records: %d  Deleted: %d  Skipped: %d  Warnings: %d", records, deleted, skipped, lr.Warnings),
			Warnings:      lr.Warnings}, nil
	})
}
