package proxy

import (
	"fmt"
	"sort"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/rewrite"
)

// LOCK TABLES on branched tables, emulated per branch:
//
//   - LOCK TABLES commits implicitly, then opens a proxy transaction that
//     lasts until UNLOCK TABLES (or BEGIN, or another LOCK TABLES);
//   - each locked table gets a table-level lock record in the branch:
//     shared for READ, exclusive for WRITE, so LOCK TABLES sessions exclude
//     each other as in MySQL, and a whole-table range lock, so other
//     sessions' writes to the table in the branch wait;
//   - while tables are locked, using another branched table fails with 1100
//     and writing a READ-locked table with 1099, as in MySQL;
//   - COMMIT / ROLLBACK inside keep the table locks (MySQL doesn't release
//     them either); with autocommit on, the work is committed at UNLOCK
//     TABLES or when the connection closes.
//
// Not emulated: plain reads of other sessions are not blocked by a WRITE
// lock; they see the last committed state of the branch.

var lockTablesKey = key{"\x00LOCK TABLES"}

func (s *Session) doLockTables(x *rewrite.Ctx, n *ast.LockTablesStmt) (*mysql.Result, error) {
	locks := map[string]string{}
	for _, tl := range n.TableLocks {
		t := x.ManagedTable(tl.Table)
		if t == nil {
			return nil, rewrite.Unsupported("LOCK TABLES of branched and unbranched tables together")
		}
		mode := "READ"
		if tl.Type == ast.TableLockWrite || tl.Type == ast.TableLockWriteLocal {
			mode = "WRITE"
		}
		if locks[strings.ToLower(t.Name)] != "WRITE" {
			locks[strings.ToLower(t.Name)] = mode
		}
	}
	if s.inTx {
		if _, err := s.commitTx(); err != nil {
			return nil, err
		}
	}
	s.tableLocks = locks
	if err := s.relockTables(x); err != nil {
		s.tableLocks = nil
		if s.inTx {
			_, _ = s.rollbackTx()
		}
		return nil, err
	}
	return &mysql.Result{}, nil
}

// relockTables starts the transaction that holds the table locks.
func (s *Session) relockTables(x *rewrite.Ctx) error {
	if err := s.beginBackend("BEGIN"); err != nil {
		return err
	}
	s.startTx()
	names := make([]string, 0, len(s.tableLocks))
	for n := range s.tableLocks {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t := s.p.cat.Table(n)
		if t == nil {
			continue
		}
		lock := s.lockKeysShared
		if s.tableLocks[n] == "WRITE" {
			lock = s.lockKeys
		}
		if err := lock(t, []key{lockTablesKey}); err != nil {
			return err
		}
		if err := s.lockRange(t, "_bm_any", nil, x); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) doUnlockTables() (*mysql.Result, error) {
	s.tableLocks = nil
	if s.inTx {
		return s.commitTx()
	}
	return &mysql.Result{}, nil
}

// checkTableLocks applies MySQL's rules for statements run under LOCK TABLES.
func (s *Session) checkTableLocks(x *rewrite.Ctx, st ast.StmtNode) error {
	if s.tableLocks == nil {
		return nil
	}
	switch st.(type) {
	case *ast.LockTablesStmt, *ast.UnlockTablesStmt:
		return nil
	}
	for _, tn := range rewrite.TableNames(st) {
		if t := x.ManagedTable(tn); t != nil {
			if _, ok := s.tableLocks[strings.ToLower(t.Name)]; !ok {
				return mysql.NewError(1100, fmt.Sprintf("Table '%s' was not locked with LOCK TABLES", tn.Name.O))
			}
		}
	}
	var targets []*ast.TableName
	switch n := st.(type) {
	case *ast.InsertStmt:
		if _, tn := tableSourceOf(n.Table); tn != nil {
			targets = append(targets, tn)
		}
	case *ast.UpdateStmt:
		if _, tn := tableSourceOf(n.TableRefs); tn != nil && !n.MultipleTable {
			targets = append(targets, tn)
		}
	case *ast.DeleteStmt:
		if n.IsMultiTable && n.Tables != nil {
			targets = append(targets, n.Tables.Tables...)
		} else if _, tn := tableSourceOf(n.TableRefs); tn != nil {
			targets = append(targets, tn)
		}
	case *ast.TruncateTableStmt:
		targets = append(targets, n.Table)
	}
	for _, tn := range targets {
		if t := x.ManagedTable(tn); t != nil && s.tableLocks[strings.ToLower(t.Name)] == "READ" {
			return mysql.NewError(1099, fmt.Sprintf("Table '%s' was locked with a READ lock and can't be updated", tn.Name.O))
		}
	}
	return nil
}
