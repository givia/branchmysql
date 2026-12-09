package proxy

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/rewrite"
	"github.com/givia/branchmysql/internal/trace"
)

// Proxy-level commands. They start with the word BRANCH, which is not valid
// MySQL, so they can never be confused with application SQL:
//
//	BRANCH CREATE <name> [FROM <parent>]   fork (default parent: current branch)
//	BRANCH USE <name> [AT <revision>]      switch branch; AT gives a read-only historical view
//	BRANCH CURRENT                         current branch, revision bound and chain
//	BRANCH LIST                            all branches
//	BRANCH DELETE <name>                   delete a branch without children and all its rows (alias: DROP)
//	BRANCH MANAGE <table> [<table> ...]    convert tables (FK-linked ones together) into branched tables
//	BRANCH TABLES                          managed tables
//	BRANCH STRATEGY <latest|notexists|window> [POINT ON|OFF]   session read strategy (benchmarks)

var branchName = regexp.MustCompile(`^[A-Za-z0-9_.\-]{1,64}$`)

func isAdmin(sql string) bool {
	f := strings.Fields(sql)
	return len(f) > 0 && strings.EqualFold(f[0], "BRANCH")
}

func adminErr(format string, args ...any) error {
	return mysql.NewError(mysql.ER_UNKNOWN_ERROR, "BranchMySQL: "+fmt.Sprintf(format, args...))
}

func unident(s string) string { return strings.Trim(s, "`'\"") }

func (s *Session) admin(sql string) (*mysql.Result, error) {
	sql = strings.TrimSuffix(strings.TrimSpace(sql), ";")
	f := strings.Fields(sql)
	if len(f) < 2 {
		return nil, adminErr("usage: BRANCH CREATE|USE|CURRENT|LIST|DELETE|MANAGE|TABLES|STRATEGY ...")
	}
	cmd := strings.ToUpper(f[1])
	if s.inTx && cmd != "CURRENT" && cmd != "LIST" && cmd != "TABLES" {
		return nil, adminErr("BRANCH %s is not allowed inside a transaction", cmd)
	}
	switch cmd {
	case "SNAPSHOT":
		return s.distSnapshotCmd(f)
	case "CREATE":
		if s.p.dist != nil {
			return nil, adminErr("in distributed mode branches are created through the coordinator (one global fork point on every database)")
		}
		if len(f) != 3 && !(len(f) == 5 && strings.EqualFold(f[3], "FROM")) {
			return nil, adminErr("usage: BRANCH CREATE <name> [FROM <parent>]")
		}
		name := unident(f[2])
		if !branchName.MatchString(name) {
			return nil, adminErr("invalid branch name %q", name)
		}
		parent := s.branch
		if len(f) == 5 {
			p, err := s.publicBranch(unident(f[4]))
			if err != nil {
				return nil, err
			}
			parent = p
		}
		// Commit first too: under autocommit = 0 an open backend snapshot
		// would make the fork read a stale head revision.
		if _, err := s.be.Execute("COMMIT"); err != nil {
			return nil, err
		}
		b, err := s.p.cat.CreateBranch(s.be, name, parent)
		if err != nil {
			return nil, err
		}
		// Like DDL, BRANCH CREATE commits: with autocommit = 0 the backend
		// would otherwise keep the new branch row uncommitted (and roll it
		// back on disconnect) while the proxy already knows the branch.
		if _, err := s.be.Execute("COMMIT"); err != nil {
			return nil, err
		}
		return s.simple([]string{"branch", "id", "parent", "fork_revision"}, [][]any{{b.Name, b.ID, parent.Name, b.ForkRev}})
	case "DELETE", "DROP":
		if len(f) != 3 {
			return nil, adminErr("usage: BRANCH DELETE <name>")
		}
		name := unident(f[2])
		b, err := s.publicBranch(name)
		if err != nil {
			return nil, err
		}
		if name == s.p.cfg.DefaultBranch {
			return nil, adminErr("branch '%s' is the proxy's default branch and cannot be deleted", name)
		}
		if b.ID == s.branch.ID {
			return nil, adminErr("branch '%s' is the current branch; BRANCH USE another one first", name)
		}
		if kids := s.p.cat.ChildBranches(b.ID); len(kids) > 0 {
			return nil, adminErr("branch '%s' has child branches (%s); delete them first", name, strings.Join(kids, ", "))
		}
		if n := s.p.branchUsers(b.ID); n > 0 {
			return nil, adminErr("branch '%s' is in use by %d other session(s)", name, n)
		}
		if _, err := s.be.Execute("COMMIT"); err != nil {
			return nil, err
		}
		rows, err := s.p.cat.DeleteBranch(s.be, b)
		if err != nil {
			return nil, err
		}
		return &mysql.Result{AffectedRows: uint64(rows)}, nil
	case "USE":
		if len(f) != 3 && !(len(f) == 5 && strings.EqualFold(f[3], "AT")) {
			return nil, adminErr("usage: BRANCH USE <name> [AT <revision>]")
		}
		b, err := s.publicBranch(unident(f[2]))
		if err != nil {
			return nil, err
		}
		asOf := int64(-1)
		if len(f) == 5 {
			if asOf, err = strconv.ParseInt(f[4], 10, 64); err != nil || asOf < 0 {
				return nil, adminErr("invalid revision %q", f[4])
			}
		}
		if err := s.setBranch(b, asOf); err != nil {
			return nil, err
		}
		return nil, nil
	case "CURRENT":
		var chain []string
		for _, l := range s.chain {
			bound := "head"
			if l.Bound != catalog.Unbounded {
				bound = strconv.FormatInt(l.Bound, 10)
			}
			chain = append(chain, fmt.Sprintf("%d@%s", l.Branch, bound))
		}
		r, err := s.be.Execute(fmt.Sprintf("SELECT head_revision FROM %s WHERE id = %d", s.p.cat.T(catalog.BranchesTable), s.branch.ID))
		if err != nil {
			return nil, err
		}
		head, _ := r.GetInt(0, 0)
		asOf := any(nil)
		if s.asOf >= 0 {
			asOf = s.asOf
		}
		return s.simple([]string{"branch", "id", "head_revision", "as_of_revision", "chain", "strategy"},
			[][]any{{s.branch.Name, s.branch.ID, head, asOf, strings.Join(chain, " > "), fmt.Sprintf("%s point=%v", s.opts.Strategy, s.opts.PointLookups)}})
	case "LIST":
		return s.be.Execute(`SELECT b.id, b.name, p.name AS parent, b.fork_revision, b.head_revision, b.created_at
			FROM ` + s.p.cat.T(catalog.BranchesTable) + ` b LEFT JOIN ` + s.p.cat.T(catalog.BranchesTable) + ` p ON p.id = b.parent_id
			WHERE b.name NOT LIKE '~%' AND b.name NOT LIKE '#deleted-%' ORDER BY b.id`)
	case "MANAGE":
		names := f[2:]
		if len(names) > 0 && strings.EqualFold(names[0], "TABLE") {
			names = names[1:]
		}
		if len(names) == 0 {
			return nil, adminErr("usage: BRANCH MANAGE <table> [<table> ...]")
		}
		for i := range names {
			names[i] = unident(strings.TrimSuffix(names[i], ","))
		}
		if s.db != s.p.cat.DB {
			return nil, adminErr("connect to database %q to manage its tables", s.p.cat.DB)
		}
		if err := s.manageTables(names); err != nil {
			return nil, err
		}
		return nil, nil
	case "TABLES":
		var rows [][]any
		for _, n := range s.p.cat.TableNames() {
			t := s.p.cat.Table(n)
			rows = append(rows, []any{t.Name, t.ID, strings.Join(t.PK, ","), t.AutoInc})
		}
		return s.simple([]string{"table", "id", "primary_key", "auto_increment"}, rows)
	case "STRATEGY":
		if len(f) < 3 {
			return nil, adminErr("usage: BRANCH STRATEGY <latest|notexists|window> [POINT ON|OFF]")
		}
		switch rewrite.Strategy(strings.ToLower(f[2])) {
		case rewrite.NotExists, rewrite.Window, rewrite.Latest:
			s.opts.Strategy = rewrite.Strategy(strings.ToLower(f[2]))
		default:
			return nil, adminErr("unknown strategy %q", f[2])
		}
		if len(f) == 5 && strings.EqualFold(f[3], "POINT") {
			s.opts.PointLookups = strings.EqualFold(f[4], "ON")
		}
		return nil, nil
	}
	return nil, adminErr("unknown command BRANCH %s", f[1])
}

func (s *Session) simple(names []string, rows [][]any) (*mysql.Result, error) {
	if len(rows) == 0 {
		rows = [][]any{}
	}
	rs, err := mysql.BuildSimpleResultset(names, rows, false)
	if err != nil {
		return nil, err
	}
	return mysql.NewResult(rs), nil
}

// publicBranch looks up a branch a client may name: trace workspaces are
// private to their trace and reachable only through trace context.
func (s *Session) publicBranch(name string) (*catalog.Branch, error) {
	if trace.IsWorkspace(name) {
		return nil, mysql.NewError(mysql.ER_BAD_DB_ERROR, fmt.Sprintf("BranchMySQL: unknown branch '%s'", name))
	}
	return s.p.cat.Branch(s.be, name)
}
