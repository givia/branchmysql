// Package catalog keeps BranchMySQL's metadata: the branch tree and the set of
// managed (branch-aware) tables, and performs the schema transformation that
// turns an ordinary table into a managed one.
package catalog

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// Metadata column names added to every managed table.
const (
	ColBranch   = "branch_id"
	ColRevision = "revision"
	ColDeleted  = "is_deleted"

	// Internal names used by generated SQL; application columns must not use
	// the _bm_ prefix.
	ReservedPrefix = "_bm_"

	BranchesTable = "_bm_branches"
	TablesTable   = "_bm_tables"
	LocksTable    = "_bm_locks"

	// TempBase is the first revision number used for uncommitted rows. A
	// transaction writes its rows with revision TempBase+n (unique per open
	// transaction) and renumbers them to the branch's next committed revision
	// inside the same MySQL transaction, just before COMMIT.
	TempBase int64 = 1 << 62

	// Unbounded marks a chain level without an upper revision bound.
	Unbounded int64 = -1
)

// IsMetaColumn reports whether name is a column the application must not see.
func IsMetaColumn(name string) bool {
	l := strings.ToLower(name)
	return l == ColBranch || l == ColRevision || l == ColDeleted || strings.HasPrefix(l, ReservedPrefix)
}

// KeyKind is the comparison domain of a logical primary key column.
type KeyKind int

const (
	KeyInt KeyKind = iota
	KeyUint
	KeyString
)

// Table describes a managed table.
type Table struct {
	ID      int64
	Name    string
	Columns []string  // application-visible columns, in definition order
	PK      []string  // logical primary key columns
	PKKind  []KeyKind // one per PK column
	AutoInc string    // auto-increment column, if any
	// PKDefault holds each PK column's literal default (nil: none, or an
	// expression default). Used when an INSERT omits the column or says DEFAULT.
	PKDefault []*string
	// Uniques are the table's logical UNIQUE keys. Physically they are plain
	// indexes (several versions of a row share the value); the proxy enforces
	// uniqueness among the rows visible in each branch.
	Uniques []*UniqueKey
}

// UniqueKey is one logical UNIQUE constraint.
type UniqueKey struct {
	Name string
	Cols []string
	// Canon holds, per column, a SQL expression template (with %s for the
	// column) that maps equal values (under the column's collation) to equal
	// strings; used for lock keys.
	Canon []string
}

// TouchedBy reports whether assigning the named columns can change the key.
func (u *UniqueKey) TouchedBy(cols map[string]bool) bool {
	for _, c := range u.Cols {
		if cols[strings.ToLower(c)] {
			return true
		}
	}
	return false
}

func canonExpr(dataType string) string {
	switch strings.ToLower(dataType) {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set":
		return "HEX(WEIGHT_STRING(%s))" // collation-aware: 'Ann' and 'ann' agree under _ci
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return "HEX(%s)"
	}
	return "CAST(%s AS CHAR)"
}

func encodeUniques(us []*UniqueKey) string {
	var parts []string
	for _, u := range us {
		parts = append(parts, u.Name+":"+strings.Join(u.Cols, ","))
	}
	return strings.Join(parts, ";")
}

func decodeUniques(s string) []*UniqueKey {
	var out []*UniqueKey
	for _, part := range strings.Split(s, ";") {
		name, cols, ok := strings.Cut(part, ":")
		if !ok || name == "" {
			continue
		}
		out = append(out, &UniqueKey{Name: name, Cols: strings.Split(cols, ",")})
	}
	return out
}

// PKIndex returns the position of column c in the logical PK, or -1.
func (t *Table) PKIndex(c string) int {
	for i, p := range t.PK {
		if strings.EqualFold(p, c) {
			return i
		}
	}
	return -1
}

// HasColumn reports whether c is an application column of t.
func (t *Table) HasColumn(c string) bool {
	for _, x := range t.Columns {
		if strings.EqualFold(x, c) {
			return true
		}
	}
	return false
}

// Branch is a node of the branch tree. ParentID is 0 for the root.
type Branch struct {
	ID       int64
	Name     string
	ParentID int64
	ForkRev  int64 // parent's head revision when this branch was created
}

// Level is one step of a visibility chain: rows of Branch with
// revision <= Bound (or any revision when Bound == Unbounded).
type Level struct {
	Branch int64
	Bound  int64
}

// Catalog caches metadata loaded from the backend.
type Catalog struct {
	DB       string
	RootName string
	// MetaDB holds the _bm_* metadata tables; empty means DB. A separate
	// schema keeps them out of SHOW TABLES and information_schema listings
	// of the application database.
	MetaDB string

	mu       sync.RWMutex
	tables   map[string]*Table
	branches map[int64]*Branch
	byName   map[string]*Branch
}

func New(db, rootName, metaDB string) *Catalog {
	return &Catalog{DB: db, RootName: rootName, MetaDB: metaDB}
}

// T returns the fully qualified name of a metadata table. Always qualified,
// so it works whatever database the session has selected with USE.
func (c *Catalog) T(name string) string {
	db := c.MetaDB
	if db == "" {
		db = c.DB
	}
	return QuoteIdent(db) + "." + name
}

// Bootstrap creates the metadata tables and the root branch if needed and
// loads the catalog.
func (c *Catalog) Bootstrap(conn *client.Conn) error {
	stmts := []string{
		`CREATE DATABASE IF NOT EXISTS ` + strings.Split(c.T(""), ".")[0],
		`CREATE TABLE IF NOT EXISTS ` + c.T(BranchesTable) + ` (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(64) NOT NULL,
			parent_id BIGINT NULL,
			fork_revision BIGINT NULL,
			head_revision BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			UNIQUE KEY name_uq (name)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS ` + c.T(TablesTable) + ` (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(64) NOT NULL,
			pk_columns VARCHAR(1024) NOT NULL,
			unique_keys VARCHAR(4096) NOT NULL DEFAULT '',
			managed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			UNIQUE KEY name_uq (name)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS ` + c.T(LocksTable) + ` (
			table_id INT NOT NULL,
			branch_id BIGINT NOT NULL,
			lock_key VARBINARY(3000) NOT NULL,
			PRIMARY KEY (table_id, branch_id, lock_key)
		) ENGINE=InnoDB`,
		fmt.Sprintf(`INSERT IGNORE INTO `+c.T(BranchesTable)+` (id, name, parent_id, fork_revision, head_revision) VALUES (1, %s, NULL, NULL, 0)`, QuoteString(c.RootName, false)),
	}
	for _, s := range stmts {
		if _, err := conn.Execute(s); err != nil {
			return fmt.Errorf("bootstrap: %w", err)
		}
	}
	// Metadata created by an older version lacks unique_keys.
	meta := c.MetaDB
	if meta == "" {
		meta = c.DB
	}
	r, err := conn.Execute(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'unique_keys'`, meta, TablesTable)
	if err != nil {
		return err
	}
	if n, _ := r.GetInt(0, 0); n == 0 {
		if _, err := conn.Execute(`ALTER TABLE ` + c.T(TablesTable) + ` ADD COLUMN unique_keys VARCHAR(4096) NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	return c.Load(conn)
}

// Load (re)reads branches and managed tables.
func (c *Catalog) Load(conn *client.Conn) error {
	if err := c.loadBranches(conn); err != nil {
		return err
	}
	r, err := conn.Execute(`SELECT id, name, pk_columns, unique_keys FROM ` + c.T(TablesTable))
	if err != nil {
		return err
	}
	tables := map[string]*Table{}
	for i := 0; i < r.RowNumber(); i++ {
		id, _ := r.GetInt(i, 0)
		name, _ := r.GetString(i, 1)
		pkcols, _ := r.GetString(i, 2)
		uks, _ := r.GetString(i, 3)
		t, err := describeManaged(conn, c.DB, name, strings.Split(pkcols, ","), decodeUniques(uks))
		if err != nil {
			return err
		}
		t.ID = id
		tables[name] = t
	}
	c.mu.Lock()
	c.tables = tables
	c.mu.Unlock()
	return nil
}

func (c *Catalog) loadBranches(conn *client.Conn) error {
	r, err := conn.Execute(`SELECT id, name, IFNULL(parent_id, 0), IFNULL(fork_revision, 0) FROM ` + c.T(BranchesTable))
	if err != nil {
		return err
	}
	branches := map[int64]*Branch{}
	byName := map[string]*Branch{}
	for i := 0; i < r.RowNumber(); i++ {
		b := &Branch{}
		b.ID, _ = r.GetInt(i, 0)
		b.Name, _ = r.GetString(i, 1)
		b.ParentID, _ = r.GetInt(i, 2)
		b.ForkRev, _ = r.GetInt(i, 3)
		branches[b.ID] = b
		byName[b.Name] = b
	}
	c.mu.Lock()
	c.branches, c.byName = branches, byName
	c.mu.Unlock()
	return nil
}

// Table returns the managed table with the given name, or nil.
func (c *Catalog) Table(name string) *Table {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.tables[name]
}

// TableNames lists the managed tables.
func (c *Catalog) TableNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var n []string
	for k := range c.tables {
		n = append(n, k)
	}
	sort.Strings(n)
	return n
}

// Branch looks a branch up by name, reloading the branch list on a miss.
// Branch rows other than head_revision are immutable, so caching is safe.
func (c *Catalog) Branch(conn *client.Conn, name string) (*Branch, error) {
	c.mu.RLock()
	b := c.byName[name]
	c.mu.RUnlock()
	if b != nil {
		return b, nil
	}
	if err := c.loadBranches(conn); err != nil {
		return nil, err
	}
	c.mu.RLock()
	b = c.byName[name]
	c.mu.RUnlock()
	if b == nil {
		return nil, mysql.NewError(mysql.ER_BAD_DB_ERROR, fmt.Sprintf("BranchMySQL: unknown branch '%s'", name))
	}
	return b, nil
}

// Chain returns the visibility chain of b, nearest first. ownBound limits the
// branch's own revisions (Unbounded for live sessions).
func (c *Catalog) Chain(b *Branch, ownBound int64) ([]Level, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	levels := []Level{{Branch: b.ID, Bound: ownBound}}
	cur := b
	for cur.ParentID != 0 {
		p := c.branches[cur.ParentID]
		if p == nil {
			return nil, fmt.Errorf("branch %d: parent %d not loaded", cur.ID, cur.ParentID)
		}
		levels = append(levels, Level{Branch: p.ID, Bound: cur.ForkRev})
		cur = p
		if len(levels) > 64 {
			return nil, fmt.Errorf("branch hierarchy too deep or cyclic")
		}
	}
	return levels, nil
}

// CreateBranch forks name from parent at the parent's current committed head.
// No data is copied: one metadata row is inserted.
func (c *Catalog) CreateBranch(conn *client.Conn, name string, parent *Branch) (*Branch, error) {
	// A consistent read of head_revision returns the last *committed* head.
	// Revisions are allocated and published under the branch row lock at
	// commit time, so every committed parent row has revision <= that head and
	// every later commit gets a larger one.
	_, err := conn.Execute(fmt.Sprintf(
		`INSERT INTO %s (name, parent_id, fork_revision) SELECT %s, id, head_revision FROM %s WHERE id = %d`,
		c.T(BranchesTable), QuoteString(name, false), c.T(BranchesTable), parent.ID))
	if err != nil {
		return nil, err
	}
	return c.Branch(conn, name)
}

// ---------------------------------------------------------------------------
// Schema transformation

type colInfo struct {
	name, dataType, extra, columnType string
	generated                         bool
	def                               *string
}

type indexInfo struct {
	name    string
	unique  bool
	kind    string
	columns []string // with optional (len) suffix, already quoted
	expr    bool
}

func describeColumns(conn *client.Conn, db, table string) ([]colInfo, error) {
	r, err := conn.Execute(`SELECT COLUMN_NAME, DATA_TYPE, EXTRA, COLUMN_TYPE, GENERATION_EXPRESSION, COLUMN_DEFAULT
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
		ORDER BY ORDINAL_POSITION`, db, table)
	if err != nil {
		return nil, err
	}
	var cols []colInfo
	for i := 0; i < r.RowNumber(); i++ {
		var ci colInfo
		ci.name, _ = r.GetString(i, 0)
		ci.dataType, _ = r.GetString(i, 1)
		ci.extra, _ = r.GetString(i, 2)
		ci.columnType, _ = r.GetString(i, 3)
		gen, _ := r.GetString(i, 4)
		ci.generated = gen != ""
		if isNull, _ := r.IsNull(i, 5); !isNull && !strings.Contains(strings.ToUpper(ci.extra), "DEFAULT_GENERATED") {
			d, _ := r.GetString(i, 5)
			ci.def = &d
		}
		cols = append(cols, ci)
	}
	if len(cols) == 0 {
		return nil, mysql.NewError(mysql.ER_NO_SUCH_TABLE, fmt.Sprintf("Table '%s' doesn't exist", table))
	}
	return cols, nil
}

func describeIndexes(conn *client.Conn, db, table string) ([]*indexInfo, error) {
	r, err := conn.Execute(`SELECT INDEX_NAME, NON_UNIQUE, INDEX_TYPE, COLUMN_NAME, SUB_PART, EXPRESSION
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
		ORDER BY INDEX_NAME, SEQ_IN_INDEX`, db, table)
	if err != nil {
		return nil, err
	}
	var out []*indexInfo
	byName := map[string]*indexInfo{}
	for i := 0; i < r.RowNumber(); i++ {
		name, _ := r.GetString(i, 0)
		nonUnique, _ := r.GetInt(i, 1)
		kind, _ := r.GetString(i, 2)
		col, _ := r.GetString(i, 3)
		sub, _ := r.GetString(i, 4)
		expr, _ := r.GetString(i, 5)
		ix := byName[name]
		if ix == nil {
			ix = &indexInfo{name: name, unique: nonUnique == 0, kind: kind}
			byName[name] = ix
			out = append(out, ix)
		}
		if expr != "" {
			ix.expr = true
			continue
		}
		c := QuoteIdent(col)
		if sub != "" {
			c += "(" + sub + ")"
		}
		ix.columns = append(ix.columns, c)
	}
	return out, nil
}

func keyKind(dataType, columnType string) (KeyKind, bool) {
	switch strings.ToLower(dataType) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		if strings.Contains(strings.ToLower(columnType), "unsigned") {
			return KeyUint, true
		}
		return KeyInt, true
	case "char", "varchar", "binary", "varbinary":
		return KeyString, true
	}
	return 0, false
}

func describeManaged(conn *client.Conn, db, name string, pk []string, uniques []*UniqueKey) (*Table, error) {
	cols, err := describeColumns(conn, db, name)
	if err != nil {
		return nil, err
	}
	t := &Table{Name: name, PK: pk}
	types := map[string]colInfo{}
	for _, c := range cols {
		types[strings.ToLower(c.name)] = c
		if IsMetaColumn(c.name) {
			continue
		}
		t.Columns = append(t.Columns, c.name)
		if strings.Contains(strings.ToLower(c.extra), "auto_increment") {
			t.AutoInc = c.name
		}
	}
	for _, p := range pk {
		ci, ok := types[strings.ToLower(p)]
		if !ok {
			return nil, fmt.Errorf("managed table %s: PK column %s missing", name, p)
		}
		k, _ := keyKind(ci.dataType, ci.columnType)
		t.PKKind = append(t.PKKind, k)
		t.PKDefault = append(t.PKDefault, ci.def)
	}
	for _, u := range uniques {
		for _, c := range u.Cols {
			ci, ok := types[strings.ToLower(c)]
			if !ok {
				return nil, fmt.Errorf("managed table %s: unique column %s missing", name, c)
			}
			u.Canon = append(u.Canon, canonExpr(ci.dataType))
		}
		t.Uniques = append(t.Uniques, u)
	}
	return t, nil
}

// ManageTable converts an ordinary InnoDB table into a branch-aware table.
// Existing rows become revision 0 of the root branch. It refuses tables whose
// constraints the PoC cannot preserve logically instead of silently weakening
// them.
func (c *Catalog) ManageTable(conn *client.Conn, name string) error {
	if c.Table(name) != nil {
		return mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("BranchMySQL: table '%s' is already managed", name))
	}
	if strings.HasPrefix(strings.ToLower(name), ReservedPrefix) {
		return unsupported("managing BranchMySQL metadata tables")
	}
	cols, err := describeColumns(conn, c.DB, name)
	if err != nil {
		return err
	}
	colType := map[string]colInfo{}
	autoInc := ""
	for _, ci := range cols {
		if IsMetaColumn(ci.name) {
			return unsupported(fmt.Sprintf("table '%s' already has a column named '%s' (reserved by BranchMySQL)", name, ci.name))
		}
		if ci.generated {
			return unsupported(fmt.Sprintf("generated column '%s' in a branched table", ci.name))
		}
		if strings.Contains(strings.ToLower(ci.extra), "auto_increment") {
			autoInc = ci.name
		}
		colType[strings.ToLower(ci.name)] = ci
	}
	r, err := conn.Execute(`SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE'`, c.DB, name)
	if err != nil {
		return err
	}
	if r.RowNumber() != 1 {
		return unsupported(fmt.Sprintf("'%s' is not a base table", name))
	}
	if eng, _ := r.GetString(0, 0); !strings.EqualFold(eng, "InnoDB") {
		return unsupported("non-InnoDB branched tables")
	}
	r, err = conn.Execute(`SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE
		WHERE REFERENCED_TABLE_NAME IS NOT NULL AND ((TABLE_SCHEMA = ? AND TABLE_NAME = ?)
		OR (REFERENCED_TABLE_SCHEMA = ? AND REFERENCED_TABLE_NAME = ?))`, c.DB, name, c.DB, name)
	if err != nil {
		return err
	}
	if n, _ := r.GetInt(0, 0); n > 0 {
		return unsupported("foreign keys on branched tables (logical foreign keys are not implemented)")
	}
	r, err = conn.Execute(`SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ?`, c.DB, name)
	if err != nil {
		return err
	}
	if n, _ := r.GetInt(0, 0); n > 0 {
		return unsupported("triggers on branched tables")
	}

	indexes, err := describeIndexes(conn, c.DB, name)
	if err != nil {
		return err
	}
	var pk []string
	var alters []string
	var uniques []*UniqueKey
	for _, ix := range indexes {
		if ix.name == "PRIMARY" {
			for _, col := range ix.columns {
				pk = append(pk, unquoteIdent(col))
			}
			continue
		}
		if ix.expr || ix.kind != "BTREE" {
			return unsupported(fmt.Sprintf("index '%s' (%s or functional index) on a branched table", ix.name, ix.kind))
		}
		if ix.unique {
			u := &UniqueKey{Name: ix.name}
			for _, col := range ix.columns {
				if strings.Contains(col, "(") {
					return unsupported(fmt.Sprintf("UNIQUE index '%s' on a column prefix", ix.name))
				}
				u.Cols = append(u.Cols, unquoteIdent(col))
			}
			uniques = append(uniques, u)
		}
	}
	if len(pk) == 0 {
		return unsupported("branched tables without a PRIMARY KEY")
	}
	for _, p := range pk {
		ci := colType[strings.ToLower(p)]
		if _, ok := keyKind(ci.dataType, ci.columnType); !ok {
			return unsupported(fmt.Sprintf("primary key column '%s' of type %s (supported: integer and (var)char/(var)binary)", p, ci.dataType))
		}
	}
	var pkq []string
	for _, p := range pk {
		pkq = append(pkq, QuoteIdent(p))
	}

	alters = append(alters,
		fmt.Sprintf("ADD COLUMN %s BIGINT NOT NULL DEFAULT 1", QuoteIdent(ColBranch)),
		fmt.Sprintf("ADD COLUMN %s BIGINT NOT NULL DEFAULT 0", QuoteIdent(ColRevision)),
		fmt.Sprintf("ADD COLUMN %s BOOLEAN NOT NULL DEFAULT FALSE", QuoteIdent(ColDeleted)),
		"DROP PRIMARY KEY",
		// revision DESC: the newest version of a key comes first in index
		// order, which is what every visibility probe looks for.
		fmt.Sprintf("ADD PRIMARY KEY (%s, %s, %s DESC)", QuoteIdent(ColBranch), strings.Join(pkq, ", "), QuoteIdent(ColRevision)),
		fmt.Sprintf("ADD KEY `_bm_rev` (%s, %s)", QuoteIdent(ColBranch), QuoteIdent(ColRevision)),
	)
	if autoInc != "" {
		// InnoDB needs an index whose first column is the AUTO_INCREMENT column.
		alters = append(alters, fmt.Sprintf("ADD KEY `_bm_autoinc` (%s)", QuoteIdent(autoInc)))
	}
	for _, ix := range indexes {
		if ix.name == "PRIMARY" {
			continue
		}
		cols := []string{QuoteIdent(ColBranch)}
		cols = append(cols, ix.columns...)
		for _, p := range pkq {
			if !contains(ix.columns, p) {
				cols = append(cols, p)
			}
		}
		cols = append(cols, QuoteIdent(ColRevision)+" DESC")
		alters = append(alters, "DROP INDEX "+QuoteIdent(ix.name),
			fmt.Sprintf("ADD INDEX %s (%s)", QuoteIdent(ix.name), strings.Join(cols, ", ")))
	}
	qn := QuoteIdent(c.DB) + "." + QuoteIdent(name)
	if _, err := conn.Execute(fmt.Sprintf("ALTER TABLE %s %s", qn, strings.Join(alters, ", "))); err != nil {
		return err
	}
	// Defaults were only needed to tag existing rows; physical writes always
	// set the metadata explicitly.
	if _, err := conn.Execute(fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT, ALTER COLUMN %s DROP DEFAULT",
		qn, QuoteIdent(ColBranch), QuoteIdent(ColRevision))); err != nil {
		return err
	}
	if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (name, pk_columns, unique_keys) VALUES (?, ?, ?)", c.T(TablesTable)), name, strings.Join(pk, ","), encodeUniques(uniques)); err != nil {
		return err
	}
	return c.Load(conn)
}

func unsupported(what string) error {
	return mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, "BranchMySQL does not support "+what)
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// QuoteIdent quotes a MySQL identifier with backticks.
func QuoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

func unquoteIdent(s string) string {
	s = strings.TrimSuffix(strings.TrimPrefix(s, "`"), "`")
	return strings.ReplaceAll(s, "``", "`")
}

// QuoteString renders s as a single-quoted SQL string literal that is valid
// with and without NO_BACKSLASH_ESCAPES.
func QuoteString(s string, noBackslashEscapes bool) string {
	if !noBackslashEscapes {
		s = strings.ReplaceAll(s, `\`, `\\`)
	}
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// KeyLiteral renders a canonical key value of the given kind as SQL.
func KeyLiteral(v string, k KeyKind, noBackslashEscapes bool) string {
	if k != KeyString {
		if _, err := strconv.ParseInt(v, 10, 64); err == nil {
			return v
		}
		if _, err := strconv.ParseUint(v, 10, 64); err == nil {
			return v
		}
	}
	return QuoteString(v, noBackslashEscapes)
}

// Forget removes dropped tables from the catalog (used with auto-manage).
func (c *Catalog) Forget(conn *client.Conn, names []string) error {
	for _, n := range names {
		if _, err := conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE name = ?", c.T(TablesTable)), n); err != nil {
			return err
		}
	}
	return c.Load(conn)
}

// NewStatic builds a catalog from in-memory definitions (tests, tools).
func NewStatic(db string, tables ...*Table) *Catalog {
	c := &Catalog{DB: db, tables: map[string]*Table{}, branches: map[int64]*Branch{}, byName: map[string]*Branch{}}
	for _, t := range tables {
		c.tables[t.Name] = t
	}
	return c
}
