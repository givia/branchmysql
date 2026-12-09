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
	// ColSuperseded holds the revision of the next version of the same key
	// in the same branch (0: none yet). Set at publication; reads use it to
	// skip versions that can't be visible without probing for newer ones.
	ColSuperseded = "superseded_at"
	// HiddenPK is the invisible row id added to tables without a primary key.
	HiddenPK = "_bm_rowid"

	// Internal names used by generated SQL; application columns must not use
	// the _bm_ prefix.
	ReservedPrefix = "_bm_"

	BranchesTable = "_bm_branches"
	VersionTable  = "_bm_catalog"
	ViewsTable    = "_bm_views"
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
	return l == ColBranch || l == ColRevision || l == ColDeleted || l == ColSuperseded || strings.HasPrefix(l, ReservedPrefix)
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
	// PKNoDefault marks PK columns without any default (MySQL then uses the
	// type's implicit default, 0 or '', or fails in strict mode).
	PKNoDefault []bool
	// PKCollation is each PK column's collation ("" for numeric and binary
	// columns): string keys equal under it are the same logical row.
	PKCollation []string
	// HasSuperseded: the table has the superseded_at column.
	HasSuperseded bool

	// Uniques are the table's logical UNIQUE keys. Physically they are plain
	// indexes (several versions of a row share the value); the proxy enforces
	// uniqueness among the rows visible in each branch.
	Uniques []*UniqueKey
	// FKs are the table's logical foreign keys (this table is the child).
	FKs []*ForeignKey
	// IndexDefs holds each secondary index's columns as the application
	// defined them ("col" or "col(len)"), before the branch layout was added.
	IndexDefs map[string][]string
}

func encodeIndexDefs(m map[string][]string) string {
	var names []string
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	var parts []string
	for _, n := range names {
		parts = append(parts, n+":"+strings.Join(m[n], "|"))
	}
	return strings.Join(parts, ";")
}

func decodeIndexDefs(s string) map[string][]string {
	m := map[string][]string{}
	for _, part := range strings.Split(s, ";") {
		name, cols, ok := strings.Cut(part, ":")
		if ok && name != "" {
			m[name] = strings.Split(cols, "|")
		}
	}
	return m
}

// IndexPart renders an index column ("col" or "col(len)") as SQL.
func IndexPart(p string) string {
	if i := strings.Index(p, "("); i > 0 {
		return QuoteIdent(p[:i]) + p[i:]
	}
	return QuoteIdent(p)
}

// ForeignKey is a logical foreign key of a child table (RESTRICT / NO ACTION).
type ForeignKey struct {
	Name       string
	Cols       []string // child columns
	Parent     string
	ParentCols []string // referenced columns: the parent's PK or a UNIQUE key
	OnDelete   string   // RESTRICT (also NO ACTION), CASCADE or SET NULL
	OnUpdate   string   // as MySQL reports it; applies when a referenced key moves
}

// Describe renders the constraint as MySQL does in FK error messages.
func (f *ForeignKey) Describe(db, child string) string {
	var cc, pc []string
	for _, c := range f.Cols {
		cc = append(cc, QuoteIdent(c))
	}
	for _, c := range f.ParentCols {
		pc = append(pc, QuoteIdent(c))
	}
	return fmt.Sprintf("%s.%s, CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s)",
		QuoteIdent(db), QuoteIdent(child), QuoteIdent(f.Name), strings.Join(cc, ", "), QuoteIdent(f.Parent), strings.Join(pc, ", "))
}

func encodeFKs(fks []*ForeignKey) string {
	var parts []string
	for _, f := range fks {
		p := f.Name + ":" + strings.Join(f.Cols, ",") + ">" + f.Parent + ":" + strings.Join(f.ParentCols, ",")
		if (f.OnDelete != "" && f.OnDelete != "RESTRICT") || (f.OnUpdate != "" && f.OnUpdate != "RESTRICT") {
			p += "@" + f.OnDelete + "@" + f.OnUpdate
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, ";")
}

func decodeFKs(s string) []*ForeignKey {
	var out []*ForeignKey
	for _, part := range strings.Split(s, ";") {
		child, parent, ok := strings.Cut(part, ">")
		if !ok {
			continue
		}
		name, cols, _ := strings.Cut(child, ":")
		parent, rules, _ := strings.Cut(parent, "@")
		rule, upd, _ := strings.Cut(rules, "@")
		if rule == "" {
			rule = "RESTRICT"
		}
		if upd == "" {
			upd = "RESTRICT"
		}
		ptab, pcols, _ := strings.Cut(parent, ":")
		out = append(out, &ForeignKey{Name: name, Cols: strings.Split(cols, ","), Parent: ptab, ParentCols: strings.Split(pcols, ","), OnDelete: rule, OnUpdate: upd})
	}
	return out
}

// ChildRef is a foreign key seen from its parent table.
type ChildRef struct {
	Child *Table
	FK    *ForeignKey
}

// Children lists the logical foreign keys that reference table name.
func (c *Catalog) Children(name string) []ChildRef {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []ChildRef
	for _, t := range c.tables {
		for _, f := range t.FKs {
			if f.Parent == name {
				out = append(out, ChildRef{Child: t, FK: f})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Child.Name+out[i].FK.Name < out[j].Child.Name+out[j].FK.Name })
	return out
}

// View is a logical view over branched tables: reads of it are expanded into
// its SELECT, which is then read through the session's branch.
type View struct {
	Name string
	Cols []string // optional column list
	SQL  string   // the SELECT as the application wrote it (normalized)
	// Temptable: ALGORITHM=TEMPTABLE (never updatable); Check: WITH CHECK
	// OPTION.
	Temptable, Check bool
}

// View returns the logical view with the given name, or nil.
func (c *Catalog) View(name string) *View {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.views[name]
}

// ViewNames lists the logical views.
func (c *Catalog) ViewNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var n []string
	for k := range c.views {
		n = append(n, k)
	}
	sort.Strings(n)
	return n
}

// SaveView stores (or replaces) a logical view.
func (c *Catalog) SaveView(conn *client.Conn, v *View) error {
	var opts []string
	if v.Temptable {
		opts = append(opts, "temptable")
	}
	if v.Check {
		opts = append(opts, "check")
	}
	if _, err := conn.Execute(fmt.Sprintf("REPLACE INTO %s (name, cols, definition, options) VALUES (?, ?, ?, ?)", c.T(ViewsTable)),
		v.Name, strings.Join(v.Cols, ","), v.SQL, strings.Join(opts, ",")); err != nil {
		return err
	}
	return c.changed(conn)
}

// DropView removes a logical view.
func (c *Catalog) DropView(conn *client.Conn, name string) error {
	if _, err := conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE name = ?", c.T(ViewsTable)), name); err != nil {
		return err
	}
	return c.changed(conn)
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

// HiddenKey reports whether t's key is the invisible row id.
func (t *Table) HiddenKey() bool { return len(t.PK) == 1 && t.PK[0] == HiddenPK }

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
	// Temp, when non-zero, is the reading transaction's own uncommitted
	// revision, visible in addition to revisions <= Bound (snapshot reads).
	Temp int64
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
	version  int64 // _bm_catalog.version this cache was loaded at
	tables   map[string]*Table
	views    map[string]*View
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
			dist_pending BIGINT NOT NULL DEFAULT 0,
			dist_epoch BIGINT NOT NULL DEFAULT 0,
			UNIQUE KEY name_uq (name)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS ` + c.T(TablesTable) + ` (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(64) NOT NULL,
			pk_columns VARCHAR(1024) NOT NULL,
			unique_keys TEXT NULL,
			foreign_keys TEXT NULL,
			index_defs TEXT NULL,
			managed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			UNIQUE KEY name_uq (name)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS ` + c.T(VersionTable) + ` (
			id TINYINT NOT NULL PRIMARY KEY,
			version BIGINT NOT NULL
		) ENGINE=InnoDB`,
		`INSERT IGNORE INTO ` + c.T(VersionTable) + ` VALUES (1, 0)`,
		`CREATE TABLE IF NOT EXISTS ` + c.T(ViewsTable) + ` (
			name VARCHAR(64) NOT NULL PRIMARY KEY,
			cols TEXT NULL,
			definition MEDIUMTEXT NOT NULL,
			options VARCHAR(64) NULL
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
	// Metadata created by an older version lacks newer columns.
	meta := c.MetaDB
	if meta == "" {
		meta = c.DB
	}
	for _, col := range []string{"unique_keys", "foreign_keys", "index_defs"} {
		r, err := conn.Execute(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`, meta, TablesTable, col)
		if err != nil {
			return err
		}
		if n, _ := r.GetInt(0, 0); n == 0 {
			if _, err := conn.Execute(`ALTER TABLE ` + c.T(TablesTable) + ` ADD COLUMN ` + col + ` TEXT NULL`); err != nil {
				return err
			}
		}
	}
	// Distributed traces (docs/DIST_PROTOCOL.md §4.1): the pending
	// reservation of a branch and the counter of reservations/resolutions.
	for _, col := range []string{"dist_pending", "dist_epoch"} {
		r, err := conn.Execute(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`, meta, BranchesTable, col)
		if err != nil {
			return err
		}
		if n, _ := r.GetInt(0, 0); n == 0 {
			if _, err := conn.Execute(`ALTER TABLE ` + c.T(BranchesTable) + ` ADD COLUMN ` + col + ` BIGINT NOT NULL DEFAULT 0`); err != nil {
				return err
			}
		}
	}
	r, err := conn.Execute(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'options'`, meta, ViewsTable)
	if err != nil {
		return err
	}
	if n, _ := r.GetInt(0, 0); n == 0 {
		if _, err := conn.Execute(`ALTER TABLE ` + c.T(ViewsTable) + ` ADD COLUMN options VARCHAR(64) NULL`); err != nil {
			return err
		}
	}
	if err := c.Load(conn); err != nil {
		return err
	}
	// Tables branched by an older version lack superseded_at. 0 means "not
	// known to be superseded", which is always safe, so adding the column
	// (instantly) is enough; versions published from now on are marked.
	added := false
	for _, t := range c.allTables() {
		if !t.HasSuperseded {
			if _, err := conn.Execute(fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN %s BIGINT NOT NULL DEFAULT 0, ALGORITHM=INSTANT",
				QuoteIdent(c.DB), QuoteIdent(t.Name), QuoteIdent(ColSuperseded))); err == nil {
				added = true
			}
		}
	}
	if added {
		return c.Load(conn)
	}
	return nil
}

func (c *Catalog) allTables() []*Table {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []*Table
	for _, t := range c.tables {
		out = append(out, t)
	}
	return out
}

// changed records a catalog change for other proxy processes (they poll the
// version, see Refresh) and reloads this cache.
func (c *Catalog) changed(conn *client.Conn) error {
	if _, err := conn.Execute(`UPDATE ` + c.T(VersionTable) + ` SET version = version + 1 WHERE id = 1`); err != nil {
		return err
	}
	return c.Load(conn)
}

// Refresh reloads the catalog if another proxy changed it.
func (c *Catalog) Refresh(conn *client.Conn) error {
	r, err := conn.Execute(`SELECT version FROM ` + c.T(VersionTable) + ` WHERE id = 1`)
	if err != nil {
		return err
	}
	v, _ := r.GetInt(0, 0)
	c.mu.RLock()
	same := v == c.version
	c.mu.RUnlock()
	if same {
		return nil
	}
	return c.Load(conn)
}

// Load (re)reads branches and managed tables.
func (c *Catalog) Load(conn *client.Conn) error {
	vr, err := conn.Execute(`SELECT version FROM ` + c.T(VersionTable) + ` WHERE id = 1`)
	if err != nil {
		return err
	}
	version, _ := vr.GetInt(0, 0)
	if err := c.loadBranches(conn); err != nil {
		return err
	}
	r, err := conn.Execute(`SELECT id, name, pk_columns, IFNULL(unique_keys, ''), IFNULL(foreign_keys, ''), IFNULL(index_defs, '') FROM ` + c.T(TablesTable))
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
		fks, _ := r.GetString(i, 4)
		t.FKs = decodeFKs(fks)
		defs, _ := r.GetString(i, 5)
		t.IndexDefs = decodeIndexDefs(defs)
		tables[name] = t
	}
	views := map[string]*View{}
	vr, err = conn.Execute(`SELECT name, IFNULL(cols, ''), definition, IFNULL(options, '') FROM ` + c.T(ViewsTable))
	if err != nil {
		return err
	}
	for i := 0; i < vr.RowNumber(); i++ {
		v := &View{}
		v.Name, _ = vr.GetString(i, 0)
		cols, _ := vr.GetString(i, 1)
		if cols != "" {
			v.Cols = strings.Split(cols, ",")
		}
		v.SQL, _ = vr.GetString(i, 2)
		opts, _ := vr.GetString(i, 3)
		v.Temptable = strings.Contains(opts, "temptable")
		v.Check = strings.Contains(opts, "check")
		views[v.Name] = v
	}
	c.mu.Lock()
	c.tables = tables
	c.views = views
	c.version = version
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
		if isDeletedName(b.Name) {
			continue
		}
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

// Branch looks a branch up by name. The list is reloaded every time (it is
// small, and this runs only at login and on BRANCH commands), so a branch
// deleted through another proxy process is not served from the cache.
func (c *Catalog) Branch(conn *client.Conn, name string) (*Branch, error) {
	if err := c.loadBranches(conn); err != nil {
		return nil, err
	}
	c.mu.RLock()
	b := c.byName[name]
	c.mu.RUnlock()
	if b == nil {
		return nil, mysql.NewError(mysql.ER_BAD_DB_ERROR, fmt.Sprintf("BranchMySQL: unknown branch '%s'", name))
	}
	return b, nil
}

// BranchByID returns a branch by id, reloading the list on a miss (branches
// created by another process, such as trace workspaces). nil if unknown.
func (c *Catalog) BranchByID(conn *client.Conn, id int64) (*Branch, error) {
	c.mu.RLock()
	b := c.branches[id]
	c.mu.RUnlock()
	if b != nil {
		return b, nil
	}
	if err := c.loadBranches(conn); err != nil {
		return nil, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.branches[id], nil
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
	// A locking read of head_revision returns the last *committed* head.
	// Revisions are allocated and published under the branch row lock at
	// commit time, so every committed parent row has revision <= that head and
	// every later commit gets a larger one. The shared lock, held until the
	// new row is committed, also keeps BRANCH DELETE of the parent out.
	if _, err := conn.Execute("BEGIN"); err != nil {
		return nil, err
	}
	r, err := conn.Execute(fmt.Sprintf(`SELECT head_revision, name, dist_pending FROM %s WHERE id = %d FOR SHARE`, c.T(BranchesTable), parent.ID))
	if err == nil && (r.RowNumber() == 0 || isDeletedName(rowString(r, 1))) {
		err = mysql.NewError(mysql.ER_BAD_DB_ERROR, fmt.Sprintf("BranchMySQL: unknown branch '%s'", parent.Name))
	}
	if err == nil {
		if p, _ := r.GetInt(0, 2); p != 0 {
			err = ErrPending(parent.Name)
		}
	}
	if err == nil {
		head, _ := r.GetInt(0, 0)
		_, err = conn.Execute(fmt.Sprintf(`INSERT INTO %s (name, parent_id, fork_revision) VALUES (%s, %d, %d)`,
			c.T(BranchesTable), QuoteString(name, false), parent.ID, head))
	}
	if err != nil {
		_, _ = conn.Execute("ROLLBACK")
		return nil, err
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return nil, err
	}
	return c.Branch(conn, name)
}

func rowString(r *mysql.Result, col int) string {
	v, _ := r.GetString(0, col)
	return v
}

// deletedPrefix marks a branch whose deletion has started: the row keeps its
// id (and its lock) until every row of the branch is gone, but no session can
// use it, fork it or commit to it. Branch names cannot contain '#'.
const deletedPrefix = "#deleted-"

func isDeletedName(n string) bool { return strings.HasPrefix(n, deletedPrefix) }

// ErrPending is the error for an operation refused because the branch has a
// pending (in-doubt) distributed reservation (docs/DIST_PROTOCOL.md §4.6).
// 1213 tells clients to retry the whole transaction.
func ErrPending(branch string) error {
	return mysql.NewError(mysql.ER_LOCK_DEADLOCK, fmt.Sprintf("BranchMySQL: branch '%s' has an in-doubt distributed commit; retry the transaction", branch))
}

// DeleteBranch removes a branch and all of its rows. It fails for the root
// branch and for a branch that other branches were forked from. The branch
// row is first renamed (in a transaction holding its lock, which commits
// and forks also take), so from then on nobody can use, fork or commit to
// it; then its rows and lock records are deleted in batches, and finally the
// row itself. A deletion that stops half-way is finished by
// FinishDeletedBranches.
func (c *Catalog) DeleteBranch(conn *client.Conn, b *Branch) (int64, error) {
	if b.ParentID == 0 {
		return 0, mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("BranchMySQL: the root branch '%s' cannot be deleted", b.Name))
	}
	fail := func(err error) (int64, error) {
		_, _ = conn.Execute("ROLLBACK")
		return 0, err
	}
	if _, err := conn.Execute("BEGIN"); err != nil {
		return 0, err
	}
	r, err := conn.Execute(fmt.Sprintf("SELECT name, dist_pending FROM %s WHERE id = %d FOR UPDATE", c.T(BranchesTable), b.ID))
	if err != nil {
		return fail(err)
	}
	if r.RowNumber() == 0 || isDeletedName(rowString(r, 0)) {
		return fail(mysql.NewError(mysql.ER_BAD_DB_ERROR, fmt.Sprintf("BranchMySQL: unknown branch '%s'", b.Name)))
	}
	if p, _ := r.GetInt(0, 1); p != 0 {
		return fail(ErrPending(b.Name))
	}
	r, err = conn.Execute(fmt.Sprintf("SELECT name FROM %s WHERE parent_id = %d ORDER BY id FOR SHARE", c.T(BranchesTable), b.ID))
	if err != nil {
		return fail(err)
	}
	if r.RowNumber() > 0 {
		var kids []string
		for i := 0; i < r.RowNumber(); i++ {
			n, _ := r.GetString(i, 0)
			kids = append(kids, n)
		}
		return fail(mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("BranchMySQL: branch '%s' has child branches (%s); delete them first", b.Name, strings.Join(kids, ", "))))
	}
	if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET name = %s WHERE id = %d", c.T(BranchesTable), QuoteString(fmt.Sprintf("%s%d", deletedPrefix, b.ID), false), b.ID)); err != nil {
		return fail(err)
	}
	if _, err := conn.Execute("COMMIT"); err != nil {
		return 0, err
	}
	_ = c.loadBranches(conn)
	return c.purgeBranch(conn, b.ID)
}

// ChildBranches lists the names of the branches forked from id (as loaded).
func (c *Catalog) ChildBranches(id int64) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var kids []string
	for _, b := range c.branches {
		if b.ParentID == id {
			kids = append(kids, b.Name)
		}
	}
	sort.Strings(kids)
	return kids
}

// FinishDeletedBranches completes deletions that stopped half-way.
func (c *Catalog) FinishDeletedBranches(conn *client.Conn) error {
	r, err := conn.Execute(fmt.Sprintf("SELECT id FROM %s WHERE name LIKE '%s%%'", c.T(BranchesTable), deletedPrefix))
	if err != nil {
		return err
	}
	for i := 0; i < r.RowNumber(); i++ {
		id, _ := r.GetInt(i, 0)
		if _, err := c.purgeBranch(conn, id); err != nil {
			return err
		}
	}
	return nil
}

// purgeBranch deletes every row of a (renamed) branch, then the branch row.
func (c *Catalog) purgeBranch(conn *client.Conn, id int64) (int64, error) {
	if _, err := conn.Execute("COMMIT"); err != nil {
		return 0, err
	}
	var total int64
	for _, t := range c.allTables() {
		for {
			r, err := conn.Execute(fmt.Sprintf("DELETE FROM %s.%s WHERE %s = %d LIMIT 10000",
				QuoteIdent(c.DB), QuoteIdent(t.Name), QuoteIdent(ColBranch), id))
			if err == nil {
				_, err = conn.Execute("COMMIT")
			}
			if err != nil {
				return total, fmt.Errorf("deleting rows of branch %d from %s: %w", id, t.Name, err)
			}
			total += int64(r.AffectedRows)
			if r.AffectedRows < 10000 {
				break
			}
		}
	}
	for _, sql := range []string{
		fmt.Sprintf("DELETE FROM %s WHERE branch_id = %d", c.T(LocksTable), id),
		fmt.Sprintf("DELETE FROM %s WHERE id = %d AND name LIKE '%s%%'", c.T(BranchesTable), id, deletedPrefix),
		"COMMIT",
	} {
		if _, err := conn.Execute(sql); err != nil {
			return total, err
		}
	}
	return total, c.loadBranches(conn)
}

// ---------------------------------------------------------------------------
// Schema transformation

type colInfo struct {
	name, dataType, extra, columnType string
	generated                         bool
	def                               *string
	noDefault                         bool
	collation                         string
}

type indexInfo struct {
	name    string
	unique  bool
	kind    string
	columns []string // with optional (len) suffix, already quoted
	expr    bool
}

func describeColumns(conn *client.Conn, db, table string) ([]colInfo, error) {
	r, err := conn.Execute(`SELECT COLUMN_NAME, DATA_TYPE, EXTRA, COLUMN_TYPE, GENERATION_EXPRESSION, COLUMN_DEFAULT, COLLATION_NAME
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
		isNull, _ := r.IsNull(i, 5)
		if !isNull && !strings.Contains(strings.ToUpper(ci.extra), "DEFAULT_GENERATED") {
			d, _ := r.GetString(i, 5)
			ci.def = &d
		}
		ci.noDefault = isNull && !strings.Contains(strings.ToLower(ci.extra), "auto_increment")
		ci.collation, _ = r.GetString(i, 6)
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
	if len(pk) == 1 && pk[0] == HiddenPK {
		t.AutoInc = HiddenPK
	}
	types := map[string]colInfo{}
	for _, c := range cols {
		types[strings.ToLower(c.name)] = c
		if strings.EqualFold(c.name, ColSuperseded) {
			t.HasSuperseded = true
		}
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
		t.PKNoDefault = append(t.PKNoDefault, ci.noDefault)
		coll := ""
		if k == KeyString && ci.collation != "binary" {
			coll = ci.collation
		}
		t.PKCollation = append(t.PKCollation, coll)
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

type fkRow struct {
	name, child, col, parent, pcol, updRule, delRule, parentSchema string
}

// fkRows lists foreign-key columns where table is the child (asChild) or the parent.
func (c *Catalog) fkRows(conn *client.Conn, table string, asChild bool) ([]fkRow, error) {
	cond := "kcu.TABLE_SCHEMA = ? AND kcu.TABLE_NAME = ?"
	if !asChild {
		cond = "kcu.REFERENCED_TABLE_SCHEMA = ? AND kcu.REFERENCED_TABLE_NAME = ?"
	}
	r, err := conn.Execute(`SELECT kcu.CONSTRAINT_NAME, kcu.TABLE_NAME, kcu.COLUMN_NAME, kcu.REFERENCED_TABLE_NAME,
		kcu.REFERENCED_COLUMN_NAME, rc.UPDATE_RULE, rc.DELETE_RULE, kcu.REFERENCED_TABLE_SCHEMA
		FROM information_schema.KEY_COLUMN_USAGE kcu
		JOIN information_schema.REFERENTIAL_CONSTRAINTS rc
		  ON rc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME AND rc.TABLE_NAME = kcu.TABLE_NAME
		WHERE kcu.REFERENCED_TABLE_NAME IS NOT NULL AND `+cond+`
		ORDER BY kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION`, c.DB, table)
	if err != nil {
		return nil, err
	}
	var out []fkRow
	for i := 0; i < r.RowNumber(); i++ {
		var f fkRow
		f.name, _ = r.GetString(i, 0)
		f.child, _ = r.GetString(i, 1)
		f.col, _ = r.GetString(i, 2)
		f.parent, _ = r.GetString(i, 3)
		f.pcol, _ = r.GetString(i, 4)
		f.updRule, _ = r.GetString(i, 5)
		f.delRule, _ = r.GetString(i, 6)
		f.parentSchema, _ = r.GetString(i, 7)
		out = append(out, f)
	}
	return out, nil
}

// keyColumnSets lists the PRIMARY and UNIQUE column lists of a table.
func keyColumnSets(conn *client.Conn, db, table string) ([][]string, error) {
	ixs, err := describeIndexes(conn, db, table)
	if err != nil {
		return nil, err
	}
	var out [][]string
	for _, ix := range ixs {
		if ix.name == "PRIMARY" || ix.unique {
			var cols []string
			for _, c := range ix.columns {
				cols = append(cols, unquoteIdent(c))
			}
			out = append(out, cols)
		}
	}
	return out, nil
}

// ManageTables converts several tables at once. Tables linked by foreign keys
// must be branched together (or already be branched): their physical FK
// constraints are dropped and kept as logical ones, which the proxy enforces
// on the rows visible in each branch. Only RESTRICT / NO ACTION rules and
// references to a primary key or UNIQUE key are supported.
func (c *Catalog) ManageTables(conn *client.Conn, names []string) error {
	group := map[string]bool{}
	for _, n := range names {
		if c.Table(n) != nil {
			return mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("BranchMySQL: table '%s' is already managed", n))
		}
		group[n] = true
	}
	inScope := func(t string) bool { return group[t] || c.Table(t) != nil }
	childFKs := map[string][]*ForeignKey{}
	var drops []string
	var missing []string
	seenDrop := map[string]bool{}
	for _, n := range names {
		for _, asChild := range []bool{true, false} {
			rows, err := c.fkRows(conn, n, asChild)
			if err != nil {
				return err
			}
			byName := map[string]*ForeignKey{}
			var order []string
			for _, f := range rows {
				if f.parentSchema != c.DB {
					return unsupported(fmt.Sprintf("foreign key '%s' across databases", f.name))
				}
				// ON UPDATE rules never fire: updating a referenced column of a
				// branched table is refused.
				switch f.delRule {
				case "RESTRICT", "NO ACTION", "CASCADE", "SET NULL":
				default:
					return unsupported(fmt.Sprintf("foreign key '%s' with ON DELETE %s", f.name, f.delRule))
				}
				for _, t := range []string{f.child, f.parent} {
					if !inScope(t) && !contains(missing, t) {
						missing = append(missing, t)
					}
				}
				k := f.child + "." + f.name
				fk := byName[k]
				if fk == nil {
					rule, upd := f.delRule, f.updRule
					if rule == "NO ACTION" {
						rule = "RESTRICT"
					}
					if upd == "NO ACTION" {
						upd = "RESTRICT"
					}
					fk = &ForeignKey{Name: f.name, Parent: f.parent, OnDelete: rule, OnUpdate: upd}
					byName[k] = fk
					order = append(order, k)
				}
				fk.Cols = append(fk.Cols, f.col)
				fk.ParentCols = append(fk.ParentCols, f.pcol)
				if !seenDrop[k] {
					seenDrop[k] = true
					drops = append(drops, fmt.Sprintf("ALTER TABLE %s.%s DROP FOREIGN KEY %s", QuoteIdent(c.DB), QuoteIdent(f.child), QuoteIdent(f.name)))
				}
			}
			if asChild {
				for _, k := range order {
					childFKs[n] = append(childFKs[n], byName[k])
				}
			}
		}
	}
	if len(missing) > 0 {
		return unsupported(fmt.Sprintf("branching these tables alone: foreign keys link them to %s; branch them together (BRANCH MANAGE %s %s)",
			strings.Join(missing, ", "), strings.Join(names, " "), strings.Join(missing, " ")))
	}
	// References must target a primary or UNIQUE key of the parent.
	for _, n := range names {
		for _, fk := range childFKs[n] {
			sets, err := keyColumnSets(conn, c.DB, fk.Parent)
			if err != nil {
				return err
			}
			ok := false
			for _, set := range sets {
				if strings.EqualFold(strings.Join(set, ","), strings.Join(fk.ParentCols, ",")) {
					ok = true
				}
			}
			if pt := c.Table(fk.Parent); pt != nil {
				if strings.EqualFold(strings.Join(pt.PK, ","), strings.Join(fk.ParentCols, ",")) {
					ok = true
				}
				for _, u := range pt.Uniques {
					if strings.EqualFold(strings.Join(u.Cols, ","), strings.Join(fk.ParentCols, ",")) {
						ok = true
					}
				}
			}
			if !ok {
				return unsupported(fmt.Sprintf("foreign key '%s' that does not reference a primary or UNIQUE key", fk.Name))
			}
		}
	}
	for _, d := range drops {
		if _, err := conn.Execute(d); err != nil {
			return err
		}
	}
	for _, n := range names {
		if err := c.ManageTable(conn, n); err != nil {
			return err
		}
		if fks := childFKs[n]; len(fks) > 0 {
			if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET foreign_keys = ? WHERE name = ?", c.T(TablesTable)), encodeFKs(fks), n); err != nil {
				return err
			}
		}
	}
	return c.changed(conn)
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
	hidden := len(pk) == 0
	if hidden {
		// No primary key: like MySQL's generated invisible primary key, an
		// invisible AUTO_INCREMENT row id becomes the logical key. SELECT *
		// and INSERT without a column list don't see it.
		if autoInc != "" {
			return unsupported(fmt.Sprintf("a table without a PRIMARY KEY but with an AUTO_INCREMENT column ('%s')", autoInc))
		}
		pk = []string{HiddenPK}
		autoInc = HiddenPK
		colType[strings.ToLower(HiddenPK)] = colInfo{name: HiddenPK, dataType: "bigint", columnType: "bigint unsigned"}
		alters = append(alters, fmt.Sprintf("ADD COLUMN %s BIGINT UNSIGNED NOT NULL AUTO_INCREMENT INVISIBLE", QuoteIdent(HiddenPK)))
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
		fmt.Sprintf("ADD COLUMN %s BIGINT NOT NULL DEFAULT 0", QuoteIdent(ColSuperseded)))
	if !hidden {
		alters = append(alters, "DROP PRIMARY KEY")
	}
	alters = append(alters,
		// revision DESC: the newest version of a key comes first in index
		// order, which is what every visibility probe looks for.
		fmt.Sprintf("ADD PRIMARY KEY (%s, %s, %s DESC)", QuoteIdent(ColBranch), strings.Join(pkq, ", "), QuoteIdent(ColRevision)),
		fmt.Sprintf("ADD KEY `_bm_rev` (%s, %s)", QuoteIdent(ColBranch), QuoteIdent(ColRevision)),
	)
	if autoInc != "" {
		// InnoDB needs an index whose first column is the AUTO_INCREMENT column.
		alters = append(alters, fmt.Sprintf("ADD KEY `_bm_autoinc` (%s)", QuoteIdent(autoInc)))
	}
	idxDefs := map[string][]string{}
	for _, ix := range indexes {
		if ix.name == "PRIMARY" {
			continue
		}
		for _, col := range ix.columns {
			name, rest := col, ""
			if i := strings.LastIndex(col, "`("); i > 0 {
				name, rest = col[:i+1], col[i+1:]
			}
			idxDefs[ix.name] = append(idxDefs[ix.name], unquoteIdent(name)+rest)
		}
		cols := []string{QuoteIdent(ColBranch)}
		cols = append(cols, ix.columns...)
		var bare []string // index columns without prefix lengths
		for _, col := range ix.columns {
			if i := strings.LastIndex(col, "`("); i > 0 {
				col = col[:i+1]
			}
			bare = append(bare, col)
		}
		for _, p := range pkq {
			if !contains(bare, p) { // MySQL refuses a column twice, even as a prefix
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
	if _, err := conn.Execute(fmt.Sprintf("INSERT INTO %s (name, pk_columns, unique_keys, index_defs) VALUES (?, ?, ?, ?)", c.T(TablesTable)), name, strings.Join(pk, ","), encodeUniques(uniques), encodeIndexDefs(idxDefs)); err != nil {
		return err
	}
	return c.changed(conn)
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
	return c.changed(conn)
}

// AllBranches lists every branch.
func (c *Catalog) AllBranches() []*Branch {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []*Branch
	for _, b := range c.branches {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// SetConstraints stores a managed table's logical UNIQUE keys and foreign
// keys (after DDL) and reloads the catalog.
func (c *Catalog) SetConstraints(conn *client.Conn, table string, us []*UniqueKey, fks []*ForeignKey, idx map[string][]string) error {
	if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET unique_keys = ?, foreign_keys = ?, index_defs = ? WHERE name = ?", c.T(TablesTable)),
		encodeUniques(us), encodeFKs(fks), encodeIndexDefs(idx), table); err != nil {
		return err
	}
	return c.changed(conn)
}

// RenameTable follows a RENAME TABLE of a managed table, including the
// foreign keys of other tables that reference it.
func (c *Catalog) RenameTable(conn *client.Conn, old, newName string) error {
	if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET name = ? WHERE name = ?", c.T(TablesTable)), newName, old); err != nil {
		return err
	}
	c.mu.RLock()
	var updates [][2]string
	for name, t := range c.tables {
		changed := false
		var fks []*ForeignKey
		for _, f := range t.FKs {
			nf := *f
			if nf.Parent == old {
				nf.Parent, changed = newName, true
			}
			fks = append(fks, &nf)
		}
		if changed {
			if name == old {
				name = newName
			}
			updates = append(updates, [2]string{name, encodeFKs(fks)})
		}
	}
	c.mu.RUnlock()
	for _, u := range updates {
		if _, err := conn.Execute(fmt.Sprintf("UPDATE %s SET foreign_keys = ? WHERE name = ?", c.T(TablesTable)), u[1], u[0]); err != nil {
			return err
		}
	}
	return c.changed(conn)
}

// NewStatic builds a catalog from in-memory definitions (tests, tools).
func NewStatic(db string, tables ...*Table) *Catalog {
	c := &Catalog{DB: db, tables: map[string]*Table{}, views: map[string]*View{}, branches: map[int64]*Branch{}, byName: map[string]*Branch{}}
	for _, t := range tables {
		c.tables[t.Name] = t
	}
	return c
}
