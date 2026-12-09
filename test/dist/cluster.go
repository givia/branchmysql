// Package disttest validates distributed traces (docs/DIST_PROTOCOL.md):
// scenario, failure and concurrency tests against a cluster of three
// independent MySQL servers with one in-process BranchMySQL proxy each and
// an in-process coordinator on a fourth server, and differential testing
// against an independent oracle on a fifth.
//
// Servers come from BM_DIST_BACKENDS ("a=host:port,b=…,c=…"), BM_DIST_COORD
// and BM_DIST_ORACLE (host:port), defaulting to dist/docker-compose.yml's
// ports. User root, password root.
package disttest

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/internal/dtrace"
	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/rewrite"
)

// DBs are the cluster's databases, one per MySQL server, one per service.
var DBs = []string{"a", "b", "c"}

// Tables of each database (one service each). Every table is branched.
var Tables = map[string][]string{
	"a": {`CREATE TABLE hotels (hotel_id INT PRIMARY KEY, name VARCHAR(20) NOT NULL, stars INT NOT NULL)`},
	"b": {`CREATE TABLE prices (hotel_id INT PRIMARY KEY, amount INT NOT NULL, currency CHAR(3) NOT NULL DEFAULT 'EUR')`},
	"c": {`CREATE TABLE rooms (room_id INT PRIMARY KEY, hotel_id INT NOT NULL, number INT NOT NULL, booked INT NOT NULL DEFAULT 0, UNIQUE KEY hotel_number (hotel_id, number))`},
}

// TableOf maps each table to its database.
var TableOf = map[string]string{"hotels": "a", "prices": "b", "rooms": "c"}

// Seed is the initial data of shared integration.
var Seed = map[string][]string{
	"a": {`INSERT INTO hotels VALUES (1, 'Alpha', 3), (2, 'Beta', 4), (3, 'Gamma', 5)`},
	"b": {`INSERT INTO prices (hotel_id, amount) VALUES (1, 100), (2, 150), (3, 200)`},
	"c": {`INSERT INTO rooms (room_id, hotel_id, number) VALUES (10, 1, 101), (11, 1, 102), (20, 2, 201), (30, 3, 301)`},
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// Backends returns the participant servers (db -> host:port).
func Backends() map[string]string {
	out := map[string]string{"a": "127.0.0.1:13411", "b": "127.0.0.1:13412", "c": "127.0.0.1:13413"}
	if v := os.Getenv("BM_DIST_BACKENDS"); v != "" {
		for _, kv := range strings.Split(v, ",") {
			k, a, _ := strings.Cut(kv, "=")
			out[k] = a
		}
	}
	return out
}

// CoordAddr and OracleAddr are the coordinator store and oracle servers.
func CoordAddr() string  { return env("BM_DIST_COORD", "127.0.0.1:13414") }
func OracleAddr() string { return env("BM_DIST_ORACLE", "127.0.0.1:13415") }

const user, pass = "root", "root"

// Cluster is a running distributed BranchMySQL deployment.
type Cluster struct {
	Name    string // database name on every server (unique per cluster)
	Net     *dtrace.Network
	Coord   *dtrace.Coordinator
	Proxies map[string]*proxy.Proxy
	addrs   map[string]string // proxy listen addresses
	lns     map[string]net.Listener
	mu      sync.Mutex
	pools   map[string]*sql.DB
	Verbose bool
	// Opts tunes the setup (before Start).
	LockWait     int
	ResolveEvery time.Duration
}

// NewCluster creates the databases on every server, loads the schema and
// seed, starts one proxy per database and the coordinator, and branches the
// tables. name must be unique among clusters running at the same time.
func NewCluster(name string) (*Cluster, error) {
	// DIST_PREFIX separates concurrent runs (e.g. mutation testing in a
	// copy of the tree) on the same servers.
	if pf := os.Getenv("DIST_PREFIX"); pf != "" {
		name = pf + name
	}
	c := &Cluster{Name: name, Net: dtrace.NewNetwork(1), Proxies: map[string]*proxy.Proxy{}, addrs: map[string]string{},
		lns: map[string]net.Listener{}, pools: map[string]*sql.DB{}, LockWait: 5, ResolveEvery: -1}
	return c, c.start(true)
}

func rawDB(addr, db string) (*sql.DB, error) {
	return sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s?multiStatements=true", user, pass, addr, db))
}

func (c *Cluster) start(fresh bool) error {
	if fresh {
		for _, db := range DBs {
			r, err := rawDB(Backends()[db], "")
			if err != nil {
				return err
			}
			stmts := []string{"DROP DATABASE IF EXISTS " + c.Name, "CREATE DATABASE " + c.Name, "USE " + c.Name}
			stmts = append(stmts, Tables[db]...)
			stmts = append(stmts, Seed[db]...)
			for _, s := range stmts {
				if _, err := r.Exec(s); err != nil {
					r.Close()
					return fmt.Errorf("%s: %s: %w", db, s, err)
				}
			}
			r.Close()
		}
		r, err := rawDB(CoordAddr(), "")
		if err != nil {
			return err
		}
		_, err = r.Exec("DROP DATABASE IF EXISTS " + c.Name + "_coord")
		r.Close()
		if err != nil {
			return err
		}
	}
	if err := c.StartCoordinator(); err != nil {
		return err
	}
	for _, db := range DBs {
		if err := c.StartProxy(db); err != nil {
			return err
		}
	}
	if fresh {
		for _, db := range DBs {
			var names []string
			for t, d := range TableOf {
				if d == db {
					names = append(names, t)
				}
			}
			sort.Strings(names)
			if _, err := c.Pool(db, "app", "").Exec("BRANCH MANAGE " + strings.Join(names, " ")); err != nil {
				return fmt.Errorf("%s: manage: %w", db, err)
			}
		}
	}
	return nil
}

// StartCoordinator starts (or restarts: a new process on the same store)
// the coordinator and connects it to the participants.
func (c *Cluster) StartCoordinator() error {
	co, err := dtrace.NewCoordinator(CoordAddr(), user, pass, c.Name+"_coord")
	if err != nil {
		return err
	}
	co.LockWait = c.LockWait
	co.CallTimeout = 20 * time.Second
	c.mu.Lock()
	old := c.Coord
	c.Coord = co
	c.mu.Unlock()
	for db, p := range c.Proxies {
		co.SetParticipant(db, &dtrace.FaultyPart{Net: c.Net, From: "coord", To: db, P: p.Participant()})
	}
	if old != nil {
		old.Close()
	}
	return nil
}

// coordAPI lets proxies always reach the current coordinator process.
type coordAPI struct{ c *Cluster }

func (a coordAPI) cur() *dtrace.Coordinator {
	a.c.mu.Lock()
	defer a.c.mu.Unlock()
	return a.c.Coord
}
func (a coordAPI) Enlist(ctx context.Context, gid, token, db string) (*dtrace.EnlistInfo, error) {
	return a.cur().Enlist(ctx, gid, token, db)
}
func (a coordAPI) Decision(ctx context.Context, gid string) (*dtrace.Decision, error) {
	return a.cur().Decision(ctx, gid)
}
func (a coordAPI) Snapshot(ctx context.Context) (*dtrace.Snapshot, error) {
	return a.cur().Snapshot(ctx)
}
func (a coordAPI) RequestAbort(ctx context.Context, gid, reason string) (*dtrace.Decision, error) {
	return a.cur().RequestAbort(ctx, gid, reason)
}

// StartProxy starts (or restarts, as a new process) the proxy of db.
func (c *Cluster) StartProxy(db string) error {
	px, err := proxy.New(proxy.Config{
		BackendAddr: Backends()[db], BackendUser: user, BackendPassword: pass, BackendDB: c.Name,
		Users:      map[string]string{"app": "secret", "svc": "secret"},
		TraceRoles: map[string]string{"svc": proxy.RoleAware},
		Rewrite:    rewrite.Options{Strategy: rewrite.Latest, PointLookups: true},
		Verbose:    c.Verbose, TraceLockWait: c.LockWait, TLSOff: true,
		Dist: &proxy.DistConfig{Name: db, Coord: &dtrace.FaultyCoord{Net: c.Net, From: db, C: coordAPI{c}}, ResolveEvery: c.ResolveEvery},
	})
	if err != nil {
		return err
	}
	px.Participant().LockWait = c.LockWait
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	go px.Serve(ln)
	c.mu.Lock()
	if old := c.lns[db]; old != nil {
		old.Close()
	}
	if old := c.Proxies[db]; old != nil {
		old.Participant().Close()
	}
	c.Proxies[db], c.lns[db], c.addrs[db] = px, ln, ln.Addr().String()
	for k, p := range c.pools {
		if strings.HasPrefix(k, db+"/") {
			p.Close()
			delete(c.pools, k)
		}
	}
	co := c.Coord
	c.mu.Unlock()
	if co != nil {
		co.SetParticipant(db, &dtrace.FaultyPart{Net: c.Net, From: "coord", To: db, P: px.Participant()})
	}
	return nil
}

// Pool returns a connection pool to db's proxy as user (app or svc) on
// branch (empty: the default branch).
func (c *Cluster) Pool(db, usr, branch string) *sql.DB {
	key := db + "/" + usr + "/" + branch
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.pools[key]; p != nil {
		return p
	}
	name := usr
	if branch != "" {
		name += "+" + branch
	}
	cfg := gomysql.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr, cfg.DBName = name, "secret", "tcp", c.addrs[db], c.Name
	cfg.Timeout, cfg.ReadTimeout = 10*time.Second, 60*time.Second
	cfg.InterpolateParams = true
	conn, err := gomysql.NewConnector(cfg)
	if err != nil {
		panic(err)
	}
	p := sql.OpenDB(conn)
	p.SetMaxIdleConns(8)
	c.pools[key] = p
	return p
}

// ClosePools closes the cached pools bound to branch (so that the branch
// can be deleted).
func (c *Cluster) ClosePools(branch string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, p := range c.pools {
		if strings.HasSuffix(k, "/"+branch) && branch != "" {
			p.Close()
			delete(c.pools, k)
		}
	}
}

// Close stops the proxies and closes connections (databases are kept for
// inspection).
func (c *Cluster) Close() {
	c.Net.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.pools {
		p.Close()
	}
	for _, ln := range c.lns {
		ln.Close()
	}
	for _, p := range c.Proxies {
		p.Participant().Close()
	}
	if c.Coord != nil {
		c.Coord.Close()
	}
}

// CreateBranch creates a branch on every database through the coordinator.
func (c *Cluster) CreateBranch(name, parent string) error {
	return c.Coord.CreateBranch(context.Background(), name, parent)
}

// Trace is a trace handle on the client side (what a gateway holds).
type Trace struct {
	GID, Token string
	S0         int64
}

// Begin creates a trace on target.
func (c *Cluster) Begin(target string) (*Trace, error) {
	cr, err := c.Coord.Create(context.Background(), target, "", 5*time.Minute)
	if err != nil {
		return nil, err
	}
	return &Trace{GID: cr.GID, Token: cr.Token, S0: cr.S0}, nil
}

var spanSeq int64
var spanMu sync.Mutex

// Ctx is the sqlcommenter prefix carrying the trace context.
func (t *Trace) Ctx() string {
	spanMu.Lock()
	spanSeq++
	s := spanSeq
	spanMu.Unlock()
	return fmt.Sprintf("/*traceparent='00-%s-%016x-01',tracestate='bm%%3D%s'*/ ", t.GID, s|1<<40, t.Token)
}

// Finalize finalizes a trace and returns its decision.
func (c *Cluster) Finalize(t *Trace) (*dtrace.Decision, error) {
	return c.Coord.Finalize(context.Background(), t.GID)
}

// Snapshot returns the current global snapshot.
func (c *Cluster) Snapshot() int64 {
	s, err := c.Coord.Snapshot(context.Background())
	if err != nil {
		panic(err)
	}
	return s.S
}

// Recover runs coordinator recovery and every participant's resolver.
func (c *Cluster) Recover() error {
	if _, err := c.Coord.Recover(context.Background(), 0); err != nil {
		return err
	}
	for _, db := range DBs {
		if _, err := c.Proxies[db].Participant().ResolveAll(context.Background()); err != nil {
			return fmt.Errorf("%s: %w", db, err)
		}
	}
	return nil
}

// Dump reads a table's logical content on a branch (ordinary latest read)
// through its proxy, sorted, one string per row.
func (c *Cluster) Dump(table, branch string) ([]string, error) {
	return dumpOn(c.Pool(TableOf[table], "app", branch), table)
}

func dumpOn(q interface {
	Query(string, ...any) (*sql.Rows, error)
}, table string) ([]string, error) {
	rows, err := q.Query("SELECT * FROM " + table + " ORDER BY 1")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAll(rows)
}

func scanAll(rows *sql.Rows) ([]string, error) {
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		var parts []string
		for _, v := range vals {
			if v.Valid {
				parts = append(parts, v.String)
			} else {
				parts = append(parts, "NULL")
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out, rows.Err()
}

// SnapshotDump reads every table of branch at global snapshot s, one pinned
// connection per database: what an observer sees.
func (c *Cluster) SnapshotDump(branch string, s int64) (map[string][]string, error) {
	out := map[string][]string{}
	for _, table := range []string{"hotels", "prices", "rooms"} {
		db := TableOf[table]
		conn, err := c.Pool(db, "app", branch).Conn(context.Background())
		if err != nil {
			return nil, err
		}
		if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("BRANCH SNAPSHOT %d", s)); err != nil {
			conn.Close()
			return nil, err
		}
		rows, err := dumpOn(connQ{conn}, table)
		_, _ = conn.ExecContext(context.Background(), "BRANCH SNAPSHOT LATEST")
		conn.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", table, err)
		}
		out[table] = rows
	}
	return out, nil
}

type connQ struct{ c *sql.Conn }

func (q connQ) Query(s string, a ...any) (*sql.Rows, error) {
	return q.c.QueryContext(context.Background(), s, a...)
}

// reportPath resolves a relative DIST_REPORT path against the repository
// root (go test runs in the package directory).
func reportPath(p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join("..", "..", p)
}
