// Integration tests: run the proxy in-process against a real MySQL 8.4 and
// talk to it only through a standard driver (go-sql-driver/mysql).
//
//	BM_TEST_BACKEND=root:root@tcp(127.0.0.1:13306)/ go test ./test/integration
package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/rewrite"
)

type env struct {
	t       *testing.T
	db      string
	addr    string
	backend *sql.DB // direct backend access (verification only)
	proxy   *proxy.Proxy
	cfg     *mysql.Config
}

func backendDSN(t testing.TB) *mysql.Config {
	dsn := os.Getenv("BM_TEST_BACKEND")
	if dsn == "" {
		t.Skip("BM_TEST_BACKEND not set")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// autoManage starts the proxies of newEnv with -auto-manage (as the MySQL
// suite runner does).
var autoManage bool

// newEnv creates a fresh database with the given schema/data, starts a proxy
// for it and manages the listed tables.
func newEnv(t testing.TB, name string, opts rewrite.Options, schema []string, managed ...string) *env {
	cfg := backendDSN(t)
	root, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	mustExec(t, root, "DROP DATABASE IF EXISTS "+name)
	mustExec(t, root, "CREATE DATABASE "+name)
	cfg.DBName = name
	be, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := t.(*testing.T); ok {
		c.Cleanup(func() { be.Close() })
	}
	for _, s := range schema {
		mustExec(t, be, s)
	}
	p, err := proxy.New(proxy.Config{
		BackendAddr: cfg.Addr, BackendUser: cfg.User, BackendPassword: cfg.Passwd, BackendDB: name,
		Users: traceUsers(), Rewrite: opts, Verbose: os.Getenv("BM_VERBOSE") != "",
		AutoManage: autoManage,
		TraceRoles: traceRoles,
	})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go p.Serve(ln)
	if c, ok := t.(*testing.T); ok {
		c.Cleanup(func() { ln.Close() })
	}
	e := &env{db: name, addr: ln.Addr().String(), backend: be, proxy: p, cfg: cfg}
	if c, ok := t.(*testing.T); ok {
		e.t = c
	}
	adm := e.open(t, "")
	defer adm.Close()
	for _, m := range managed {
		mustExec(t, adm, "BRANCH MANAGE "+m)
	}
	return e
}

// traceRoles configures trace roles for proxies created by newEnv (set by
// trace tests; users other than "app" get the password "secret" too).
var traceRoles map[string]string

func defaultOpts() rewrite.Options {
	return rewrite.Options{Strategy: rewrite.Latest, PointLookups: true}
}

// open returns a pool of proxy connections on the given branch.
func (e *env) open(t testing.TB, branch string) *sql.DB {
	user := "app"
	if branch != "" {
		user += "+" + branch
	}
	db, err := sql.Open("mysql", fmt.Sprintf("%s:secret@tcp(%s)/%s?timeout=5s", user, e.addr, e.db))
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// conn returns a single pinned proxy connection.
func (e *env) conn(t testing.TB, branch string) *sql.Conn {
	db := e.open(t, branch)
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if tt, ok := t.(*testing.T); ok {
		tt.Cleanup(func() { c.Close(); db.Close() })
	}
	return c
}

type execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func mustExec(t testing.TB, db execer, q string, args ...any) sql.Result {
	t.Helper()
	r, err := db.ExecContext(context.Background(), q, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
	return r
}

// rows returns all rows as strings ("NULL" for NULL), one string per row with
// columns joined by "|".
func rows(t testing.TB, db execer, q string, args ...any) []string {
	t.Helper()
	out, err := tryRows(db, q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	return out
}

func tryRows(db execer, q string, args ...any) ([]string, error) {
	rs, err := db.QueryContext(context.Background(), q, args...)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	cols, _ := rs.Columns()
	var out []string
	for rs.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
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
	return out, rs.Err()
}

func columns(t testing.TB, db execer, q string) []string {
	t.Helper()
	rs, err := db.QueryContext(context.Background(), q)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer rs.Close()
	c, _ := rs.Columns()
	return c
}

func expect(t testing.TB, got []string, want ...string) {
	t.Helper()
	if len(want) == 0 {
		want = nil
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q\nwant %q", got, want)
	}
}

func expectSet(t testing.TB, got []string, want ...string) {
	t.Helper()
	sort.Strings(got)
	sort.Strings(want)
	expect(t, got, want...)
}

func expectErr(t testing.TB, err error, code uint16) {
	t.Helper()
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		t.Fatalf("expected MySQL error %d, got %v", code, err)
	}
	if me.Number != code {
		t.Fatalf("expected MySQL error %d, got %d: %s", code, me.Number, me.Message)
	}
}

func scalar(t testing.TB, db execer, q string, args ...any) string {
	t.Helper()
	r := rows(t, db, q, args...)
	if len(r) != 1 {
		t.Fatalf("query %q: expected one row, got %q", q, r)
	}
	return r[0]
}

// waitDone reports whether ch is closed within d.
func waitDone(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

func traceUsers() map[string]string {
	u := map[string]string{"app": "secret"}
	for name := range traceRoles {
		u[name] = "secret"
	}
	return u
}

// openAs opens a pool for another proxy user.
func (e *env) openAs(t testing.TB, user, branch string) *sql.DB {
	if branch != "" {
		user += "+" + branch
	}
	db, err := sql.Open("mysql", fmt.Sprintf("%s:secret@tcp(%s)/%s?timeout=5s", user, e.addr, e.db))
	if err != nil {
		t.Fatal(err)
	}
	if tt, ok := t.(*testing.T); ok {
		tt.Cleanup(func() { db.Close() })
	}
	return db
}
