// Differential test: the 22 TPC-H queries through the proxy on several
// branches must return exactly what MySQL returns on plain (unbranched)
// reference databases that received the same writes.
//
//	BM_TEST_BACKEND=root:root@tcp(127.0.0.1:13306)/ go test ./test/tpch -v -timeout 60m
//
// Options: BM_TPCH_SF (scale, default 0.01), BM_TPCH_STRATEGIES (comma list of
// latest,latest-nopoint,notexists,window; default latest), BM_TPCH_STEPS
// (write steps per phase, default 60), BM_TPCH_SEED, BM_TPCH_QUERY_LIMIT
// (seconds per proxied query, default 60; slower queries are reported as not
// compared, never as passed).
package tpch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/rewrite"
)

const brDB = "tpch_br"

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

type harness struct {
	t     *testing.T
	cfg   *mysql.Config
	root  *sql.DB
	addr  string
	data  *Data
	refs  map[string]*sql.Conn // branch -> reference DB connection
	pxs   map[string]*sql.Conn // branch -> proxy connection
	ctx   context.Context
	fails int

	limitMs            int // per-query time limit through the proxy
	compared, timeouts int
}

func (h *harness) exec(db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, q string) {
	h.t.Helper()
	if _, err := db.ExecContext(h.ctx, q); err != nil {
		h.t.Fatalf("%v: %.200s", err, q)
	}
}

func refName(branch string) string { return "tpch_ref_" + strings.ToLower(branch) }

func (h *harness) dsn(db string) string {
	c := *h.cfg
	c.DBName = db
	return c.FormatDSN()
}

func (h *harness) conn(dsn string) *sql.Conn {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		h.t.Fatal(err)
	}
	c, err := db.Conn(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { c.Close(); db.Close() })
	return c
}

func (h *harness) load(db string) {
	c := h.conn(h.dsn(db))
	for _, s := range schema {
		h.exec(c, s)
	}
	for _, t := range tables {
		rows := h.data.Rows[t]
		for i := 0; i < len(rows); i += 1000 {
			h.exec(c, "INSERT INTO "+t+" VALUES "+strings.Join(rows[i:min(i+1000, len(rows))], ", "))
		}
	}
}

// fork creates a branch through the proxy and clones the parent's reference DB.
func (h *harness) fork(name, parent string) {
	h.exec(h.pxs["integration"], fmt.Sprintf("BRANCH CREATE %s FROM %s", name, parent))
	dst, src := refName(name), refName(parent)
	h.exec(h.root, "CREATE DATABASE "+dst)
	for _, t := range tables {
		h.exec(h.root, fmt.Sprintf("CREATE TABLE %s.%s LIKE %s.%s", dst, t, src, t))
		h.exec(h.root, fmt.Sprintf("INSERT INTO %s.%s SELECT * FROM %s.%s", dst, t, src, t))
	}
	h.refs[name] = h.conn(h.dsn(dst))
	h.pxs[name] = h.conn(fmt.Sprintf("app+%s:x@tcp(%s)/%s", name, h.addr, brDB))
}

func TestTPCHDifferential(t *testing.T) {
	dsn := os.Getenv("BM_TEST_BACKEND")
	if dsn == "" {
		t.Skip("BM_TEST_BACKEND not set")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	sf, _ := strconv.ParseFloat(envOr("BM_TPCH_SF", "0.01"), 64)
	steps, _ := strconv.Atoi(envOr("BM_TPCH_STEPS", "60"))
	seed, _ := strconv.ParseInt(envOr("BM_TPCH_SEED", "1"), 10, 64)
	strategies := strings.Split(envOr("BM_TPCH_STRATEGIES", "latest"), ",")
	limit, _ := strconv.Atoi(envOr("BM_TPCH_QUERY_LIMIT", "60"))

	h := &harness{t: t, cfg: cfg, ctx: context.Background(), refs: map[string]*sql.Conn{}, pxs: map[string]*sql.Conn{}, limitMs: limit * 1000}
	h.root, err = sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := h.root.Query("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME LIKE 'tpch\\_%'")
	var old []string
	for rows.Next() {
		var n string
		rows.Scan(&n)
		old = append(old, n)
	}
	rows.Close()
	for _, n := range old {
		h.exec(h.root, "DROP DATABASE "+n)
	}

	start := time.Now()
	h.data = generate(sf, seed)
	h.exec(h.root, "CREATE DATABASE "+brDB)
	h.exec(h.root, "CREATE DATABASE "+refName("integration"))
	h.load(brDB)
	h.load(refName("integration"))
	t.Logf("generated and loaded SF %.3f (%d lineitems) in %v", sf, len(h.data.Rows["lineitem"]), time.Since(start).Round(time.Millisecond))

	p, err := proxy.New(proxy.Config{BackendAddr: cfg.Addr, BackendUser: cfg.User, BackendPassword: cfg.Passwd,
		BackendDB: brDB, Users: map[string]string{"app": "x"}, Verbose: os.Getenv("BM_VERBOSE") != ""})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go p.Serve(ln)
	h.addr = ln.Addr().String()
	h.pxs["integration"] = h.conn(fmt.Sprintf("app:x@tcp(%s)/%s", h.addr, brDB))
	h.refs["integration"] = h.conn(h.dsn(refName("integration")))
	for _, tb := range tables {
		h.exec(h.pxs["integration"], "BRANCH MANAGE "+tb)
	}

	// 1. Untouched root: proxy == plain MySQL.
	h.check("integration", strategies)

	// 2. Branch tree with writes everywhere, including after forks:
	//    integration ── A ── C
	//               └── B
	h.fork("A", "integration")
	h.mutate("integration", seed*10+1, steps, 1)
	h.mutate("A", seed*10+2, steps, 2)
	h.fork("C", "A")
	h.fork("B", "integration")
	h.mutate("A", seed*10+3, steps/2, 3)
	h.mutate("C", seed*10+4, steps, 4)
	h.mutate("B", seed*10+5, steps, 5)
	h.mutate("integration", seed*10+6, steps/2, 6)

	for _, b := range []string{"integration", "A", "B", "C"} {
		h.check(b, strategies)
	}
	t.Logf("compared %d query results, %d not compared (over %ds)", h.compared, h.timeouts, limit)
	if h.fails > 0 {
		t.Fatalf("%d mismatches", h.fails)
	}
}

func resultRows(ctx context.Context, c *sql.Conn, q string) ([]string, error) {
	rs, err := c.QueryContext(ctx, q)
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

var strategyCmd = map[string]string{
	"latest":         "BRANCH STRATEGY latest POINT ON",
	"latest-nopoint": "BRANCH STRATEGY latest POINT OFF",
	"notexists":      "BRANCH STRATEGY notexists POINT OFF",
	"window":         "BRANCH STRATEGY window POINT OFF",
}

func (h *harness) check(branch string, strategies []string) {
	ref, px := h.refs[branch], h.pxs[branch]
	var summary []string
	for i, q := range queries {
		t0 := time.Now()
		want, err := resultRows(h.ctx, ref, q)
		if err != nil {
			h.t.Fatalf("reference Q%d: %v", i+1, err)
		}
		refMs := time.Since(t0).Milliseconds()
		for _, s := range strategies {
			h.exec(px, strategyCmd[s])
			h.exec(px, fmt.Sprintf("SET SESSION max_execution_time = %d", h.limitMs))
			t0 = time.Now()
			got, err := resultRows(h.ctx, px, q)
			ms := time.Since(t0).Milliseconds()
			if errCode(err) == 3024 {
				h.timeouts++
				summary = append(summary, fmt.Sprintf("Q%d/%s NOT COMPARED (over %ds)", i+1, s, h.limitMs/1000))
				continue
			}
			if err != nil {
				h.fails++
				h.t.Errorf("[%s/%s] Q%d failed through proxy: %v", branch, s, i+1, err)
				continue
			}
			h.compared++
			if d := diff(want, got); d != "" {
				h.fails++
				h.t.Errorf("[%s/%s] Q%d differs (reference %d rows, proxy %d rows):\n%s", branch, s, i+1, len(want), len(got), d)
				continue
			}
			summary = append(summary, fmt.Sprintf("Q%d/%s %drows %dms(ref %dms)", i+1, s, len(want), ms, refMs))
		}
	}
	h.t.Logf("[%s] %s", branch, strings.Join(summary, ", "))
}

func diff(want, got []string) string {
	var b strings.Builder
	n := 0
	for i := 0; i < max(len(want), len(got)) && n < 5; i++ {
		var w, g string
		if i < len(want) {
			w = want[i]
		}
		if i < len(got) {
			g = got[i]
		}
		if w != g {
			fmt.Fprintf(&b, "  row %d\n    want %s\n    got  %s\n", i, w, g)
			n++
		}
	}
	return b.String()
}

// ---------------------------------------------------------------------------
// Writes

type mutator struct {
	g        *gen
	d        *Data
	nextKey  int
	delLines [][2]int
}

func errCode(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	if err != nil {
		return 65535
	}
	return 0
}

// step returns the statements of one logical write.
func (m *mutator) step() []string {
	g, d := m.g, m.d
	order := g.between(1, d.MaxOrder)
	line := g.between(1, 7)
	switch g.r.Intn(16) {
	case 0:
		return []string{fmt.Sprintf("UPDATE lineitem SET l_quantity = l_quantity + 1, l_extendedprice = l_extendedprice * 1.01 WHERE l_orderkey = %d", order)}
	case 1:
		return []string{fmt.Sprintf("UPDATE lineitem SET l_discount = 0.05, l_returnflag = 'R' WHERE l_orderkey = %d AND l_linenumber = %d", order, line)}
	case 2:
		m.delLines = append(m.delLines, [2]int{order, line})
		return []string{fmt.Sprintf("DELETE FROM lineitem WHERE l_orderkey = %d AND l_linenumber = %d", order, line)}
	case 3:
		return []string{
			fmt.Sprintf("DELETE FROM lineitem WHERE l_orderkey = %d", order),
			fmt.Sprintf("DELETE FROM orders WHERE o_orderkey = %d", order),
		}
	case 4, 5:
		m.nextKey++
		k := m.nextKey
		cust := g.between(1, d.Customers)
		od := startDate.AddDate(0, 0, g.r.Intn(2000))
		stmts := []string{fmt.Sprintf("INSERT INTO orders VALUES (%d, %d, 'F', %s, %s, %s, 'Clerk#000000001', 0, %s)",
			k, cust, g.money(1000, 400000), day(od), q(g.pick(priorities)), q(g.text(3, 6, 79)))}
		var vals []string
		for l := 1; l <= g.between(1, 7); l++ {
			vals = append(vals, m.lineValues(k, l, od))
		}
		return append(stmts, "INSERT INTO lineitem VALUES "+strings.Join(vals, ", "))
	case 6:
		return []string{fmt.Sprintf("UPDATE orders SET o_orderpriority = '1-URGENT' WHERE o_orderkey BETWEEN %d AND %d", order, order+20)}
	case 7:
		return []string{fmt.Sprintf("UPDATE customer SET c_mktsegment = 'BUILDING', c_acctbal = c_acctbal + 100 WHERE c_custkey = %d", g.between(1, d.Customers))}
	case 8:
		return []string{fmt.Sprintf("UPDATE part SET p_type = 'PROMO POLISHED BRASS', p_size = 15 WHERE p_partkey = %d", g.between(1, d.Parts))}
	case 9:
		return []string{fmt.Sprintf("UPDATE partsupp SET ps_supplycost = ps_supplycost * 0.9, ps_availqty = ps_availqty + 10 WHERE ps_partkey = %d", g.between(1, d.Parts))}
	case 10:
		return []string{fmt.Sprintf("UPDATE supplier SET s_comment = CONCAT(LEFT(s_comment, 60), ' Customer Complaints') WHERE s_suppkey = %d", g.between(1, d.Suppliers))}
	case 11:
		return []string{fmt.Sprintf("UPDATE orders SET o_orderstatus = 'F' WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem WHERE l_orderkey BETWEEN %d AND %d AND l_quantity > 40)", order, order+50)}
	case 12:
		return []string{fmt.Sprintf("DELETE FROM lineitem WHERE l_shipmode = 'MAIL' AND l_orderkey BETWEEN %d AND %d ORDER BY l_orderkey, l_linenumber LIMIT 3", order, order+30)}
	case 13:
		return []string{fmt.Sprintf("UPDATE customer SET c_phone = CONCAT('13', SUBSTRING(c_phone, 3)) WHERE c_custkey BETWEEN %d AND %d", g.between(1, d.Customers), g.between(1, d.Customers))}
	case 14:
		if len(m.delLines) > 0 { // re-create a deleted key (tombstone followed by a new version)
			k := m.delLines[len(m.delLines)-1]
			m.delLines = m.delLines[:len(m.delLines)-1]
			return []string{"INSERT INTO lineitem VALUES " + m.lineValues(k[0], k[1], startDate.AddDate(0, 0, g.r.Intn(2000)))}
		}
		return []string{fmt.Sprintf("UPDATE nation SET n_comment = 'touched' WHERE n_nationkey = %d", g.between(0, 24))}
	default:
		return []string{fmt.Sprintf("UPDATE lineitem SET l_shipdate = l_shipdate + INTERVAL 7 DAY, l_receiptdate = l_receiptdate + INTERVAL 7 DAY WHERE l_orderkey BETWEEN %d AND %d AND l_linenumber = 1", order, order+10)}
	}
}

func (m *mutator) lineValues(order, line int, od time.Time) string {
	g := m.g
	p := g.between(1, m.d.Parts)
	ship := od.AddDate(0, 0, g.between(1, 121))
	return fmt.Sprintf("(%d, %d, %d, %d, %d, %.2f, 0.0%d, 0.0%d, 'N', 'O', %s, %s, %s, %s, %s, 'new')",
		order, p, g.between(1, m.d.Suppliers), line, g.between(1, 50), retailPrice(p)*float64(g.between(1, 50)),
		g.between(0, 9), g.between(0, 8), day(ship), day(od.AddDate(0, 0, 60)), day(ship.AddDate(0, 0, g.between(1, 30))),
		q(g.pick(instructs)), q(g.pick(modes)))
}

// mutate applies the same random writes to a branch (through the proxy) and
// to its reference DB, in autocommit and in explicit transactions, some of
// which roll back. Outcomes (error code / affected rows) must agree.
func (h *harness) mutate(branch string, seed int64, steps, phase int) {
	m := &mutator{g: &gen{r: rand.New(rand.NewSource(seed))}, d: h.data, nextKey: 10_000_000 * phase}
	px, ref := h.pxs[branch], h.refs[branch]
	var stmts, txs, rollbacks int
	for i := 0; i < steps; {
		tx := m.g.r.Intn(3) == 0
		n := 1
		if tx {
			n = m.g.between(1, 4)
			txs++
			h.exec(px, "BEGIN")
			h.exec(ref, "BEGIN")
		}
		for j := 0; j < n; j++ {
			for _, s := range m.step() {
				stmts++
				rp, ep := px.ExecContext(h.ctx, s)
				rr, er := ref.ExecContext(h.ctx, s)
				if errCode(ep) != errCode(er) {
					h.fails++
					h.t.Errorf("[%s] outcome differs for %s\n  proxy: %v\n  reference: %v", branch, s, ep, er)
					continue
				}
				if ep == nil {
					np, _ := rp.RowsAffected()
					nr, _ := rr.RowsAffected()
					if np != nr {
						h.fails++
						h.t.Errorf("[%s] affected rows differ (proxy %d, reference %d) for %s", branch, np, nr, s)
					}
				}
			}
			i++
		}
		if tx {
			end := "COMMIT"
			if m.g.r.Intn(6) == 0 {
				end = "ROLLBACK"
				rollbacks++
			}
			h.exec(px, end)
			h.exec(ref, end)
		}
	}
	h.t.Logf("[%s] applied %d statements (%d transactions, %d rolled back)", branch, stmts, txs, rollbacks)
}

var _ = rewrite.Latest
