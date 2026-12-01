// Command bench measures read cost through the proxy while independently
// varying total database size, history length, branch depth and number of
// modified records.
//
// Data is generated directly in the physical tables (bypassing the proxy, for
// speed) in exactly the layout the proxy writes: root rows at revision 0, each
// branch's history as revisions 1..n, head_revision set accordingly, children
// forked at the parent's head through the proxy.
//
//	go run ./bench -backend 'root:root@tcp(127.0.0.1:13306)/'
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/rewrite"
)

type scenario struct {
	Name     string
	Rows     int // root rows
	Depth    int // branches below the root; queries run in the deepest one
	History  int // updates of the hot key per layer (root and every branch)
	Modified int // distinct records modified once per layer
}

type query struct{ name, sql string }

var queries = []query{
	{"pk-hot", "SELECT * FROM customer WHERE id = 42"},
	{"pk-cold", "SELECT * FROM customer WHERE id = 777"},
	{"selective-idx", "SELECT * FROM customer WHERE city = 'rare'"},
	{"count-all", "SELECT COUNT(*) FROM customer"},
}

var strategies = []struct {
	name, cmd string
}{
	{"latest+point", "BRANCH STRATEGY latest POINT ON"},
	{"latest", "BRANCH STRATEGY latest POINT OFF"},
	{"notexists", "BRANCH STRATEGY notexists POINT OFF"},
	{"window", "BRANCH STRATEGY window POINT OFF"},
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	backend := flag.String("backend", os.Getenv("BM_TEST_BACKEND"), "backend DSN (root)")
	only := flag.String("only", "", "run scenarios whose name contains this")
	from := flag.String("from", "", "skip scenarios before this one")
	timeout := flag.Int("timeout", 30, "per-query time limit in seconds (MAX_EXECUTION_TIME)")
	out := flag.String("out", "", "also write the markdown table to this file")
	flag.Parse()
	cfg, err := mysql.ParseDSN(*backend)
	must(err)

	scenarios := []scenario{
		// total size
		{"size-10k", 10_000, 3, 1_000, 1_000},
		{"size-100k", 100_000, 3, 1_000, 1_000},
		{"size-1M", 1_000_000, 3, 1_000, 1_000},
		// history length of one record
		{"history-0", 100_000, 3, 0, 1_000},
		{"history-10k", 100_000, 3, 10_000, 1_000},
		{"history-100k", 100_000, 3, 100_000, 1_000},
		// branch depth
		{"depth-1", 100_000, 1, 1_000, 1_000},
		{"depth-4", 100_000, 4, 1_000, 1_000},
		{"depth-8", 100_000, 8, 1_000, 1_000},
		// modified records per layer
		{"modified-0", 100_000, 3, 1_000, 0},
		{"modified-10k", 100_000, 3, 1_000, 10_000},
		{"modified-50k", 100_000, 3, 1_000, 50_000},
		// the spec's example: 3 layers, 1M updates of one record per layer
		{"spec-3x1M-updates", 100_000, 2, 1_000_000, 1_000},
	}

	var report strings.Builder
	fmt.Fprintf(&report, "| scenario | root rows | depth | hot-key versions/layer | modified/layer | physical rows | query | strategy | median ms | rows read |\n")
	fmt.Fprintf(&report, "|---|---|---|---|---|---|---|---|---|---|\n")
	for _, sc := range scenarios {
		if *from != "" {
			if sc.Name != *from {
				continue
			}
			*from = ""
		}
		if *only != "" && !strings.Contains(sc.Name, *only) {
			continue
		}
		log.Printf("scenario %s", sc.Name)
		addr, physical := setup(cfg, sc)
		for _, q := range queries {
			var answer string
			for _, st := range strategies {
				if st.name == "window" && q.name != "pk-hot" && sc.Rows >= 1_000_000 {
					continue // minutes per run; the trend is visible at 100k
				}
				ms, reads, got := measure(addr, sc, st.cmd, q.sql, *timeout)
				if got == timedOut {
					line := fmt.Sprintf("| %s | %d | %d | %d | %d | %d | %s | %s | timeout (>%ds) | - |\n",
						sc.Name, sc.Rows, sc.Depth, sc.History, sc.Modified, physical, q.name, st.name, *timeout)
					fmt.Print(line)
					report.WriteString(line)
					continue
				}
				if answer == "" {
					answer = got
				} else if got != answer {
					log.Fatalf("%s/%s: strategies disagree: %q vs %q", sc.Name, q.name, answer, got)
				}
				line := fmt.Sprintf("| %s | %d | %d | %d | %d | %d | %s | %s | %.2f | %d |\n",
					sc.Name, sc.Rows, sc.Depth, sc.History, sc.Modified, physical, q.name, st.name, ms, reads)
				fmt.Print(line)
				report.WriteString(line)
			}
		}
	}
	if *out != "" {
		must(os.WriteFile(*out, []byte(report.String()), 0o644))
	}
}

func setup(cfg *mysql.Config, sc scenario) (string, int) {
	root, err := sql.Open("mysql", cfg.FormatDSN())
	must(err)
	defer root.Close()
	root.SetMaxOpenConns(1)
	exec := func(q string, args ...any) {
		if _, err := root.Exec(q, args...); err != nil {
			log.Fatalf("%v: %s", err, q)
		}
	}
	exec("DROP DATABASE IF EXISTS bmbench")
	exec("CREATE DATABASE bmbench")
	exec("USE bmbench")
	exec("SET SESSION cte_max_recursion_depth = 100000000")
	exec(`CREATE TABLE customer (id BIGINT NOT NULL, name VARCHAR(100) NOT NULL, city VARCHAR(100) NOT NULL,
		PRIMARY KEY (id), INDEX city_lookup (city))`)
	exec(`CREATE TABLE seq (n BIGINT PRIMARY KEY)`)
	maxN := max(sc.Rows, sc.History, sc.Modified)
	for lo := 1; lo <= maxN; lo += 100_000 {
		hi := min(lo+99_999, maxN)
		exec(fmt.Sprintf(`INSERT INTO seq WITH RECURSIVE s(n) AS (SELECT %d UNION ALL SELECT n + 1 FROM s WHERE n < %d) SELECT n FROM s`, lo, hi))
	}
	exec(`INSERT INTO customer SELECT n, CONCAT('name', n), CONCAT('city', n % 1000) FROM seq WHERE n <= ?`, sc.Rows)
	exec(`UPDATE customer SET city = 'rare' WHERE id IN (5, 500, 5000)`)

	cfg2 := *cfg
	cfg2.DBName = "bmbench"
	p, err := proxy.New(proxy.Config{BackendAddr: cfg.Addr, BackendUser: cfg.User, BackendPassword: cfg.Passwd,
		BackendDB: "bmbench", Users: map[string]string{"app": "x"},
		Rewrite: rewrite.Options{Strategy: rewrite.Latest, PointLookups: true}})
	must(err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	go p.Serve(ln)
	addr := ln.Addr().String()
	adm, err := sql.Open("mysql", fmt.Sprintf("app:x@tcp(%s)/bmbench", addr))
	must(err)
	defer adm.Close()
	adm.SetMaxOpenConns(1)
	_, err = adm.Exec("BRANCH MANAGE customer")
	must(err)

	// history for layer `branch`: hot key 42 updated History times, then
	// Modified distinct records updated once; one revision per update.
	addHistory := func(branch int) {
		if sc.History > 0 {
			exec(`INSERT INTO customer (id, name, city, branch_id, revision, is_deleted)
				SELECT 42, CONCAT('v', n), CONCAT('hist', n % 997), ?, n, 0 FROM seq WHERE n <= ?`, branch, sc.History)
		}
		if sc.Modified > 0 {
			// spread over the key space, avoiding 42 and the 'rare' rows
			exec(`INSERT INTO customer (id, name, city, branch_id, revision, is_deleted)
				SELECT 1000 + n * 7 % GREATEST(?, 1001), CONCAT('m', ?), CONCAT('city', n % 1000), ?, ? + n, 0
				FROM seq WHERE n <= ? AND 1000 + n * 7 % GREATEST(?, 1001) <= ?`,
				sc.Rows-1000, branch, branch, sc.History, sc.Modified, sc.Rows-1000, sc.Rows)
		}
		exec(`UPDATE _bm_branches SET head_revision = (SELECT IFNULL(MAX(revision), 0) FROM customer WHERE branch_id = ?) WHERE id = ?`, branch, branch)
		// What publication would have recorded: each version's successor
		// in the branch (superseded_at).
		exec(`UPDATE customer c JOIN (SELECT id, revision, LEAD(revision) OVER (PARTITION BY id ORDER BY revision) AS nx
				FROM customer WHERE branch_id = ?) s ON c.branch_id = ? AND c.id = s.id AND c.revision = s.revision
			SET c.superseded_at = s.nx WHERE s.nx IS NOT NULL`, branch, branch)
	}
	addHistory(1)
	parent := "integration"
	for d := 1; d <= sc.Depth; d++ {
		name := fmt.Sprintf("b%d", d)
		_, err := adm.Exec(fmt.Sprintf("BRANCH CREATE %s FROM %s", name, parent))
		must(err)
		var id int
		must(root.QueryRow("SELECT id FROM _bm_branches WHERE name = ?", name).Scan(&id))
		addHistory(id)
		parent = name
	}
	exec("ANALYZE TABLE customer")
	var physical int
	must(root.QueryRow("SELECT COUNT(*) FROM customer").Scan(&physical))
	return addr, physical
}

const timedOut = "\x00timeout"

func measure(addr string, sc scenario, strategyCmd, q string, timeout int) (float64, int64, string) {
	db, err := sql.Open("mysql", fmt.Sprintf("app+b%d:x@tcp(%s)/bmbench", sc.Depth, addr))
	must(err)
	defer db.Close()
	ctx := context.Background()
	c, err := db.Conn(ctx)
	must(err)
	defer c.Close()
	_, err = c.ExecContext(ctx, strategyCmd)
	must(err)
	_, err = c.ExecContext(ctx, fmt.Sprintf("SET SESSION max_execution_time = %d", timeout*1000))
	must(err)

	run := func() string {
		rs, err := c.QueryContext(ctx, q)
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 3024 {
			return timedOut
		}
		must(err)
		defer rs.Close()
		cols, _ := rs.Columns()
		var out []string
		for rs.Next() {
			vals := make([]sql.RawBytes, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			must(rs.Scan(ptrs...))
			var parts []string
			for _, v := range vals {
				parts = append(parts, string(v))
			}
			out = append(out, strings.Join(parts, ","))
		}
		if err := rs.Err(); err != nil {
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == 3024 {
				return timedOut
			}
			must(err)
		}
		sort.Strings(out)
		return strings.Join(out, ";")
	}
	answer := run() // warm-up
	if answer == timedOut {
		return 0, 0, timedOut
	}

	// InnoDB handler reads for one execution: a deterministic cost measure.
	_, err = c.ExecContext(ctx, "FLUSH STATUS")
	must(err)
	run()
	var reads int64
	rs, err := c.QueryContext(ctx, "SHOW SESSION STATUS LIKE 'Handler_read%'")
	must(err)
	for rs.Next() {
		var k string
		var v int64
		must(rs.Scan(&k, &v))
		reads += v
	}
	rs.Close()

	var times []float64
	start := time.Now()
	for len(times) < 3 || (len(times) < 30 && time.Since(start) < 2*time.Second) {
		t0 := time.Now()
		run()
		times = append(times, float64(time.Since(t0).Microseconds())/1000)
	}
	sort.Float64s(times)
	return times[len(times)/2], reads, answer
}
