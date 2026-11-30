package rewrite

import (
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/givia/branchmysql/internal/catalog"
)

func testCtx(opts Options) *Ctx {
	cust := &catalog.Table{ID: 1, Name: "customer", Columns: []string{"id", "name", "city"}, PK: []string{"id"}, PKKind: []catalog.KeyKind{catalog.KeyInt}}
	ord := &catalog.Table{ID: 2, Name: "orders", Columns: []string{"id", "customer_id", "amount"}, PK: []string{"id"}, PKKind: []catalog.KeyKind{catalog.KeyInt}}
	return &Ctx{
		Cat:       catalog.NewStatic("app", cust, ord),
		CurrentDB: "app",
		Chain:     []catalog.Level{{Branch: 3, Bound: catalog.Unbounded}, {Branch: 2, Bound: 7}, {Branch: 1, Bound: 4}},
		Opts:      opts,
		Parser:    parser.New(),
	}
}

func rewriteSQL(t *testing.T, x *Ctx, sql string) (string, *Result) {
	t.Helper()
	st, err := x.ParseOne(sql)
	if err != nil {
		t.Fatal(err)
	}
	res, err := x.Rewrite(st)
	if err != nil {
		t.Fatal(err)
	}
	out, err := x.Restore(st)
	if err != nil {
		t.Fatal(err)
	}
	// Generated SQL must itself be parseable MySQL.
	if _, err := x.ParseOne(out); err != nil {
		t.Fatalf("output does not parse: %v\n%s", err, out)
	}
	return out, res
}

func TestStrategiesProduceParseableSQL(t *testing.T) {
	for _, s := range []Strategy{Latest, NotExists, Window} {
		for _, point := range []bool{true, false} {
			x := testCtx(Options{Strategy: s, PointLookups: point})
			for _, q := range []string{
				"SELECT * FROM customer WHERE id = 42",
				"SELECT c.name, SUM(o.amount) FROM customer c JOIN orders o ON o.customer_id = c.id GROUP BY c.name",
				"SELECT * FROM customer WHERE id IN (SELECT customer_id FROM orders WHERE amount > 1)",
				"WITH x AS (SELECT * FROM orders) SELECT * FROM x JOIN customer ON customer.id = x.customer_id",
				"SELECT id FROM customer UNION SELECT id FROM orders ORDER BY id LIMIT 3",
				"EXPLAIN SELECT * FROM app.customer",
			} {
				_, res := rewriteSQL(t, x, q)
				if !res.Changed {
					t.Fatalf("%s: not rewritten", q)
				}
			}
		}
	}
}

func TestPointPlanOnlyForFullPKEquality(t *testing.T) {
	x := testCtx(Options{Strategy: Latest, PointLookups: true})
	cases := map[string]bool{
		"SELECT * FROM customer WHERE id = 42":                             true,
		"SELECT * FROM customer c WHERE c.id = 42 AND c.city = 'x'":        true,
		"SELECT * FROM customer c WHERE 42 = c.id":                         true,
		"SELECT * FROM customer WHERE id = 42 OR id = 43":                  false,
		"SELECT * FROM customer WHERE id > 42":                             false,
		"SELECT * FROM customer c JOIN orders o ON o.id = 1 WHERE id = 42": false, // unqualified with a join
		"SELECT * FROM customer c JOIN orders o WHERE c.id = 42":           true,
	}
	for q, want := range cases {
		out, _ := rewriteSQL(t, x, q)
		got := strings.Contains(out, "`_bm_lvl`")
		if got != want {
			t.Errorf("%s: point plan %v, want %v\n%s", q, got, want, out)
		}
	}
}

func TestOnlyManagedReadsAreRewritten(t *testing.T) {
	x := testCtx(Options{Strategy: Latest})
	_, res := rewriteSQL(t, x, "SELECT * FROM other.customer JOIN audit ON 1")
	if res.Changed {
		t.Fatal("tables of other schemas or unmanaged tables must not be rewritten")
	}
	_, res = rewriteSQL(t, x, "WITH customer AS (SELECT 1 AS id) SELECT * FROM customer")
	if res.Changed {
		t.Fatal("CTE shadowing a managed table must not be rewritten")
	}
	out, _ := rewriteSQL(t, x, "INSERT INTO customer (name, city) SELECT name, city FROM customer")
	if !strings.HasPrefix(out, "INSERT INTO `customer` (`name`,`city`) SELECT") {
		t.Fatalf("INSERT target was rewritten: %s", out)
	}
	if _, err := x.Rewrite(mustParse(t, x, "SELECT * FROM customer PARTITION (p0)")); err == nil {
		t.Fatal("PARTITION selection must be refused")
	}
}

func TestViewChainBounds(t *testing.T) {
	x := testCtx(Options{Strategy: Window})
	out, _ := rewriteSQL(t, x, "SELECT * FROM customer")
	for _, want := range []string{"`branch_id`=3", "`branch_id`=2 AND `_bm_t`.`revision`<=7", "`branch_id`=1 AND `_bm_t`.`revision`<=4"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in %s", want, out)
		}
	}
	if strings.Contains(out, "`branch_id`=3 AND `_bm_t`.`revision`<=") {
		t.Fatal("live own branch must be unbounded")
	}
}

func TestBindParams(t *testing.T) {
	x := testCtx(Options{Strategy: Latest})
	st := mustParse(t, x, "SELECT * FROM t WHERE a = ? AND b IN (?, ?)")
	if n := CountParams(st); n != 3 {
		t.Fatalf("params %d", n)
	}
	if err := BindParams(st, []any{int64(1), "it's", nil}); err != nil {
		t.Fatal(err)
	}
	out, _ := x.Restore(st)
	if !strings.Contains(out, "`a`=1 AND `b` IN ('it''s',NULL)") {
		t.Fatal(out)
	}
}

func mustParse(t *testing.T, x *Ctx, sql string) ast.StmtNode {
	t.Helper()
	st, err := x.ParseOne(sql)
	if err != nil {
		t.Fatal(err)
	}
	return st
}
