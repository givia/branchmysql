package tpch

import (
	"fmt"
	"math/rand"
	"strings"
	"time"
)

// A deterministic TPC-H-like data generator. It follows the value domains of
// the TPC-H specification (names, types, containers, segments, priorities,
// ship modes, date rules, partsupp/lineitem relationships, customers with
// key % 3 == 0 having no orders) so that the 22 queries return non-trivial
// results. It is not the official dbgen and its output is not a valid TPC-H
// database for reporting benchmark results.

var schema = []string{
	`CREATE TABLE region (r_regionkey INT NOT NULL, r_name CHAR(25) NOT NULL, r_comment VARCHAR(152), PRIMARY KEY (r_regionkey))`,
	`CREATE TABLE nation (n_nationkey INT NOT NULL, n_name CHAR(25) NOT NULL, n_regionkey INT NOT NULL, n_comment VARCHAR(152),
		PRIMARY KEY (n_nationkey), KEY n_region (n_regionkey))`,
	`CREATE TABLE part (p_partkey INT NOT NULL, p_name VARCHAR(55) NOT NULL, p_mfgr CHAR(25) NOT NULL, p_brand CHAR(10) NOT NULL,
		p_type VARCHAR(25) NOT NULL, p_size INT NOT NULL, p_container CHAR(10) NOT NULL, p_retailprice DECIMAL(15,2) NOT NULL,
		p_comment VARCHAR(23) NOT NULL, PRIMARY KEY (p_partkey))`,
	`CREATE TABLE supplier (s_suppkey INT NOT NULL, s_name CHAR(25) NOT NULL, s_address VARCHAR(40) NOT NULL, s_nationkey INT NOT NULL,
		s_phone CHAR(15) NOT NULL, s_acctbal DECIMAL(15,2) NOT NULL, s_comment VARCHAR(101) NOT NULL,
		PRIMARY KEY (s_suppkey), KEY s_nation (s_nationkey))`,
	`CREATE TABLE partsupp (ps_partkey INT NOT NULL, ps_suppkey INT NOT NULL, ps_availqty INT NOT NULL, ps_supplycost DECIMAL(15,2) NOT NULL,
		ps_comment VARCHAR(199) NOT NULL, PRIMARY KEY (ps_partkey, ps_suppkey), KEY ps_supp (ps_suppkey))`,
	`CREATE TABLE customer (c_custkey INT NOT NULL, c_name VARCHAR(25) NOT NULL, c_address VARCHAR(40) NOT NULL, c_nationkey INT NOT NULL,
		c_phone CHAR(15) NOT NULL, c_acctbal DECIMAL(15,2) NOT NULL, c_mktsegment CHAR(10) NOT NULL, c_comment VARCHAR(117) NOT NULL,
		PRIMARY KEY (c_custkey), KEY c_nation (c_nationkey))`,
	`CREATE TABLE orders (o_orderkey INT NOT NULL, o_custkey INT NOT NULL, o_orderstatus CHAR(1) NOT NULL, o_totalprice DECIMAL(15,2) NOT NULL,
		o_orderdate DATE NOT NULL, o_orderpriority CHAR(15) NOT NULL, o_clerk CHAR(15) NOT NULL, o_shippriority INT NOT NULL,
		o_comment VARCHAR(79) NOT NULL, PRIMARY KEY (o_orderkey), KEY o_cust (o_custkey), KEY o_date (o_orderdate))`,
	`CREATE TABLE lineitem (l_orderkey INT NOT NULL, l_partkey INT NOT NULL, l_suppkey INT NOT NULL, l_linenumber INT NOT NULL,
		l_quantity DECIMAL(15,2) NOT NULL, l_extendedprice DECIMAL(15,2) NOT NULL, l_discount DECIMAL(15,2) NOT NULL,
		l_tax DECIMAL(15,2) NOT NULL, l_returnflag CHAR(1) NOT NULL, l_linestatus CHAR(1) NOT NULL, l_shipdate DATE NOT NULL,
		l_commitdate DATE NOT NULL, l_receiptdate DATE NOT NULL, l_shipinstruct CHAR(25) NOT NULL, l_shipmode CHAR(10) NOT NULL,
		l_comment VARCHAR(44) NOT NULL, PRIMARY KEY (l_orderkey, l_linenumber),
		KEY l_part (l_partkey), KEY l_supp (l_suppkey), KEY l_ship (l_shipdate))`,
}

var tables = []string{"region", "nation", "part", "supplier", "partsupp", "customer", "orders", "lineitem"}

var (
	regions = []string{"AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"}
	nations = []struct {
		name   string
		region int
	}{
		{"ALGERIA", 0}, {"ARGENTINA", 1}, {"BRAZIL", 1}, {"CANADA", 1}, {"EGYPT", 4}, {"ETHIOPIA", 0}, {"FRANCE", 3},
		{"GERMANY", 3}, {"INDIA", 2}, {"INDONESIA", 2}, {"IRAN", 4}, {"IRAQ", 4}, {"JAPAN", 2}, {"JORDAN", 4},
		{"KENYA", 0}, {"MOROCCO", 0}, {"MOZAMBIQUE", 0}, {"PERU", 1}, {"CHINA", 2}, {"ROMANIA", 3},
		{"SAUDI ARABIA", 4}, {"VIETNAM", 2}, {"RUSSIA", 3}, {"UNITED KINGDOM", 3}, {"UNITED STATES", 1},
	}
	colors = []string{"almond", "antique", "aquamarine", "azure", "beige", "bisque", "black", "blanched", "blue", "blush",
		"brown", "burlywood", "burnished", "chartreuse", "chiffon", "chocolate", "coral", "cornflower", "cornsilk", "cream",
		"cyan", "dark", "deep", "dim", "dodger", "drab", "firebrick", "floral", "forest", "frosted", "gainsboro", "ghost",
		"goldenrod", "green", "grey", "honeydew", "hot", "indian", "ivory", "khaki", "lace", "lavender", "lawn", "lemon",
		"light", "lime", "linen", "magenta", "maroon", "medium", "metallic", "midnight", "mint", "misty", "moccasin",
		"navajo", "navy", "olive", "orange", "orchid", "pale", "papaya", "peach", "peru", "pink", "plum", "powder",
		"puff", "purple", "red", "rose", "rosy", "royal", "saddle", "salmon", "sandy", "seashell", "sienna", "sky",
		"slate", "smoke", "snow", "spring", "steel", "tan", "thistle", "tomato", "turquoise", "violet", "wheat", "white", "yellow"}
	typeS1     = []string{"STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"}
	typeS2     = []string{"ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"}
	typeS3     = []string{"TIN", "NICKEL", "BRASS", "STEEL", "COPPER"}
	contS1     = []string{"SM", "LG", "MED", "JUMBO", "WRAP"}
	contS2     = []string{"CASE", "BOX", "BAG", "JAR", "PKG", "PACK", "CAN", "DRUM"}
	segments   = []string{"AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD"}
	priorities = []string{"1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"}
	instructs  = []string{"DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"}
	modes      = []string{"REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"}
	words      = []string{"furiously", "carefully", "quickly", "slyly", "blithely", "regular", "final", "express", "pending",
		"ironic", "bold", "even", "silent", "unusual", "deposits", "accounts", "packages", "theodolites", "foxes", "ideas",
		"pinto", "beans", "instructions", "dependencies", "excuses", "platelets", "asymptotes", "courts", "dolphins",
		"sleep", "wake", "haggle", "nag", "use", "boost", "affix", "detect", "integrate", "cajole", "among", "above"}
)

var (
	startDate   = time.Date(1992, 1, 1, 0, 0, 0, 0, time.UTC)
	currentDate = time.Date(1995, 6, 17, 0, 0, 0, 0, time.UTC)
	lastOrder   = time.Date(1998, 8, 2, 0, 0, 0, 0, time.UTC)
)

type gen struct {
	r *rand.Rand
}

func (g *gen) pick(xs []string) string { return xs[g.r.Intn(len(xs))] }
func (g *gen) between(lo, hi int) int  { return lo + g.r.Intn(hi-lo+1) }
func (g *gen) text(minW, maxW, maxLen int) string {
	n := g.between(minW, maxW)
	var w []string
	for i := 0; i < n; i++ {
		w = append(w, g.pick(words))
	}
	s := strings.Join(w, " ")
	if len(s) > maxLen {
		s = s[:maxLen]
	}
	return s
}
func (g *gen) money(lo, hi float64) string {
	return fmt.Sprintf("%.2f", lo+g.r.Float64()*(hi-lo))
}
func (g *gen) phone(nation int) string {
	return fmt.Sprintf("%d-%03d-%03d-%04d", nation+10, g.between(100, 999), g.between(100, 999), g.between(1000, 9999))
}

func q(s string) string      { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
func day(t time.Time) string { return "'" + t.Format("2006-01-02") + "'" }

// Data holds generated rows as SQL value tuples per table.
type Data struct {
	Rows                                  map[string][]string
	Parts, Suppliers, Customers, MaxOrder int
}

func retailPrice(p int) float64 {
	return float64(90000+((p/10)%20001)+100*(p%1000)) / 100
}

func generate(sf float64, seed int64) *Data {
	g := &gen{r: rand.New(rand.NewSource(seed))}
	d := &Data{Rows: map[string][]string{}}
	add := func(t string, vals ...string) { d.Rows[t] = append(d.Rows[t], "("+strings.Join(vals, ", ")+")") }

	for i, r := range regions {
		add("region", fmt.Sprint(i), q(r), q(g.text(3, 8, 152)))
	}
	for i, n := range nations {
		add("nation", fmt.Sprint(i), q(n.name), fmt.Sprint(n.region), q(g.text(3, 8, 152)))
	}
	d.Parts = max(int(200000*sf), 200)
	d.Suppliers = max(int(10000*sf), 20)
	d.Customers = max(int(150000*sf), 300)
	nOrders := max(int(1500000*sf), 3000)

	for p := 1; p <= d.Parts; p++ {
		perm := g.r.Perm(len(colors))[:5]
		var name []string
		for _, i := range perm {
			name = append(name, colors[i])
		}
		m := g.between(1, 5)
		add("part", fmt.Sprint(p), q(strings.Join(name, " ")), q(fmt.Sprintf("Manufacturer#%d", m)),
			q(fmt.Sprintf("Brand#%d%d", m, g.between(1, 5))),
			q(g.pick(typeS1)+" "+g.pick(typeS2)+" "+g.pick(typeS3)), fmt.Sprint(g.between(1, 50)),
			q(g.pick(contS1)+" "+g.pick(contS2)), fmt.Sprintf("%.2f", retailPrice(p)), q(g.text(1, 3, 23)))
	}
	for s := 1; s <= d.Suppliers; s++ {
		nation := g.between(0, 24)
		comment := g.text(4, 10, 101)
		switch g.r.Intn(20) { // a few suppliers with complaints / recommendations (Q16)
		case 0:
			comment = "slyly Customer final Complaints " + g.text(1, 3, 60)
		case 1:
			comment = "Customer even Recommends " + g.text(1, 3, 60)
		}
		add("supplier", fmt.Sprint(s), q(fmt.Sprintf("Supplier#%09d", s)), q(g.text(1, 3, 40)), fmt.Sprint(nation),
			q(g.phone(nation)), g.money(-999.99, 9999.99), q(comment))
	}
	suppFor := func(p, i int) int {
		// distinct for i = 0..3 whenever S >= 4 (the spec's formula assumes
		// a large S and repeats suppliers at tiny scales)
		S := d.Suppliers
		return (p+i*(S/4))%S + 1
	}
	for p := 1; p <= d.Parts; p++ {
		for i := 0; i < 4; i++ {
			add("partsupp", fmt.Sprint(p), fmt.Sprint(suppFor(p, i)), fmt.Sprint(g.between(1, 9999)),
				g.money(1, 1000), q(g.text(5, 15, 199)))
		}
	}
	for c := 1; c <= d.Customers; c++ {
		nation := g.between(0, 24)
		add("customer", fmt.Sprint(c), q(fmt.Sprintf("Customer#%09d", c)), q(g.text(1, 3, 40)), fmt.Sprint(nation),
			q(g.phone(nation)), g.money(-999.99, 9999.99), q(g.pick(segments)), q(g.text(4, 10, 117)))
	}
	days := int(lastOrder.Sub(startDate).Hours() / 24)
	for o := 1; o <= nOrders; o++ {
		cust := g.between(1, d.Customers)
		for cust%3 == 0 {
			cust = g.between(1, d.Customers)
		}
		od := startDate.AddDate(0, 0, g.r.Intn(days+1))
		lines := g.between(1, 7)
		total := 0.0
		allF, allO := true, true
		for l := 1; l <= lines; l++ {
			p := g.between(1, d.Parts)
			s := suppFor(p, g.r.Intn(4))
			qty := g.between(1, 50)
			ext := float64(qty) * retailPrice(p)
			disc := float64(g.between(0, 10)) / 100
			tax := float64(g.between(0, 8)) / 100
			ship := od.AddDate(0, 0, g.between(1, 121))
			commit := od.AddDate(0, 0, g.between(30, 90))
			receipt := ship.AddDate(0, 0, g.between(1, 30))
			flag := "N"
			if !receipt.After(currentDate) {
				flag = []string{"R", "A"}[g.r.Intn(2)]
			}
			status := "O"
			if !ship.After(currentDate) {
				status = "F"
				allO = false
			} else {
				allF = false
			}
			total += ext * (1 + tax) * (1 - disc)
			add("lineitem", fmt.Sprint(o), fmt.Sprint(p), fmt.Sprint(s), fmt.Sprint(l), fmt.Sprint(qty),
				fmt.Sprintf("%.2f", ext), fmt.Sprintf("%.2f", disc), fmt.Sprintf("%.2f", tax), q(flag), q(status),
				day(ship), day(commit), day(receipt), q(g.pick(instructs)), q(g.pick(modes)), q(g.text(2, 6, 44)))
		}
		st := "P"
		if allF {
			st = "F"
		} else if allO {
			st = "O"
		}
		comment := g.text(3, 8, 79)
		if g.r.Intn(50) == 0 {
			comment = "pending special foxes requests " + g.text(1, 3, 40)
		}
		add("orders", fmt.Sprint(o), fmt.Sprint(cust), q(st), fmt.Sprintf("%.2f", total), day(od), q(g.pick(priorities)),
			q(fmt.Sprintf("Clerk#%09d", g.between(1, max(int(1000*sf), 10)))), "0", q(comment))
	}
	d.MaxOrder = nOrders
	return d
}
