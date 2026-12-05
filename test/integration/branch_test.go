package integration

import (
	"context"

	"github.com/go-mysql-org/go-mysql/client"
	"net"

	"database/sql"
	"fmt"
	gmclient "github.com/go-mysql-org/go-mysql/client"
	gmmysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/givia/branchmysql/internal/proxy"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/givia/branchmysql/internal/rewrite"
)

var shopSchema = []string{
	`CREATE TABLE customer (
		id BIGINT NOT NULL AUTO_INCREMENT,
		name VARCHAR(100) NOT NULL,
		city VARCHAR(100) NOT NULL,
		PRIMARY KEY (id),
		INDEX city_lookup (city)
	)`,
	`CREATE TABLE orders (
		id BIGINT NOT NULL,
		customer_id BIGINT NOT NULL,
		amount INT NOT NULL,
		PRIMARY KEY (id),
		INDEX by_customer (customer_id)
	)`,
	`CREATE TABLE audit_log (id INT AUTO_INCREMENT PRIMARY KEY, msg VARCHAR(200))`,
	`INSERT INTO customer (id, name, city) VALUES
		(1, 'Alice', 'Amsterdam'), (2, 'Bob', 'Amsterdam'), (3, 'Carol', 'Utrecht'),
		(4, 'Dave', 'Delft'), (5, 'Eve', 'Amsterdam')`,
	`INSERT INTO orders VALUES (10, 1, 100), (11, 1, 50), (12, 3, 70), (13, 5, 20)`,
}

// strategies runs a test body once per read strategy; every semantic test
// must pass with each of them.
func strategies(t *testing.T, fn func(t *testing.T, opts rewrite.Options)) {
	for _, o := range []rewrite.Options{
		{Strategy: rewrite.Latest, PointLookups: true},
		{Strategy: rewrite.Latest, PointLookups: false},
		{Strategy: rewrite.NotExists, PointLookups: false},
		{Strategy: rewrite.Window, PointLookups: false},
	} {
		t.Run(fmt.Sprintf("%s-point=%v", o.Strategy, o.PointLookups), func(t *testing.T) { fn(t, o) })
	}
}

func TestBranchSemantics(t *testing.T) {
	strategies(t, func(t *testing.T, opts rewrite.Options) {
		e := newEnv(t, "bm_semantics", opts, shopSchema, "customer", "orders")
		integ := e.conn(t, "")
		ctx := context.Background()

		physical := func() string {
			return scalar(t, e.backend, "SELECT COUNT(*) FROM customer")
		}
		before := physical()
		mustExec(t, integ, "BRANCH CREATE A")
		mustExec(t, integ, "BRANCH CREATE B FROM integration")
		if physical() != before {
			t.Fatalf("branch creation copied data")
		}

		a := e.conn(t, "A")
		b := e.conn(t, "B")

		// Inheritance.
		expect(t, rows(t, a, "SELECT id, name, city FROM customer ORDER BY id"),
			"1|Alice|Amsterdam", "2|Bob|Amsterdam", "3|Carol|Utrecht", "4|Dave|Delft", "5|Eve|Amsterdam")

		// Hidden metadata.
		expect(t, columns(t, a, "SELECT * FROM customer"), "id", "name", "city")
		_, err := a.QueryContext(ctx, "SELECT revision FROM customer")
		expectErr(t, err, 1054)
		_, err = a.ExecContext(ctx, "UPDATE customer SET name = 'x' WHERE branch_id = 1")
		expectErr(t, err, 1054)

		// Branch-local override, delete, insert.
		r := mustExec(t, a, "UPDATE customer SET city = 'Rotterdam' WHERE id = 1")
		if n, _ := r.RowsAffected(); n != 1 {
			t.Fatalf("update affected %d", n)
		}
		r = mustExec(t, a, "DELETE FROM customer WHERE id = 2")
		if n, _ := r.RowsAffected(); n != 1 {
			t.Fatalf("delete affected %d", n)
		}
		r = mustExec(t, a, "INSERT INTO customer (name, city) VALUES ('Frank', 'Amsterdam')")
		newID, _ := r.LastInsertId()
		if newID <= 5 {
			t.Fatalf("auto-increment id %d", newID)
		}
		expect(t, rows(t, a, "SELECT LAST_INSERT_ID()"), fmt.Sprint(newID))

		expect(t, rows(t, a, "SELECT id, city FROM customer ORDER BY id"),
			"1|Rotterdam", "3|Utrecht", "4|Delft", "5|Amsterdam", fmt.Sprintf("%d|Amsterdam", newID))
		// A predicate must never expose an overridden or deleted ancestor row.
		expect(t, rows(t, a, "SELECT id FROM customer WHERE city = 'Amsterdam' ORDER BY id"), "5", fmt.Sprint(newID))
		expect(t, rows(t, a, "SELECT id FROM customer WHERE id = 2"))
		expect(t, rows(t, a, "SELECT id FROM customer WHERE id = 1 AND city = 'Amsterdam'"))

		// Sibling isolation and parent unaffected.
		want := []string{"1|Amsterdam", "2|Amsterdam", "3|Utrecht", "4|Delft", "5|Amsterdam"}
		expect(t, rows(t, b, "SELECT id, city FROM customer ORDER BY id"), want...)
		expect(t, rows(t, integ, "SELECT id, city FROM customer ORDER BY id"), want...)

		// Nested branch and parent snapshot isolation.
		mustExec(t, integ, "BRANCH CREATE C FROM A")
		c := e.conn(t, "C")
		mustExec(t, a, "UPDATE customer SET city = 'Leiden' WHERE id = 3")    // after C forked
		mustExec(t, integ, "UPDATE customer SET city = 'Gouda' WHERE id = 4") // after A forked
		expect(t, rows(t, c, "SELECT id, city FROM customer ORDER BY id"),
			"1|Rotterdam", "3|Utrecht", "4|Delft", "5|Amsterdam", fmt.Sprintf("%d|Amsterdam", newID))
		expect(t, rows(t, a, "SELECT city FROM customer WHERE id = 4"), "Delft")
		expect(t, rows(t, b, "SELECT city FROM customer WHERE id = 4"), "Delft") // B also forked before
		expect(t, rows(t, integ, "SELECT city FROM customer WHERE id = 4"), "Gouda")

		// Closest branch wins; deleting and re-creating an inherited key.
		mustExec(t, c, "UPDATE customer SET name = 'Alicia' WHERE id = 1")
		expect(t, rows(t, c, "SELECT name, city FROM customer WHERE id = 1"), "Alicia|Rotterdam")
		expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 1"), "Alice")
		mustExec(t, c, "DELETE FROM customer WHERE id = 3")
		_, err = c.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (1, 'dup', 'x')")
		expectErr(t, err, 1062)
		_, err = c.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (2, 'Bob2', 'Haarlem')")
		if err != nil { // 2 was deleted in A, so the key is free in C
			t.Fatal(err)
		}
		mustExec(t, c, "INSERT INTO customer (id, name, city) VALUES (3, 'Carol2', 'Breda')")
		expect(t, rows(t, c, "SELECT id, name FROM customer WHERE id IN (2, 3) ORDER BY id"), "2|Bob2", "3|Carol2")
		expect(t, rows(t, a, "SELECT id, name, city FROM customer WHERE id IN (2, 3) ORDER BY id"), "3|Carol|Leiden")

		// INSERT IGNORE skips duplicates only.
		r = mustExec(t, c, "INSERT IGNORE INTO customer (id, name, city) VALUES (1, 'x', 'x'), (77, 'Gina', 'Zwolle')")
		if n, _ := r.RowsAffected(); n != 1 {
			t.Fatalf("insert ignore affected %d", n)
		}

		// Aggregation, GROUP BY, JOIN, subquery, CTE, set operations.
		expect(t, rows(t, a, "SELECT city, COUNT(*) FROM customer GROUP BY city ORDER BY city"),
			"Amsterdam|2", "Delft|1", "Leiden|1", "Rotterdam|1")
		mustExec(t, a, "UPDATE orders SET amount = amount + 1 WHERE customer_id = 1")
		mustExec(t, a, "DELETE FROM orders WHERE id = 12")
		mustExec(t, a, "INSERT INTO orders VALUES (14, 4, 5)")
		expect(t, rows(t, a, `SELECT c.name, SUM(o.amount) FROM customer c JOIN orders o ON o.customer_id = c.id
			GROUP BY c.name ORDER BY c.name`), "Alice|152", "Dave|5", "Eve|20")
		expect(t, rows(t, b, `SELECT c.name, SUM(o.amount) FROM customer c JOIN orders o ON o.customer_id = c.id
			GROUP BY c.name ORDER BY c.name`), "Alice|150", "Carol|70", "Eve|20")
		expect(t, rows(t, a, `SELECT c.name, o.id FROM customer c LEFT JOIN orders o ON o.customer_id = c.id
			WHERE c.id IN (3, 4) ORDER BY c.id`), "Carol|NULL", "Dave|14")
		expect(t, rows(t, a, "SELECT name FROM customer WHERE id IN (SELECT customer_id FROM orders) ORDER BY name"), "Alice", "Dave", "Eve")
		expect(t, rows(t, a, "SELECT name FROM customer c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id AND o.amount > 100)"), "Alice")
		expect(t, rows(t, a, "WITH big AS (SELECT customer_id, SUM(amount) s FROM orders GROUP BY customer_id) SELECT c.name, big.s FROM big JOIN customer c ON c.id = big.customer_id ORDER BY big.s DESC LIMIT 1"), "Alice|152")
		expect(t, rows(t, a, "SELECT id FROM customer WHERE id < 3 UNION ALL SELECT id FROM orders WHERE id = 14 ORDER BY id"), "1", "14")
		expect(t, rows(t, a, "SELECT (SELECT COUNT(*) FROM customer), (SELECT MAX(amount) FROM orders)"), "5|101")

		// Writes whose WHERE contains a subquery over another branched table.
		r = mustExec(t, a, "UPDATE customer SET city = 'Buyer' WHERE id IN (SELECT customer_id FROM orders WHERE amount > 50)")
		if n, _ := r.RowsAffected(); n != 1 {
			t.Fatalf("affected %d", n)
		}
		// INSERT ... SELECT from a branched table into an unmanaged table.
		mustExec(t, a, "INSERT INTO audit_log (msg) SELECT CONCAT('customer ', name) FROM customer WHERE city = 'Buyer'")
		expect(t, rows(t, a, "SELECT msg FROM audit_log"), "customer Alice")
		// ORDER BY / LIMIT on UPDATE and DELETE.
		r = mustExec(t, b, "UPDATE customer SET name = UPPER(name) WHERE city = 'Amsterdam' ORDER BY id DESC LIMIT 2")
		if n, _ := r.RowsAffected(); n != 2 {
			t.Fatalf("affected %d", n)
		}
		expect(t, rows(t, b, "SELECT name FROM customer WHERE city = 'Amsterdam' ORDER BY id"), "Alice", "BOB", "EVE")
		// Left-to-right assignment semantics are MySQL's own.
		mustExec(t, b, "UPDATE customer SET city = 'X', name = CONCAT(name, '-', city) WHERE id = 3")
		expect(t, rows(t, b, "SELECT name, city FROM customer WHERE id = 3"), "Carol-X|X")
		// Unchanged rows are matched, not changed (MySQL affected-rows semantics).
		r = mustExec(t, b, "UPDATE customer SET city = 'X' WHERE id = 3")
		if n, _ := r.RowsAffected(); n != 0 {
			t.Fatalf("no-op update affected %d", n)
		}

		// Historical revision access.
		var revs []string
		for _, l := range rows(t, integ, "BRANCH LIST") {
			if strings.Contains(l, "|A|") {
				revs = append(revs, l)
			}
		}
		h := e.conn(t, "A")
		mustExec(t, h, "BRANCH USE A AT 1")
		expect(t, rows(t, h, "SELECT id, city FROM customer WHERE id IN (1, 3) ORDER BY id"), "1|Rotterdam", "3|Utrecht")
		_, err = h.ExecContext(ctx, "UPDATE customer SET city = 'no' WHERE id = 1")
		expectErr(t, err, 1792)
		mustExec(t, h, "BRANCH USE A AT 0")
		expect(t, rows(t, h, "SELECT id, city FROM customer WHERE id IN (1, 2) ORDER BY id"), "1|Amsterdam", "2|Amsterdam")

		// History is append-only: every logical write added a version.
		if n := scalar(t, e.backend, "SELECT COUNT(*) FROM customer WHERE branch_id = 1"); n != "6" {
			t.Fatalf("integration has %s physical rows, want 6 (5 + 1 update)", n)
		}
	})
}

func TestTransactions(t *testing.T) {
	e := newEnv(t, "bm_tx", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	adm := e.conn(t, "")
	mustExec(t, adm, "BRANCH CREATE A")
	a := e.conn(t, "A")
	other := e.conn(t, "A")

	// Rollback: never visible, not even as a revision.
	mustExec(t, a, "BEGIN")
	mustExec(t, a, "UPDATE customer SET city = 'Nowhere' WHERE id = 1")
	mustExec(t, a, "INSERT INTO customer (id, name, city) VALUES (50, 'Tmp', 'Tmp')")
	mustExec(t, a, "DELETE FROM customer WHERE id = 2")
	// Read-your-own-writes, including repeated updates of the same row.
	mustExec(t, a, "UPDATE customer SET city = CONCAT(city, '!') WHERE id = 1")
	expect(t, rows(t, a, "SELECT id, city FROM customer WHERE id IN (1, 2, 50) ORDER BY id"), "1|Nowhere!", "50|Tmp")
	// Others do not see uncommitted work.
	expect(t, rows(t, other, "SELECT id, city FROM customer WHERE id IN (1, 2, 50) ORDER BY id"), "1|Amsterdam", "2|Amsterdam")
	mustExec(t, a, "ROLLBACK")
	expect(t, rows(t, a, "SELECT id, city FROM customer WHERE id IN (1, 2, 50) ORDER BY id"), "1|Amsterdam", "2|Amsterdam")
	if n := scalar(t, e.backend, "SELECT COUNT(*) FROM customer WHERE branch_id <> 1"); n != "0" {
		t.Fatalf("rolled back rows persisted: %s", n)
	}
	expect(t, rows(t, adm, "SELECT head_revision FROM _bm_branches WHERE name = 'A'"), "0")

	// Commit publishes one revision for the whole transaction.
	mustExec(t, a, "START TRANSACTION")
	mustExec(t, a, "UPDATE customer SET city = 'One' WHERE id = 1")
	mustExec(t, a, "UPDATE customer SET city = 'Three' WHERE id = 3")
	mustExec(t, a, "UPDATE orders SET amount = 0 WHERE id = 10")
	// Atomic publication: a branch forked while the transaction is open sees
	// none of it, a branch forked afterwards sees all of it.
	mustExec(t, adm, "BRANCH CREATE D FROM A")
	mustExec(t, a, "COMMIT")
	mustExec(t, adm, "BRANCH CREATE E FROM A")
	d, ee := e.conn(t, "D"), e.conn(t, "E")
	expect(t, rows(t, d, "SELECT city FROM customer WHERE id IN (1, 3) ORDER BY id"), "Amsterdam", "Utrecht")
	expect(t, rows(t, d, "SELECT amount FROM orders WHERE id = 10"), "100")
	expect(t, rows(t, ee, "SELECT city FROM customer WHERE id IN (1, 3) ORDER BY id"), "One", "Three")
	expect(t, rows(t, ee, "SELECT amount FROM orders WHERE id = 10"), "0")
	expect(t, rows(t, adm, "SELECT head_revision FROM _bm_branches WHERE name = 'A'"), "1")
	expect(t, rows(t, e.backend, "SELECT DISTINCT revision FROM customer WHERE branch_id = (SELECT id FROM _bm_branches WHERE name = 'A')"), "1")

	// autocommit = 0
	mustExec(t, a, "SET autocommit = 0")
	mustExec(t, a, "UPDATE customer SET city = 'AC0' WHERE id = 4")
	expect(t, rows(t, other, "SELECT city FROM customer WHERE id = 4"), "Delft")
	mustExec(t, a, "COMMIT")
	expect(t, rows(t, other, "SELECT city FROM customer WHERE id = 4"), "AC0")
	mustExec(t, a, "UPDATE customer SET city = 'AC0-rolled-back' WHERE id = 4")
	mustExec(t, a, "ROLLBACK")
	mustExec(t, a, "UPDATE customer SET city = 'AC1' WHERE id = 4")
	mustExec(t, a, "SET autocommit = 1") // commits implicitly, like MySQL
	expect(t, rows(t, other, "SELECT city FROM customer WHERE id = 4"), "AC1")

	// Statement atomicity inside a transaction: a failing multi-row INSERT
	// leaves nothing behind, earlier statements survive.
	mustExec(t, a, "BEGIN")
	mustExec(t, a, "UPDATE customer SET city = 'kept' WHERE id = 5")
	_, err := a.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (60, 'ok', 'ok'), (1, 'dup', 'dup')")
	expectErr(t, err, 1062)
	expect(t, rows(t, a, "SELECT id FROM customer WHERE id = 60"))
	mustExec(t, a, "COMMIT")
	expect(t, rows(t, other, "SELECT city FROM customer WHERE id = 5"), "kept")

	// database/sql transactions via the driver.
	tx, err := e.open(t, "A").BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, tx, "UPDATE customer SET name = 'TxName' WHERE id = 5")
	expect(t, rows(t, tx, "SELECT name FROM customer WHERE id = 5"), "TxName")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	expect(t, rows(t, other, "SELECT name FROM customer WHERE id = 5"), "Eve")
}

func TestConcurrentWrites(t *testing.T) {
	e := newEnv(t, "bm_conc", defaultOpts(), []string{
		`CREATE TABLE counter (id INT PRIMARY KEY, v INT NOT NULL)`,
		`INSERT INTO counter VALUES (1, 0), (2, 0)`,
	}, "counter")
	adm := e.conn(t, "")
	mustExec(t, adm, "BRANCH CREATE A")
	mustExec(t, adm, "BRANCH CREATE B")

	// Lost updates are impossible: N workers increment the same inherited row.
	const workers, iters = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, workers*iters)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			db := e.open(t, "A")
			defer db.Close()
			for i := 0; i < iters; i++ {
				// Mix autocommit statements and explicit transactions.
				if i%2 == 0 {
					if _, err := db.Exec("UPDATE counter SET v = v + 1 WHERE id = 1"); err != nil {
						errs <- err
					}
					continue
				}
				tx, err := db.Begin()
				if err != nil {
					errs <- err
					continue
				}
				if _, err := tx.Exec("UPDATE counter SET v = v + 1 WHERE id = 1"); err != nil {
					tx.Rollback()
					errs <- err
					continue
				}
				if err := tx.Commit(); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	a := e.conn(t, "A")
	expect(t, rows(t, a, "SELECT v FROM counter WHERE id = 1"), fmt.Sprint(workers*iters))
	expect(t, rows(t, adm, "SELECT v FROM counter WHERE id = 1"), "0")

	// Same row, same branch: the second writer waits for the first and then
	// builds on its committed value.
	t1, t2 := e.conn(t, "A"), e.conn(t, "A")
	mustExec(t, t1, "BEGIN")
	mustExec(t, t1, "UPDATE counter SET v = v + 10 WHERE id = 2")
	done := make(chan struct{})
	go func() {
		defer close(done)
		mustExec(t, t2, "UPDATE counter SET v = v + 1 WHERE id = 2")
	}()
	if waitDone(done, 500*time.Millisecond) {
		t.Fatal("second writer of the same row did not wait")
	}
	mustExec(t, t1, "COMMIT")
	if !waitDone(done, 5*time.Second) {
		t.Fatal("second writer still blocked after commit")
	}
	expect(t, rows(t, a, "SELECT v FROM counter WHERE id = 2"), "11")

	// Same inherited row in sibling branches: no blocking.
	b := e.conn(t, "B")
	mustExec(t, t1, "BEGIN")
	mustExec(t, t1, "UPDATE counter SET v = 100 WHERE id = 2")
	done = make(chan struct{})
	go func() {
		defer close(done)
		mustExec(t, b, "UPDATE counter SET v = 200 WHERE id = 2")
	}()
	if !waitDone(done, 2*time.Second) {
		t.Fatal("writer in sibling branch was blocked")
	}
	// Different rows in the same branch: no blocking either.
	done = make(chan struct{})
	go func() {
		defer close(done)
		mustExec(t, t2, "UPDATE counter SET v = 5 WHERE id = 1")
	}()
	if !waitDone(done, 2*time.Second) {
		t.Fatal("writer of a different row was blocked")
	}
	mustExec(t, t1, "COMMIT")
	expect(t, rows(t, a, "SELECT id, v FROM counter ORDER BY id"), "1|5", "2|100")
	expect(t, rows(t, b, "SELECT id, v FROM counter ORDER BY id"), "1|0", "2|200")

	// Concurrent INSERT of the same new key: exactly one succeeds.
	var ok, dup int
	var mu sync.Mutex
	wg = sync.WaitGroup{}
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db := e.open(t, "A")
			defer db.Close()
			_, err := db.Exec("INSERT INTO counter VALUES (99, 1)")
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if strings.Contains(err.Error(), "1062") {
				dup++
			} else {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if ok != 1 || dup != 5 {
		t.Fatalf("concurrent insert: %d ok, %d duplicate", ok, dup)
	}
}

func TestSelectForUpdate(t *testing.T) {
	e := newEnv(t, "bm_lock", defaultOpts(), shopSchema, "customer", "orders")
	adm := e.conn(t, "")
	mustExec(t, adm, "BRANCH CREATE A")
	t1, t2 := e.conn(t, "A"), e.conn(t, "A")

	// The spec's example: read-lock-modify on an inherited row.
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT id, city FROM customer WHERE id = 1 FOR UPDATE"), "1|Amsterdam")
	done := make(chan struct{})
	go func() {
		defer close(done)
		mustExec(t, t2, "UPDATE customer SET city = CONCAT(city, '+t2') WHERE id = 1")
	}()
	if waitDone(done, 500*time.Millisecond) {
		t.Fatal("UPDATE did not wait for SELECT ... FOR UPDATE")
	}
	mustExec(t, t1, "UPDATE customer SET city = 'Rotterdam' WHERE id = 1")
	mustExec(t, t1, "COMMIT")
	if !waitDone(done, 5*time.Second) {
		t.Fatal("UPDATE still blocked after COMMIT")
	}
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 1"), "Rotterdam+t2")

	// A second FOR UPDATE on the same row waits too; one on another row does not.
	mustExec(t, t1, "BEGIN")
	rows(t, t1, "SELECT * FROM customer WHERE id = 3 FOR UPDATE")
	mustExec(t, t2, "BEGIN")
	rows(t, t2, "SELECT * FROM customer WHERE id = 4 FOR UPDATE")
	done = make(chan struct{})
	go func() {
		defer close(done)
		rows(t, t2, "SELECT * FROM customer WHERE id = 3 FOR SHARE")
	}()
	if waitDone(done, 500*time.Millisecond) {
		t.Fatal("FOR SHARE did not wait for FOR UPDATE")
	}
	mustExec(t, t1, "COMMIT")
	<-done
	mustExec(t, t2, "COMMIT")

	// Locking a key that does not exist blocks a concurrent INSERT of it.
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT * FROM customer WHERE id = 500 FOR UPDATE"))
	done = make(chan struct{})
	var insErr error
	go func() {
		defer close(done)
		_, insErr = t2.ExecContext(context.Background(), "INSERT INTO customer (id, name, city) VALUES (500, 'late', 'x')")
	}()
	if waitDone(done, 500*time.Millisecond) {
		t.Fatal("INSERT did not wait for FOR UPDATE on the missing key")
	}
	mustExec(t, t1, "INSERT INTO customer (id, name, city) VALUES (500, 'first', 'x')")
	mustExec(t, t1, "COMMIT")
	<-done
	expectErr(t, insErr, 1062)

	// Range locking is not implemented: a range FOR UPDATE locks the rows it
	// returns (and nothing else) — documented, tested so it stays explicit.
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT id FROM customer WHERE city = 'Delft' FOR UPDATE"), "4")
	mustExec(t, t1, "ROLLBACK")
}

func TestUnsupportedIsExplicit(t *testing.T) {
	e := newEnv(t, "bm_unsup", defaultOpts(), shopSchema, "customer", "orders")
	a := e.conn(t, "")
	ctx := context.Background()
	for _, q := range []string{
		"SELECT * FROM customer c JOIN orders o ON o.customer_id = c.id FOR UPDATE",
		"ALTER TABLE customer DROP PRIMARY KEY",
		"ALTER TABLE orders ADD CONSTRAINT fk FOREIGN KEY (customer_id) REFERENCES customer (id)",
		"ALTER TABLE customer ADD COLUMN branch_id INT",
		"DROP TABLE orders",
		"LOCK TABLES customer WRITE, audit_log READ",
		"INSERT INTO customer (id, name, city) VALUES (CHAR_LENGTH(name), 'x', 'y')",
	} {
		_, err := a.ExecContext(ctx, q)
		expectErr(t, err, 1235)
	}
	// Without multiStatements in the DSN, MySQL's answer: syntax error, nothing executed.
	_, err0 := a.ExecContext(ctx, "UPDATE customer SET city = 'x' WHERE id = 1; SELECT 2")
	expectErr(t, err0, 1064)
	// And nothing was changed by them.
	expect(t, rows(t, a, "SELECT COUNT(*) FROM customer"), "5")
	// Allowed: INSERT ... SELECT with an omitted AUTO_INCREMENT key.
	mustExec(t, a, "INSERT INTO customer (name, city) SELECT name, 'Copy' FROM customer WHERE id <= 2")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM customer WHERE city = 'Copy'"), "2")
	// Backend errors keep their code, on rewritten and passthrough paths.
	_, err := a.ExecContext(ctx, "SELECT nosuchcol FROM customer")
	expectErr(t, err, 1054)
	_, err = a.ExecContext(ctx, "SELECT * FROM nosuchtable")
	expectErr(t, err, 1146)
	_, err = a.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (900, NULL, 'x')")
	expectErr(t, err, 1048)
	// READ COMMITTED may be requested explicitly.
	mustExec(t, a, "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
	expect(t, rows(t, a, "SELECT @@transaction_isolation"), "READ-COMMITTED")
	// Schema changes on unmanaged tables still work.
	mustExec(t, a, "CREATE TABLE scratch (id INT PRIMARY KEY)")
	mustExec(t, a, "DROP TABLE scratch")
	// CREATE TABLE ... AS SELECT copies the branch's visible rows; ANALYZE is allowed.
	mustExec(t, a, "ANALYZE TABLE customer")
	mustExec(t, a, "UPDATE customer SET city = 'CTAS' WHERE id = 1")
	mustExec(t, a, "CREATE TABLE ctas AS SELECT id, city FROM customer WHERE id <= 2")
	expect(t, rows(t, e.backend, "SELECT id, city FROM ctas ORDER BY id"), "1|CTAS", "2|Amsterdam")
	mustExec(t, a, "CREATE TABLE copy_like LIKE customer") // copies the application definition
	expect(t, columns(t, e.backend, "SELECT * FROM copy_like"), "id", "name", "city")
	// EXPLAIN variants the parser does not know run on the rewritten query.
	for _, q := range []string{"EXPLAIN FORMAT=TREE SELECT * FROM customer WHERE city = 'Delft'", "EXPLAIN ANALYZE SELECT COUNT(*) FROM customer"} {
		if r := rows(t, a, q); len(r) != 1 || !strings.Contains(r[0], "branch_id") {
			t.Fatalf("%s: %q", q, r)
		}
	}
	// Primary keys from column defaults; INSERT () VALUES (); expression column names.
	mustExec(t, e.backend, "CREATE TABLE dflt (a INT NOT NULL DEFAULT 7 PRIMARY KEY, b INT NOT NULL DEFAULT 1)")
	mustExec(t, a, "BRANCH MANAGE dflt")
	mustExec(t, a, "INSERT INTO dflt () VALUES ()")
	_, err = a.ExecContext(ctx, "INSERT INTO dflt (b) VALUES (2)")
	expectErr(t, err, 1062)
	_, err = a.ExecContext(ctx, "INSERT INTO dflt (a, b) VALUES (DEFAULT, 3)") // DEFAULT is 7: taken
	expectErr(t, err, 1062)
	mustExec(t, a, "INSERT INTO dflt (a, b) VALUES (8, DEFAULT)")
	expect(t, rows(t, a, "SELECT a, b FROM dflt ORDER BY a"), "7|1", "8|1")
	expect(t, columns(t, a, "SELECT a+1, CONCAT( 'x' , b ), @v:=a, a FROM dflt"), "a+1", "CONCAT( 'x' , b )", "@v:=a", "a")
	expect(t, columns(t, a, "SELECT * FROM (SELECT a*2, b FROM dflt) d"), "a*2", "b")
	// TRUNCATE empties the table in the session's branch only.
	mustExec(t, a, "BRANCH CREATE T")
	tr := e.conn(t, "T")
	mustExec(t, tr, "TRUNCATE TABLE orders")
	expect(t, rows(t, tr, "SELECT COUNT(*) FROM orders"), "0")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM orders"), "4")
	mustExec(t, tr, "INSERT INTO orders VALUES (10, 1, 1)") // keys are free again
	expect(t, rows(t, tr, "SELECT id, amount FROM orders"), "10|1")
	// Managing tables the PoC cannot keep correct is refused.
	mustExec(t, e.backend, "CREATE TABLE uniq (id INT PRIMARY KEY, email VARCHAR(50), UNIQUE KEY (email(10)))")
	_, err = a.ExecContext(ctx, "BRANCH MANAGE uniq")
	expectErr(t, err, 1235)

	// GROUP BY on a primary key: MySQL accepts columns that depend on it.
	expect(t, rows(t, a, "SELECT c.id, c.name, COUNT(o.id) FROM customer c LEFT JOIN orders o ON o.customer_id = c.id WHERE c.id <= 2 GROUP BY c.id ORDER BY c.id"),
		"1|Alice|2", "2|Bob|0")
	// ...but a genuinely ambiguous query on unmanaged tables is still rejected by MySQL.
	_, err = a.ExecContext(ctx, "SELECT msg, COUNT(*) FROM audit_log GROUP BY id DIV 2")
	expectErr(t, err, 1055)
	// ...and so is one on branched tables (checked against the logical schema).
	_, err = a.ExecContext(ctx, "SELECT c.name, COUNT(*) FROM customer c GROUP BY c.city")
	expectErr(t, err, 1055)
	if !strings.Contains(err.Error(), "column 'bm_unsup.c.name'") {
		t.Fatalf("1055 message differs from MySQL's: %v", err)
	}
	_, err = a.ExecContext(ctx, "SELECT (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id) FROM customer c GROUP BY c.city")
	expectErr(t, err, 1055)
	_, err = a.ExecContext(ctx, "SELECT a1.name, a2.name FROM customer a1 JOIN customer a2 ON a2.id = a1.id + 1 GROUP BY a1.name ORDER BY a1.id")
	expectErr(t, err, 1055)
	expect(t, rows(t, a, "SELECT a1.id, a1.name, COUNT(*) FROM customer a1 JOIN customer a2 ON a2.id = a1.id GROUP BY a1.id ORDER BY a1.id LIMIT 1"), "1|Alice|1")
	expect(t, rows(t, a, "SELECT city, COUNT(*) FROM customer WHERE city IN ('Delft', 'Utrecht') GROUP BY city ORDER BY city"), "Delft|1", "Utrecht|1")

	// Index hints reach the physical table (and are validated by MySQL); _rowid works.
	expect(t, rows(t, a, "SELECT id FROM customer FORCE INDEX (city_lookup) WHERE city = 'Delft'"), "4")
	_, err = a.ExecContext(ctx, "SELECT id FROM customer USE INDEX (no_such_index)")
	expectErr(t, err, 1176)
	if !strings.Contains(err.Error(), "in table 'customer'") {
		t.Fatalf("1176 message names the internal alias: %v", err)
	}
	mustExec(t, a, "PREPARE mx FROM 'SELECT max(id) FROM customer'")
	if cols := columns(t, a, "EXECUTE mx"); cols[0] != "max(id)" {
		t.Fatalf("EXECUTE column named %q", cols[0])
	}
	expect(t, rows(t, a, "SELECT _rowid, name FROM customer WHERE _rowid = 4"), "4|Dave")
	// Hex literals as key values.
	mustExec(t, e.backend, "CREATE TABLE hexkey (b BIGINT UNSIGNED NOT NULL PRIMARY KEY)")
	mustExec(t, e.conn(t, ""), "BRANCH MANAGE hexkey")
	mustExec(t, a, "INSERT INTO hexkey VALUES (0x8000000000000000)")
	expect(t, rows(t, a, "SELECT b FROM hexkey WHERE b = 0x8000000000000000"), "9223372036854775808")
	_, err = a.ExecContext(ctx, "INSERT INTO hexkey VALUES (9223372036854775808)")
	expectErr(t, err, 1062)
	// A parenthesized table in a join.
	expect(t, rows(t, a, "SELECT c.id, o.id FROM customer c LEFT JOIN (orders o) ON o.customer_id = c.id WHERE c.id = 3"), "3|12")
	// Invalid SQL naming a branched table is MySQL's syntax error, not a refusal.
	_, err = a.ExecContext(ctx, "SELECT name FROM customer GROUP BY city HAVING city 10")
	expectErr(t, err, 1064)
	_, err = a.ExecContext(ctx, "INSERT INTO customer (name, name) VALUES ('x', 'y')")
	expectErr(t, err, 1110)
	// sql_safe_updates.
	mustExec(t, a, "SET sql_safe_updates = 1")
	_, err = a.ExecContext(ctx, "DELETE FROM customer")
	expectErr(t, err, 1175)
	_, err = a.ExecContext(ctx, "UPDATE customer SET name = name WHERE name = 'x'")
	expectErr(t, err, 1175)
	mustExec(t, a, "UPDATE customer SET name = name WHERE id = 1")
	mustExec(t, a, "UPDATE customer SET name = name LIMIT 1")
	mustExec(t, a, "SET sql_safe_updates = 0")
	// A literal column is named after its value, as in MySQL.
	lr, err := a.QueryContext(ctx, "SELECT '0', name FROM customer WHERE id = 4")
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := lr.Columns()
	lr.Close()
	if cols[0] != "0" {
		t.Fatalf("literal column named %q", cols[0])
	}

	// SHOW WARNINGS describes the user's statement, not the proxy's COMMIT.
	mustExec(t, a, "SET SESSION sql_mode = ''")
	r, err := a.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (300, REPEAT('n', 120), 'x')")
	if err != nil {
		t.Fatal(err)
	}
	_ = r
	expect(t, rows(t, a, "SHOW WARNINGS"), "Warning|1265|Data truncated for column 'name' at row 1")
	expect(t, rows(t, a, "SHOW COUNT(*) WARNINGS"), "1")
	expect(t, rows(t, a, "SHOW WARNINGS"), "Warning|1265|Data truncated for column 'name' at row 1")
	mustExec(t, a, "SET SESSION sql_mode = DEFAULT")
}

func TestPreparedStatements(t *testing.T) {
	e := newEnv(t, "bm_prep", defaultOpts(), []string{
		`CREATE TABLE item (id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, sku VARCHAR(20) NOT NULL,
			price DECIMAL(10,2) NOT NULL, created DATETIME(3) NULL, data BLOB NULL)`,
		`INSERT INTO item (sku, price, created) VALUES ('a', 1.50, '2026-01-02 03:04:05.678'), ('b', 2.00, NULL)`,
	}, "item")
	adm := e.conn(t, "")
	mustExec(t, adm, "BRANCH CREATE P")
	db := e.open(t, "P") // go-sql-driver uses server-side prepared statements for args
	defer db.Close()

	expect(t, rows(t, db, "SELECT sku, price, created FROM item WHERE id = ?", 1), "a|1.50|2026-01-02 03:04:05.678")
	r := mustExec(t, db, "INSERT INTO item (sku, price, created, data) VALUES (?, ?, ?, ?)", "c'\\x", 9.99, time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC), []byte{0, 1, 2, 'x'})
	id, _ := r.LastInsertId()
	expect(t, rows(t, db, "SELECT sku, price, created, HEX(data) FROM item WHERE id = ?", id), "c'\\x|9.99|2026-05-06 07:08:09.000|00010278")
	r = mustExec(t, db, "UPDATE item SET price = price * ? WHERE sku IN (?, ?)", 2, "a", "b")
	if n, _ := r.RowsAffected(); n != 2 {
		t.Fatalf("affected %d", n)
	}
	expect(t, rows(t, db, "SELECT sku, price FROM item ORDER BY id"), "a|3.00", "b|4.00", "c'\\x|9.99")
	expect(t, rows(t, adm, "SELECT sku, price FROM item ORDER BY id"), "a|1.50", "b|2.00")
	// Typed scanning through the binary protocol.
	var price float64
	var created time.Time
	if err := db.QueryRow("SELECT price, created FROM item WHERE id = ?", 1).Scan(&price, new([]byte)); err != nil {
		t.Fatal(err)
	}
	_ = created
	if price != 3 {
		t.Fatalf("price %v", price)
	}
}

func TestMultiStatements(t *testing.T) {
	e := newEnv(t, "bm_multi", defaultOpts(), shopSchema, "customer", "orders")
	adm := e.conn(t, "")
	mustExec(t, adm, "BRANCH CREATE M")
	db, err := sql.Open("mysql", fmt.Sprintf("app+M:secret@tcp(%s)/%s?multiStatements=true", e.addr, e.db))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx := context.Background()

	// Several writes in one query, each through the branch write path.
	r, err := db.ExecContext(ctx, "UPDATE customer SET city = 'M1' WHERE id = 1; DELETE FROM customer WHERE id = 2; INSERT INTO customer (id, name, city) VALUES (60, 'Multi', 'M')")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := r.RowsAffected(); n != 1 { // go-sql-driver reports the last statement's count
		t.Fatalf("affected %d", n)
	}
	expect(t, rows(t, db, "SELECT id, city FROM customer WHERE id IN (1, 2, 60) ORDER BY id"), "1|M1", "60|M")
	expect(t, rows(t, adm, "SELECT id, city FROM customer WHERE id IN (1, 2, 60) ORDER BY id"), "1|Amsterdam", "2|Amsterdam")

	// Several result sets, including OK results in between.
	rs, err := db.QueryContext(ctx, "SELECT COUNT(*) FROM customer; DO 1; SELECT name FROM customer WHERE id = 60")
	if err != nil {
		t.Fatal(err)
	}
	var sets [][]string
	for {
		var set []string
		for rs.Next() {
			var v string
			rs.Scan(&v)
			set = append(set, v)
		}
		sets = append(sets, set)
		if !rs.NextResultSet() {
			break
		}
	}
	rs.Close()
	if fmt.Sprint(sets) != "[[5] [Multi]]" {
		t.Fatalf("result sets %q", sets)
	}

	// A failing statement stops execution; earlier statements stay applied.
	_, err = db.ExecContext(ctx, "UPDATE customer SET city = 'before' WHERE id = 3; INSERT INTO customer (id, name, city) VALUES (1, 'dup', 'x'); UPDATE customer SET city = 'after' WHERE id = 4")
	expectErr(t, err, 1062)
	expect(t, rows(t, db, "SELECT id, city FROM customer WHERE id IN (3, 4) ORDER BY id"), "3|before", "4|Delft")

	// Transactions spanning statements of one query.
	mustExec(t, db, "BEGIN; UPDATE customer SET city = 'tx' WHERE id = 5; ROLLBACK")
	expect(t, rows(t, db, "SELECT city FROM customer WHERE id = 5"), "Amsterdam")
	mustExec(t, db, "BEGIN; UPDATE customer SET city = 'tx' WHERE id = 5; COMMIT")
	expect(t, rows(t, adm, "SELECT city FROM customer WHERE id = 5"), "Amsterdam")
	expect(t, rows(t, db, "SELECT city FROM customer WHERE id = 5"), "tx")
}

func TestLogicalUnique(t *testing.T) {
	e := newEnv(t, "bm_unique", defaultOpts(), []string{
		`CREATE TABLE account (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			email VARCHAR(50) NOT NULL,
			tenant INT NOT NULL,
			code VARCHAR(10) NOT NULL,
			nick VARCHAR(20) NULL,
			UNIQUE KEY email_uq (email),
			UNIQUE KEY tenant_code (tenant, code),
			UNIQUE KEY nick_uq (nick)
		)`,
		`INSERT INTO account VALUES (1, 'ann@x.com', 1, 'A', NULL), (2, 'bob@x.com', 1, 'B', NULL)`,
	}, "account")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	mustExec(t, integ, "BRANCH CREATE B")
	a, b := e.conn(t, "A"), e.conn(t, "B")

	dup := func(c execer, q, key string) {
		t.Helper()
		_, err := c.ExecContext(ctx, q)
		expectErr(t, err, 1062)
		if !strings.Contains(err.Error(), "for key 'account."+key+"'") {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// Inherited values count, under the column's collation (case-insensitive).
	dup(a, "INSERT INTO account (email, tenant, code) VALUES ('ANN@x.com', 2, 'Z')", "email_uq")
	dup(a, "UPDATE account SET email = 'bob@x.com' WHERE id = 1", "email_uq")
	dup(a, "INSERT INTO account (email, tenant, code) VALUES ('new@x.com', 1, 'a')", "tenant_code")
	mustExec(t, a, "INSERT INTO account (email, tenant, code) VALUES ('new@x.com', 2, 'A')") // composite differs
	// A failed statement left nothing behind.
	expect(t, rows(t, a, "SELECT COUNT(*) FROM account"), "3")

	// Deleting in a branch frees the value there only.
	mustExec(t, a, "DELETE FROM account WHERE id = 1")
	mustExec(t, a, "INSERT INTO account (email, tenant, code) VALUES ('ann@x.com', 1, 'A')")
	dup(integ, "INSERT INTO account (email, tenant, code) VALUES ('ann@x.com', 9, 'Q')", "email_uq")

	// Siblings are independent; a parent's later value doesn't reach the child.
	mustExec(t, b, "INSERT INTO account (email, tenant, code) VALUES ('new@x.com', 2, 'A')")
	mustExec(t, integ, "INSERT INTO account (email, tenant, code) VALUES ('later@x.com', 5, 'L')")
	mustExec(t, a, "INSERT INTO account (email, tenant, code) VALUES ('later@x.com', 5, 'L')")

	// NULLs never conflict; equal non-NULL values do.
	mustExec(t, a, "UPDATE account SET nick = NULL")
	mustExec(t, a, "UPDATE account SET nick = 'z' WHERE email = 'bob@x.com'")
	dup(a, "UPDATE account SET nick = 'Z' WHERE email = 'new@x.com'", "nick_uq")

	// Updates that don't touch a unique column are not checked (and succeed).
	mustExec(t, a, "UPDATE account SET code = code WHERE id = 2")

	// Within one statement the check runs at the end: a swap succeeds.
	mustExec(t, a, "UPDATE account SET email = CASE email WHEN 'bob@x.com' THEN 'new@x.com' ELSE 'bob@x.com' END WHERE email IN ('bob@x.com', 'new@x.com')")
	expect(t, rows(t, a, "SELECT email FROM account WHERE id = 2"), "new@x.com")
	expect(t, rows(t, a, "SELECT email, COUNT(*) FROM account WHERE email IN ('bob@x.com', 'new@x.com') GROUP BY email ORDER BY email"), "bob@x.com|1", "new@x.com|1")

	// Inside a transaction: earlier statements survive a later conflict.
	mustExec(t, a, "BEGIN")
	mustExec(t, a, "INSERT INTO account (email, tenant, code) VALUES ('tx1@x.com', 7, 'T1')")
	dup(a, "INSERT INTO account (email, tenant, code) VALUES ('tx1@x.com', 7, 'T2')", "email_uq")
	mustExec(t, a, "COMMIT")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM account WHERE tenant = 7"), "1")

	// INSERT IGNORE skips a row that would violate a unique key.
	r := mustExec(t, a, "INSERT IGNORE INTO account (email, tenant, code) VALUES ('tx1@x.com', 8, 'I')")
	if n, _ := r.RowsAffected(); n != 0 {
		t.Fatalf("INSERT IGNORE affected %d", n)
	}

	// Concurrent inserts of the same value in one branch: exactly one wins.
	var ok, dups int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			db := e.open(t, "B")
			defer db.Close()
			_, err := db.Exec(fmt.Sprintf("INSERT INTO account (email, tenant, code) VALUES ('race@x.com', 100, 'R%d')", w))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if strings.Contains(err.Error(), "1062") {
				dups++
			} else {
				t.Error(err)
			}
		}(w)
	}
	wg.Wait()
	if ok != 1 || dups != 5 {
		t.Fatalf("concurrent unique inserts: %d ok, %d duplicate", ok, dups)
	}
	// The physical table holds several rows with the same email (versions and
	// branches) without a physical UNIQUE index.
	if n := scalar(t, e.backend, "SELECT COUNT(*) FROM account WHERE email = 'ann@x.com'"); n == "1" {
		t.Fatalf("expected several physical rows for ann@x.com")
	}
}

func TestForeignKeys(t *testing.T) {
	e := newEnv(t, "bm_fk", defaultOpts(), []string{
		`CREATE TABLE customer (id INT PRIMARY KEY, name VARCHAR(50) NOT NULL, email VARCHAR(50) NOT NULL, UNIQUE KEY email_uq (email))`,
		`CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NULL, amount INT NOT NULL,
			CONSTRAINT fk_cust FOREIGN KEY (customer_id) REFERENCES customer (id))`,
		`CREATE TABLE note (id INT PRIMARY KEY, author_email VARCHAR(50) NOT NULL,
			CONSTRAINT fk_author FOREIGN KEY (author_email) REFERENCES customer (email))`,
		`CREATE TABLE employee (id INT PRIMARY KEY, manager_id INT NULL,
			CONSTRAINT fk_mgr FOREIGN KEY (manager_id) REFERENCES employee (id))`,
		`CREATE TABLE cascading (id INT PRIMARY KEY, customer_id INT,
			CONSTRAINT fk_casc FOREIGN KEY (customer_id) REFERENCES customer (id) ON DELETE CASCADE)`,
		`INSERT INTO customer VALUES (1, 'Ann', 'ann@x.com'), (2, 'Bob', 'bob@x.com'), (3, 'Cy', 'cy@x.com'), (5, 'Eve', 'eve@x.com')`,
		`INSERT INTO orders VALUES (10, 1, 100), (11, 2, 50)`,
		`INSERT INTO note VALUES (1, 'ann@x.com')`,
		`INSERT INTO employee VALUES (1, NULL), (2, 1)`,
	})
	ctx := context.Background()
	integ := e.conn(t, "")

	// FK-linked tables are branched together; CASCADE is refused explicitly.
	_, err := integ.ExecContext(ctx, "BRANCH MANAGE orders")
	expectErr(t, err, 1235)
	if !strings.Contains(err.Error(), "customer") {
		t.Fatalf("error should name the missing table: %v", err)
	}
	mustExec(t, e.backend, "DROP TABLE cascading")
	mustExec(t, integ, "BRANCH MANAGE customer orders note employee")
	// The physical constraints are gone (versions of one parent share its key).
	expect(t, rows(t, e.backend, "SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = 'bm_fk'"), "0")

	mustExec(t, integ, "BRANCH CREATE A")
	mustExec(t, integ, "BRANCH CREATE B")
	a, b := e.conn(t, "A"), e.conn(t, "B")
	fkErr := func(c execer, q string, code uint16, constraint string) {
		t.Helper()
		_, err := c.ExecContext(ctx, q)
		expectErr(t, err, code)
		if !strings.Contains(err.Error(), "CONSTRAINT `"+constraint+"`") {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// Child writes need a visible parent; NULL references nothing.
	fkErr(a, "INSERT INTO orders VALUES (20, 99, 1)", 1452, "fk_cust")
	mustExec(t, a, "INSERT INTO orders VALUES (20, 3, 1), (21, NULL, 2)")
	fkErr(a, "UPDATE orders SET customer_id = 98 WHERE id = 20", 1452, "fk_cust")
	expect(t, rows(t, a, "SELECT customer_id FROM orders WHERE id = 20"), "3")

	// Parents with visible children can't be deleted; the failed statement left nothing.
	// (customer 1 is referenced by an order and by a note: either may be named)
	_, err = a.ExecContext(ctx, "DELETE FROM customer WHERE id = 1")
	expectErr(t, err, 1451)
	_, err = a.ExecContext(ctx, "DELETE FROM customer WHERE id IN (1, 5)")
	expectErr(t, err, 1451)
	expect(t, rows(t, a, "SELECT COUNT(*) FROM customer"), "4")
	// Delete the children first, then the parent (also in one multi-step transaction).
	mustExec(t, a, "BEGIN")
	mustExec(t, a, "DELETE FROM orders WHERE customer_id = 2")
	mustExec(t, a, "DELETE FROM customer WHERE id = 2")
	mustExec(t, a, "COMMIT")
	// ...in A only: the root and B still have Bob and his order.
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM orders WHERE customer_id = 2"), "1")
	fkErr(b, "DELETE FROM customer WHERE id = 2", 1451, "fk_cust")

	// Branch-local parents: deleted in B, still present in A.
	mustExec(t, b, "DELETE FROM customer WHERE id = 3")
	fkErr(b, "INSERT INTO orders VALUES (30, 3, 1)", 1452, "fk_cust")
	mustExec(t, a, "INSERT INTO orders VALUES (31, 3, 1)")
	// A parent created in the branch can be referenced in the same transaction.
	mustExec(t, b, "BEGIN")
	mustExec(t, b, "INSERT INTO customer VALUES (7, 'New', 'new@x.com')")
	mustExec(t, b, "INSERT INTO orders VALUES (32, 7, 1)")
	mustExec(t, b, "COMMIT")

	// References to a UNIQUE key work the same way, under the column's collation.
	fkErr(a, "INSERT INTO note VALUES (2, 'bob@x.com')", 1452, "fk_author") // Bob was deleted in A
	mustExec(t, a, "INSERT INTO note VALUES (3, 'ANN@x.com')")
	_, err = a.ExecContext(ctx, "UPDATE customer SET email = 'ann2@x.com' WHERE id = 1")
	expectErr(t, err, 1235) // referenced columns can't be updated yet

	// Self-reference: a manager with reports can't go, both together can.
	fkErr(a, "DELETE FROM employee WHERE id = 1", 1451, "fk_mgr")
	mustExec(t, a, "DELETE FROM employee")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM employee"), "2")

	// TRUNCATE of a referenced table is MySQL's 1701; of a child it works.
	_, err = b.ExecContext(ctx, "TRUNCATE TABLE customer")
	expectErr(t, err, 1701)
	mustExec(t, b, "TRUNCATE TABLE note")

	// foreign_key_checks = 0 turns the checks off, as in MySQL.
	mustExec(t, b, "SET foreign_key_checks = 0")
	mustExec(t, b, "INSERT INTO orders VALUES (40, 999, 1)")
	mustExec(t, b, "SET foreign_key_checks = 1")
	fkErr(b, "INSERT INTO orders VALUES (41, 999, 1)", 1452, "fk_cust")

	// Concurrency, child first: the parent delete waits for the child's commit, then fails.
	t1, t2 := e.conn(t, "A"), e.conn(t, "A")
	mustExec(t, t1, "BEGIN")
	mustExec(t, t1, "INSERT INTO orders VALUES (50, 5, 1)")
	done := make(chan error, 1)
	go func() {
		_, err := t2.ExecContext(ctx, "DELETE FROM customer WHERE id = 5")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("parent delete did not wait for the child insert: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	mustExec(t, t1, "COMMIT")
	expectErr(t, <-done, 1451)

	// Concurrency, parent first: the child insert waits for the delete's commit, then fails.
	mustExec(t, a, "INSERT INTO customer VALUES (8, 'Tmp', 'tmp@x.com')")
	mustExec(t, t2, "BEGIN")
	mustExec(t, t2, "DELETE FROM customer WHERE id = 8")
	go func() {
		_, err := t1.ExecContext(ctx, "INSERT INTO orders VALUES (51, 8, 1)")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("child insert did not wait for the parent delete: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	mustExec(t, t2, "COMMIT")
	expectErr(t, <-done, 1452)
}

func TestUpserts(t *testing.T) {
	e := newEnv(t, "bm_upsert", defaultOpts(), []string{
		`CREATE TABLE account (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			email VARCHAR(50) NOT NULL,
			visits INT NOT NULL DEFAULT 0,
			UNIQUE KEY email_uq (email))`,
		`INSERT INTO account VALUES (1, 'ann@x.com', 5), (2, 'bob@x.com', 1)`,
		`CREATE TABLE plain_copy (id INT PRIMARY KEY, email VARCHAR(50), visits INT)`,
	}, "account")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	affected := func(q string, want int64) {
		t.Helper()
		r := mustExec(t, a, q)
		if n, _ := r.RowsAffected(); n != want {
			t.Fatalf("%s: affected %d, want %d", q, n, want)
		}
	}

	// ON DUPLICATE KEY UPDATE on the primary key of an inherited row: 2 = updated.
	affected("INSERT INTO account (id, email, visits) VALUES (1, 'ann@x.com', 0) ON DUPLICATE KEY UPDATE visits = visits + 1", 2)
	// ...on a UNIQUE key (auto-increment id omitted), with VALUES().
	affected("INSERT INTO account (email, visits) VALUES ('BOB@x.com', 10) ON DUPLICATE KEY UPDATE visits = visits + VALUES(visits)", 2)
	// No change: 0. New row: 1, with a generated id.
	affected("INSERT INTO account (id, email, visits) VALUES (1, 'ann@x.com', 0) ON DUPLICATE KEY UPDATE visits = visits", 0)
	r := mustExec(t, a, "INSERT INTO account (email) VALUES ('cy@x.com') ON DUPLICATE KEY UPDATE visits = 99")
	if id, _ := r.LastInsertId(); id < 3 {
		t.Fatalf("generated id %d", id)
	}
	expect(t, rows(t, a, "SELECT email, visits FROM account ORDER BY email"), "ann@x.com|6", "bob@x.com|11", "cy@x.com|0")
	expect(t, rows(t, integ, "SELECT email, visits FROM account ORDER BY email"), "ann@x.com|5", "bob@x.com|1")

	// REPLACE: deletes every conflicting row (PK and UNIQUE), then inserts.
	affected("REPLACE INTO account (id, email, visits) VALUES (1, 'bob@x.com', 7)", 3) // deletes 1 and bob's row
	expect(t, rows(t, a, "SELECT id, email, visits FROM account WHERE email IN ('ann@x.com', 'bob@x.com')"), "1|bob@x.com|7")
	affected("REPLACE INTO account (id, email, visits) VALUES (40, 'new@x.com', 1)", 1)
	affected("REPLACE INTO account (id, email, visits) VALUES (41, 'x41', 1), (41, 'x41b', 2)", 3)
	expect(t, rows(t, a, "SELECT email FROM account WHERE id = 41"), "x41b")

	// INSERT IGNORE skips rows that conflict on the PK or a UNIQUE key.
	affected("INSERT IGNORE INTO account (id, email) VALUES (1, 'other'), (50, 'new@x.com'), (51, 'fresh@x.com')", 1)
	expect(t, rows(t, a, "SHOW WARNINGS"), "Warning|1062|Duplicate entry '1' for key 'account.PRIMARY'",
		"Warning|1062|Duplicate entry 'new@x.com' for key 'account.email_uq'")
	// Rows of one upsert colliding with each other apply one after another.
	affected("INSERT INTO account (id, email, visits) VALUES (180, 'dup@x.com', 1), (181, 'dup@x.com', 1) ON DUPLICATE KEY UPDATE visits = visits + 10", 3)
	expect(t, rows(t, a, "SELECT id, visits FROM account WHERE email = 'dup@x.com'"), "180|11")
	_, errA := a.ExecContext(ctx, "INSERT INTO account (id, email, visits) SELECT id, email, visits FROM plain_copy ON DUPLICATE KEY UPDATE visits = visits + 1")
	expectErr(t, errA, 1052)
	// MySQL 8.0.19 row aliases.
	mustExec(t, a, "INSERT INTO account (id, email, visits) VALUES (50, 'new@x.com', 4) AS new ON DUPLICATE KEY UPDATE visits = new.visits + 1")
	expect(t, rows(t, a, "SELECT visits FROM account WHERE email = 'new@x.com'"), "5")
	mustExec(t, a, "INSERT INTO account (id, email, visits) VALUES (50, 'new@x.com', 7) AS n(i, e, v) ON DUPLICATE KEY UPDATE visits = n.v * 2")
	expect(t, rows(t, a, "SELECT visits FROM account WHERE email = 'new@x.com'"), "14")
	mustExec(t, a, "INSERT INTO account (id, email, visits) SELECT 150, 'warn', CAST('12abc' AS SIGNED)")
	expect(t, rows(t, a, "SHOW WARNINGS"), "Warning|1292|Truncated incorrect INTEGER value: '12abc'")
	_, err0 := a.ExecContext(ctx, "UPDATE account SET other.visits = 1")
	expectErr(t, err0, 1054)

	// Plain INSERT still reports both kinds of duplicates.
	_, err := a.ExecContext(ctx, "INSERT INTO account (email) VALUES ('NEW@x.com')")
	expectErr(t, err, 1062)

	// Non-literal keys are evaluated once; INSERT ... SELECT with explicit keys works.
	mustExec(t, a, "INSERT INTO account (id, email) VALUES (100 + 5, CONCAT('calc', '@x.com'))")
	expect(t, rows(t, a, "SELECT email FROM account WHERE id = 105"), "calc@x.com")
	mustExec(t, e.backend, "INSERT INTO plain_copy VALUES (200, 'p1@x.com', 3), (201, 'p2@x.com', 4)")
	mustExec(t, a, "INSERT INTO account (id, email, visits) SELECT id, email, visits FROM plain_copy")
	_, err = a.ExecContext(ctx, "INSERT INTO account (id, email, visits) SELECT id, email, visits FROM plain_copy")
	expectErr(t, err, 1062)
	affected("INSERT INTO account (id, email, visits) SELECT id, email, 9 FROM plain_copy ON DUPLICATE KEY UPDATE visits = VALUES(visits)", 4)
	expect(t, rows(t, a, "SELECT id, visits FROM account WHERE id >= 200 ORDER BY id"), "200|9", "201|9")
	// From a branched table into itself.
	mustExec(t, a, "INSERT INTO account (id, email, visits) SELECT id + 1000, CONCAT('copy-', email), visits FROM account WHERE id = 1")
	expect(t, rows(t, a, "SELECT email FROM account WHERE id = 1001"), "copy-bob@x.com")

	// ON DUPLICATE KEY UPDATE may move the conflicting row's key.
	affected("INSERT INTO account (id, email, visits) VALUES (1001, 'z', 0) ON DUPLICATE KEY UPDATE id = id + 1000, visits = VALUES(visits) + 5", 2)
	expect(t, rows(t, a, "SELECT id, email, visits FROM account WHERE id IN (1001, 2001)"), "2001|copy-bob@x.com|5")
	affected("INSERT INTO account (id, email, visits) VALUES (3000, 'copy-bob@x.com', 0) ON DUPLICATE KEY UPDATE id = 3001", 2) // via the UNIQUE email
	affected("INSERT INTO account (id, email, visits) VALUES (3002, 'fresh3002', 0) ON DUPLICATE KEY UPDATE id = 1", 1)         // no conflict: inserted
	_, err = a.ExecContext(ctx, "INSERT INTO account (id, email) VALUES (3001, 'q') ON DUPLICATE KEY UPDATE id = 1")
	expectErr(t, err, 1062)
	expect(t, rows(t, a, "SELECT id FROM account WHERE email = 'copy-bob@x.com'"), "3001")
	// A VALUES subquery may not read the target table (1093); PREPARE of an
	// INSERT without a column list.
	_, err = a.ExecContext(ctx, "INSERT INTO account (id, email) VALUES ((SELECT MAX(id) FROM account) + 1, 'x')")
	expectErr(t, err, 1093)
	mustExec(t, a, "PREPARE ins FROM 'INSERT INTO account SELECT id + 7000, CONCAT(email, 7), visits FROM account WHERE id = 1'")
	mustExec(t, a, "EXECUTE ins")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM account WHERE id = 7001"), "1")
	// The update may use the columns of the INSERT's SELECT.
	affected("INSERT INTO account (id, email, visits) SELECT id, email, 0 FROM plain_copy p ON DUPLICATE KEY UPDATE visits = p.visits * 10", 4)
	expect(t, rows(t, a, "SELECT id, visits FROM account WHERE id IN (200, 201) ORDER BY id"), "200|30", "201|40")
	affected("INSERT INTO account (id, email) SELECT id, email FROM plain_copy p WHERE p.id = 200 ON DUPLICATE KEY UPDATE id = p.id + 5000", 2)
	expect(t, rows(t, a, "SELECT id FROM account WHERE id IN (200, 5200)"), "5200")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM account"), "2")
}

func TestMultiTableDML(t *testing.T) {
	e := newEnv(t, "bm_multidml", defaultOpts(), append(append([]string{}, shopSchema...),
		`CREATE TABLE region_note (city VARCHAR(100) PRIMARY KEY, note VARCHAR(50))`,
		`INSERT INTO region_note VALUES ('Amsterdam', 'capital'), ('Delft', 'tiles')`,
	), "customer", "orders")
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	affected := func(q string, want int64) {
		t.Helper()
		r := mustExec(t, a, q)
		if n, _ := r.RowsAffected(); n != want {
			t.Fatalf("%s: affected %d, want %d", q, n, want)
		}
	}

	// UPDATE one branched table from a join with another.
	affected("UPDATE customer c JOIN orders o ON o.customer_id = c.id SET c.city = 'Buyer' WHERE o.amount >= 70", 2)
	expect(t, rows(t, a, "SELECT id FROM customer WHERE city = 'Buyer' ORDER BY id"), "1", "3")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM customer WHERE city = 'Buyer'"), "0")
	// UPDATE two branched tables at once, from an unbranched one.
	affected("UPDATE customer c JOIN orders o ON o.customer_id = c.id JOIN region_note r ON r.city = 'Delft' SET c.name = CONCAT(c.name, '*'), o.amount = o.amount + 1 WHERE c.id = 5", 2)
	expect(t, rows(t, a, "SELECT c.name, o.amount FROM customer c JOIN orders o ON o.customer_id = c.id WHERE c.id = 5"), "Eve*|21")
	// Comma join, unqualified column that only one table has.
	affected("UPDATE customer, orders SET amount = 0 WHERE orders.customer_id = customer.id AND customer.name = 'Carol'", 1)
	// A self-join: the target is written, the other side is read.
	affected("UPDATE customer c JOIN customer d ON d.id = c.id + 1 SET c.city = d.city WHERE c.id = 3", 1)
	expect(t, rows(t, a, "SELECT city FROM customer WHERE id = 3"), "Delft")
	// Unbranched target, branched source: plain read rewrite.
	mustExec(t, a, "UPDATE region_note r JOIN customer c ON c.city = r.city SET r.note = 'has customers'")

	// Multi-table DELETE: tombstones in the branch only.
	affected("DELETE o FROM orders o JOIN customer c ON c.id = o.customer_id WHERE c.name LIKE 'Eve%'", 1)
	affected("DELETE c, o FROM customer c JOIN orders o ON o.customer_id = c.id WHERE c.id = 3", 2)
	affected("DELETE FROM c USING customer c LEFT JOIN orders o ON o.customer_id = c.id WHERE o.id IS NULL AND c.id IN (2, 4)", 2)
	expect(t, rows(t, a, "SELECT id FROM customer ORDER BY id"), "1", "5")
	expect(t, rows(t, a, "SELECT id FROM orders ORDER BY id"), "10", "11")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM customer"), "5")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM orders"), "4")

	_, err := a.ExecContext(context.Background(), "DELETE c, r FROM customer c JOIN region_note r ON r.city = c.city")
	expectErr(t, err, 1235) // branched and unbranched targets together

	// IGNORE turns "Subquery returns more than 1 row" into a skipped row.
	mustExec(t, e.backend, "CREATE TABLE nums (n INT)")
	mustExec(t, e.backend, "INSERT INTO nums VALUES (1), (1), (5)")
	const multi = "c.name <> (SELECT 'zz' FROM nums WHERE nums.n >= c.id)"
	_, err = a.ExecContext(context.Background(), "DELETE c, o FROM customer c JOIN orders o ON o.customer_id = c.id WHERE "+multi)
	expectErr(t, err, 1242)
	affected("DELETE IGNORE c, o FROM customer c JOIN orders o ON o.customer_id = c.id WHERE "+multi, 0)
	affected("UPDATE IGNORE customer c SET name = 'Z' WHERE "+multi, 1) // id 5: one row
	affected("DELETE IGNORE FROM c USING customer c WHERE "+multi, 1)
	expect(t, rows(t, a, "SELECT id, name FROM customer ORDER BY id"), "1|Alice")
	// Subqueries may not read the target table directly (MySQL's 1093).
	_, err = a.ExecContext(context.Background(), "UPDATE customer c SET name = 'x' WHERE c.id IN (SELECT id FROM customer)")
	expectErr(t, err, 1093)
	_, err = a.ExecContext(context.Background(), "DELETE c FROM customer c WHERE c.id IN (SELECT id FROM customer)")
	expectErr(t, err, 1093)
	affected("UPDATE customer c SET name = 'Alice' WHERE c.id IN (SELECT id FROM (SELECT id FROM customer) d)", 0)

	// INSERT ... SELECT with an omitted AUTO_INCREMENT key and repeated column names.
	affected("INSERT INTO customer (name, city) SELECT c1.name, c2.name FROM customer c1, customer c2 WHERE c1.id = 1 AND c2.id = 1", 1)
	// Moving keys of one target, with values from the joined table.
	affected("UPDATE orders o JOIN customer c ON o.customer_id = c.id SET o.id = o.id + c.id * 100 WHERE c.name = 'Alice'", 2)
	expect(t, rows(t, a, "SELECT id FROM orders ORDER BY id"), "110", "111")
	_, err = a.ExecContext(context.Background(), "UPDATE orders o, customer c SET o.id = 1, c.name = 'x' WHERE o.customer_id = c.id")
	expectErr(t, err, 1235)
}

func TestSchemaChanges(t *testing.T) {
	e := newEnv(t, "bm_ddl", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	mustExec(t, a, "UPDATE customer SET city = 'Branch' WHERE id = 1")

	// Indexes with a prefix of a primary-key column.
	mustExec(t, e.backend, "CREATE TABLE pfx (code VARCHAR(20) NOT NULL, n INT, PRIMARY KEY (code), KEY k (code(4), n))")
	mustExec(t, integ, "BRANCH MANAGE pfx")
	mustExec(t, integ, "ALTER TABLE pfx DROP INDEX k, ADD INDEX (code(3), n)")
	mustExec(t, a, "INSERT INTO pfx VALUES ('abcdef', 1)")
	expect(t, rows(t, a, "SELECT n FROM pfx WHERE code = 'abcdef'"), "1")
	// Unnamed indexes are named like MySQL names them.
	mustExec(t, integ, "ALTER TABLE pfx ADD INDEX (n), ADD INDEX (n)")
	mustExec(t, integ, "ALTER TABLE pfx DROP INDEX code, DROP INDEX n, DROP INDEX n_2")

	// Columns: the schema is shared, data stays per branch.
	mustExec(t, integ, "ALTER TABLE customer ADD COLUMN phone VARCHAR(20) NULL AFTER name")
	expect(t, columns(t, a, "SELECT * FROM customer"), "id", "name", "phone", "city")
	mustExec(t, a, "UPDATE customer SET phone = '111' WHERE id = 1")
	expect(t, rows(t, a, "SELECT phone, city FROM customer WHERE id = 1"), "111|Branch")
	expect(t, rows(t, integ, "SELECT phone, city FROM customer WHERE id = 1"), "NULL|Amsterdam")
	mustExec(t, integ, "ALTER TABLE customer MODIFY COLUMN city VARCHAR(200) NOT NULL")
	mustExec(t, integ, "ALTER TABLE customer RENAME COLUMN name TO full_name")
	expect(t, rows(t, a, "SELECT full_name FROM customer WHERE id = 2"), "Bob")

	// Indexes get the branch-prefixed layout.
	mustExec(t, integ, "ALTER TABLE customer ADD INDEX by_phone (phone)")
	mustExec(t, integ, "CREATE INDEX by_name ON customer (full_name, city)")
	expect(t, rows(t, e.backend, "SELECT COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'bm_ddl' AND TABLE_NAME = 'customer' AND INDEX_NAME = 'by_name' ORDER BY SEQ_IN_INDEX"),
		"branch_id", "full_name", "city", "id", "revision")
	mustExec(t, integ, "DROP INDEX by_name ON customer")

	// UNIQUE: validated against every branch's visible rows first.
	mustExec(t, a, "UPDATE customer SET phone = '111' WHERE id = 2") // a duplicate only branch A sees
	_, err := integ.ExecContext(ctx, "ALTER TABLE customer ADD UNIQUE KEY phone_uq (phone)")
	expectErr(t, err, 1062)
	if !strings.Contains(err.Error(), "branch 'A'") {
		t.Fatalf("error should name the branch: %v", err)
	}
	mustExec(t, a, "UPDATE customer SET phone = '112' WHERE id = 1")
	mustExec(t, integ, "ALTER TABLE customer ADD UNIQUE KEY phone_uq (phone)")
	_, err = a.ExecContext(ctx, "INSERT INTO customer (full_name, phone, city) VALUES ('Dup', '112', 'x')")
	expectErr(t, err, 1062)
	_, err = integ.ExecContext(ctx, "ALTER TABLE customer DROP COLUMN phone")
	expectErr(t, err, 1235) // part of a UNIQUE key
	mustExec(t, integ, "ALTER TABLE customer DROP INDEX phone_uq")
	mustExec(t, a, "INSERT INTO customer (full_name, phone, city) VALUES ('Dup', '112', 'x')")
	mustExec(t, integ, "ALTER TABLE customer DROP COLUMN phone")
	expect(t, columns(t, a, "SELECT * FROM customer"), "id", "full_name", "city")

	// RENAME TABLE keeps every branch's data.
	mustExec(t, integ, "RENAME TABLE orders TO purchase")
	mustExec(t, a, "UPDATE purchase SET amount = 1 WHERE id = 10")
	expect(t, rows(t, a, "SELECT amount FROM purchase WHERE id = 10"), "1")
	expect(t, rows(t, integ, "SELECT amount FROM purchase WHERE id = 10"), "100")
	mustExec(t, integ, "ALTER TABLE purchase RENAME TO orders, COMMENT = 'orders'")
	expect(t, rows(t, a, "SELECT amount FROM orders WHERE id = 10"), "1")
	expect(t, rows(t, integ, "BRANCH TABLES"), "customer|1|id|id", "orders|2|id|NULL", "pfx|3|code|NULL")
}

func TestIntrospection(t *testing.T) {
	e := newEnv(t, "bm_intro", defaultOpts(), []string{
		`CREATE TABLE customer (id INT NOT NULL AUTO_INCREMENT, name VARCHAR(50) NOT NULL, email VARCHAR(80) NOT NULL,
			city VARCHAR(40) NULL, PRIMARY KEY (id), UNIQUE KEY email_uq (email), KEY by_city (city, name(10)))`,
		`CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL,
			CONSTRAINT fk_cust FOREIGN KEY (customer_id) REFERENCES customer (id))`,
	})
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH MANAGE customer orders")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")

	expect(t, rows(t, a, "SHOW COLUMNS FROM customer"),
		"id|int|NO|PRI|NULL|auto_increment", "name|varchar(50)|NO||NULL|", "email|varchar(80)|NO|UNI|NULL|", "city|varchar(40)|YES|MUL|NULL|")
	expect(t, columns(t, a, "DESCRIBE customer"), "Field", "Type", "Null", "Key", "Default", "Extra")
	expect(t, rows(t, a, "SELECT Field FROM (SELECT 1) x JOIN (SELECT 'via-select' AS Field) y"), "via-select")
	if got := rows(t, a, "DESCRIBE customer"); len(got) != 4 {
		t.Fatalf("DESCRIBE: %q", got)
	}

	var idx []string
	for _, r := range rows(t, a, "SHOW INDEX FROM customer") {
		f := strings.Split(r, "|")
		idx = append(idx, f[2]+"|"+f[3]+"|"+f[4]+"|"+f[1]) // name|seq|column|non_unique
	}
	expectSet(t, idx, "PRIMARY|1|id|0", "email_uq|1|email|0", "by_city|1|city|1", "by_city|2|name|1")

	ddl := rows(t, a, "SHOW CREATE TABLE customer")[0]
	for _, want := range []string{"PRIMARY KEY (`id`)", "UNIQUE KEY `email_uq` (`email`)", "KEY `by_city` (`city`,`name`(10))"} {
		if !strings.Contains(ddl, want) {
			t.Fatalf("SHOW CREATE TABLE lacks %q:\n%s", want, ddl)
		}
	}
	if strings.Contains(ddl, "branch_id") || strings.Contains(ddl, "_bm_") || strings.Contains(ddl, "revision") {
		t.Fatalf("SHOW CREATE TABLE exposes internals:\n%s", ddl)
	}
	oddl := rows(t, a, "SHOW CREATE TABLE orders")[0]
	if !strings.Contains(oddl, "CONSTRAINT `fk_cust` FOREIGN KEY (`customer_id`) REFERENCES `customer` (`id`)") {
		t.Fatalf("SHOW CREATE TABLE lacks the foreign key:\n%s", oddl)
	}
	// The DDL is valid: it recreates the original table.
	mustExec(t, e.backend, "CREATE DATABASE IF NOT EXISTS bm_intro_copy")
	mustExec(t, e.backend, "DROP TABLE IF EXISTS bm_intro_copy.customer")
	mustExec(t, e.backend, "USE bm_intro_copy")
	mustExec(t, e.backend, strings.SplitN(ddl, "|", 2)[1])
	mustExec(t, e.backend, "USE bm_intro")

	expect(t, rows(t, a, "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'customer' ORDER BY ORDINAL_POSITION"),
		"id", "name", "email", "city")
	expect(t, rows(t, a, "SELECT INDEX_NAME, COLUMN_NAME, SEQ_IN_INDEX, NON_UNIQUE FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'customer' ORDER BY INDEX_NAME, SEQ_IN_INDEX"),
		"by_city|city|1|1", "by_city|name|2|1", "email_uq|email|1|0", "PRIMARY|id|1|0")
	expect(t, rows(t, a, "SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN ('customer', 'orders') ORDER BY TABLE_NAME, CONSTRAINT_NAME"),
		"email_uq|email|NULL", "PRIMARY|id|NULL", "fk_cust|customer_id|customer", "PRIMARY|id|NULL")
	expect(t, rows(t, a, "SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN ('customer', 'orders') ORDER BY TABLE_NAME, CONSTRAINT_NAME"),
		"email_uq|UNIQUE", "PRIMARY|PRIMARY KEY", "fk_cust|FOREIGN KEY", "PRIMARY|PRIMARY KEY")
	expect(t, rows(t, a, "SELECT CONSTRAINT_NAME, UNIQUE_CONSTRAINT_NAME, REFERENCED_TABLE_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = DATABASE()"),
		"fk_cust|PRIMARY|customer")
}

func TestRepeatableRead(t *testing.T) {
	e := newEnv(t, "bm_rr", defaultOpts(), shopSchema, "customer", "orders")
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	t1, t2 := e.conn(t, "A"), e.conn(t, "A")

	// MySQL's default level, reported as the application expects.
	expect(t, rows(t, t1, "SELECT @@transaction_isolation"), "REPEATABLE-READ")

	// Consistent reads see the snapshot of the first read...
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 1"), "Amsterdam")
	mustExec(t, t2, "UPDATE customer SET city = 'Rotterdam' WHERE id = 1")
	mustExec(t, t2, "INSERT INTO customer (id, name, city) VALUES (70, 'New', 'Amsterdam')")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 1"), "Amsterdam")
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer WHERE city = 'Amsterdam'"), "3") // no phantom
	// ...locking reads and writes see the latest committed state (InnoDB's
	// current read), and the transaction then sees its own change.
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 1 FOR UPDATE"), "Rotterdam")
	mustExec(t, t1, "UPDATE customer SET name = CONCAT(name, '!') WHERE id = 1")
	expect(t, rows(t, t1, "SELECT name, city FROM customer WHERE id = 1"), "Alice!|Rotterdam")
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer WHERE city = 'Amsterdam'"), "2") // id 1 is its own row now
	mustExec(t, t1, "COMMIT")
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer WHERE city = 'Amsterdam'"), "3")

	// Lost updates stay impossible: writes read the latest committed value.
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT amount FROM orders WHERE id = 10"), "100")
	mustExec(t, t2, "UPDATE orders SET amount = amount + 1 WHERE id = 10")
	mustExec(t, t1, "UPDATE orders SET amount = amount + 10 WHERE id = 10")
	mustExec(t, t1, "COMMIT")
	expect(t, rows(t, t2, "SELECT amount FROM orders WHERE id = 10"), "111")

	// WITH CONSISTENT SNAPSHOT pins at BEGIN.
	mustExec(t, t1, "START TRANSACTION WITH CONSISTENT SNAPSHOT")
	mustExec(t, t2, "UPDATE customer SET city = 'Later' WHERE id = 2")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 2"), "Amsterdam")
	mustExec(t, t1, "COMMIT")

	// READ COMMITTED: each read sees the latest committed state.
	mustExec(t, t1, "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
	expect(t, rows(t, t1, "SELECT @@transaction_isolation"), "READ-COMMITTED")
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 3"), "Utrecht")
	mustExec(t, t2, "UPDATE customer SET city = 'Changed' WHERE id = 3")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 3"), "Changed")
	mustExec(t, t1, "COMMIT")

	// One-shot SET TRANSACTION applies to the next transaction only.
	mustExec(t, t1, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
	mustExec(t, t1, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 4"), "Delft")
	mustExec(t, t2, "UPDATE customer SET city = 'Once' WHERE id = 4")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 4"), "Once")
	mustExec(t, t1, "COMMIT")
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 4"), "Once")
	mustExec(t, t2, "UPDATE customer SET city = 'Twice' WHERE id = 4")
	expect(t, rows(t, t1, "SELECT city FROM customer WHERE id = 4"), "Once")
	mustExec(t, t1, "COMMIT")

}

func TestSerializable(t *testing.T) {
	e := newEnv(t, "bm_serial", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	t1, t2, t3 := e.conn(t, "A"), e.conn(t, "A"), e.conn(t, "A")
	for _, c := range []*sql.Conn{t1, t2} {
		mustExec(t, c, "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE")
	}
	expect(t, rows(t, t1, "SELECT @@transaction_isolation"), "SERIALIZABLE")
	run := func(c *sql.Conn, q string) chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := c.ExecContext(ctx, q)
			ch <- err
		}()
		return ch
	}
	waits := func(ch chan error) bool {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			return false
		case <-time.After(600 * time.Millisecond):
			return true
		}
	}

	// A plain read inside a transaction locks what it read: a writer of
	// those rows waits for the reader's commit.
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT id FROM customer WHERE city = 'Amsterdam'"), "1", "2", "5")
	ins := run(t3, "INSERT INTO customer (id, name, city) VALUES (90, 'Phantom', 'Amsterdam')")
	if !waits(ins) {
		t.Fatal("insert into a range read under SERIALIZABLE did not wait")
	}
	mustExec(t, t1, "COMMIT")
	if err := <-ins; err != nil {
		t.Fatal(err)
	}

	// Joins and aggregates lock the tables they read.
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer c JOIN orders o ON o.customer_id = c.id"), "4")
	up := run(t3, "UPDATE orders SET amount = amount + 1 WHERE id = 10")
	if !waits(up) {
		t.Fatal("update of a table read under SERIALIZABLE did not wait")
	}
	mustExec(t, t1, "COMMIT")
	if err := <-up; err != nil {
		t.Fatal(err)
	}

	// Write skew is impossible: both read the range, both insert into it;
	// one of them is chosen as the deadlock victim.
	mustExec(t, t1, "BEGIN")
	mustExec(t, t2, "BEGIN")
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer WHERE city = 'Delft'"), "1")
	expect(t, rows(t, t2, "SELECT COUNT(*) FROM customer WHERE city = 'Delft'"), "1")
	a := run(t1, "INSERT INTO customer (id, name, city) VALUES (91, 'One', 'Delft')")
	time.Sleep(300 * time.Millisecond)
	_, errB := t2.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (92, 'Two', 'Delft')")
	errA := <-a
	if (errA == nil) == (errB == nil) {
		t.Fatalf("want exactly one deadlock victim, got %v / %v", errA, errB)
	}
	if errA != nil {
		expectErr(t, errA, 1213)
		mustExec(t, t2, "COMMIT")
		_, _ = t1.ExecContext(ctx, "ROLLBACK")
	} else {
		expectErr(t, errB, 1213)
		mustExec(t, t1, "COMMIT")
		_, _ = t2.ExecContext(ctx, "ROLLBACK")
	}
	expect(t, rows(t, t3, "SELECT COUNT(*) FROM customer WHERE city = 'Delft'"), "2")

	// Outside a transaction (autocommit) reads stay non-locking.
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer"), "7")
}

func TestCascadingForeignKeys(t *testing.T) {
	e := newEnv(t, "bm_cascade", defaultOpts(), []string{
		`CREATE TABLE author (id INT PRIMARY KEY, name VARCHAR(20))`,
		`CREATE TABLE book (id INT PRIMARY KEY, author_id INT NOT NULL,
			FOREIGN KEY fk_author (author_id) REFERENCES author (id) ON DELETE CASCADE)`,
		`CREATE TABLE chapter (id INT PRIMARY KEY, book_id INT NOT NULL,
			CONSTRAINT fk_book FOREIGN KEY (book_id) REFERENCES book (id) ON DELETE CASCADE)`,
		`CREATE TABLE review (id INT PRIMARY KEY, book_id INT NULL,
			CONSTRAINT fk_review FOREIGN KEY (book_id) REFERENCES book (id) ON DELETE SET NULL)`,
		`CREATE TABLE quote (id INT PRIMARY KEY, chapter_id INT NOT NULL,
			CONSTRAINT fk_quote FOREIGN KEY (chapter_id) REFERENCES chapter (id))`,
		`CREATE TABLE node (id INT PRIMARY KEY, parent_id INT NULL,
			CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES node (id) ON DELETE CASCADE)`,
		`INSERT INTO author VALUES (1, 'Ann'), (2, 'Bob')`,
		`INSERT INTO book VALUES (10, 1), (11, 1), (12, 2)`,
		`INSERT INTO chapter VALUES (100, 10), (101, 10), (102, 11), (103, 12)`,
		`INSERT INTO review VALUES (1000, 10), (1001, 12)`,
		`INSERT INTO quote VALUES (5000, 103)`,
		`INSERT INTO node VALUES (1, NULL), (2, 1), (3, 2), (4, 1), (5, NULL)`,
	})
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH MANAGE author book chapter review quote node")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")

	// Deleting Ann cascades to her books and their chapters; reviews lose the book.
	r := mustExec(t, a, "DELETE FROM author WHERE id = 1")
	if n, _ := r.RowsAffected(); n != 1 {
		t.Fatalf("affected %d (cascaded rows are not counted)", n)
	}
	expect(t, rows(t, a, "SELECT id FROM book"), "12")
	expect(t, rows(t, a, "SELECT id FROM chapter"), "103")
	expect(t, rows(t, a, "SELECT id, book_id FROM review ORDER BY id"), "1000|NULL", "1001|12")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM chapter"), "4") // the root is untouched

	// A RESTRICT deeper in the cascade blocks the whole statement.
	_, err := a.ExecContext(context.Background(), "DELETE FROM author WHERE id = 2")
	expectErr(t, err, 1451)
	expect(t, rows(t, a, "SELECT COUNT(*) FROM book WHERE author_id = 2"), "1")
	mustExec(t, a, "DELETE FROM quote")
	mustExec(t, a, "DELETE FROM author WHERE id = 2")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM chapter"), "0")

	// A self-referencing tree is removed subtree by subtree.
	mustExec(t, a, "DELETE FROM node WHERE id = 1")
	expect(t, rows(t, a, "SELECT id FROM node"), "5")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM node"), "5")
}

func TestLogicalViews(t *testing.T) {
	e := newEnv(t, "bm_views", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "CREATE VIEW big_spenders AS SELECT c.id, c.name, SUM(o.amount) AS total FROM customer c JOIN orders o ON o.customer_id = c.id GROUP BY c.id, c.name")
	mustExec(t, integ, "CREATE VIEW top_name (who) AS SELECT name FROM big_spenders WHERE total >= 100") // a view over a view
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	mustExec(t, a, "UPDATE orders SET amount = 500 WHERE id = 12")

	// Each branch sees the view over its own data.
	expect(t, rows(t, a, "SELECT name, total FROM big_spenders ORDER BY id"), "Alice|150", "Carol|500", "Eve|20")
	expect(t, rows(t, integ, "SELECT name, total FROM big_spenders ORDER BY id"), "Alice|150", "Carol|70", "Eve|20")
	expect(t, rows(t, a, "SELECT who FROM top_name ORDER BY who"), "Alice", "Carol")
	expect(t, rows(t, integ, "SELECT who FROM top_name ORDER BY who"), "Alice")
	expect(t, rows(t, a, "SELECT b.name, c.city FROM big_spenders b JOIN customer c ON c.id = b.id WHERE b.total > 100 ORDER BY b.name"), "Alice|Amsterdam", "Carol|Utrecht")

	// Tools still see the view, with its original definition.
	expect(t, columns(t, a, "SELECT * FROM big_spenders"), "id", "name", "total")
	if got := rows(t, a, "SHOW FULL TABLES WHERE Table_type = 'VIEW'"); len(got) != 2 {
		t.Fatalf("SHOW FULL TABLES: %q", got)
	}
	def := rows(t, a, "SHOW CREATE VIEW big_spenders")[0]
	if !strings.Contains(def, "VIEW `big_spenders` AS SELECT `c`.`id`") || strings.Contains(def, "branch_id") {
		t.Fatalf("SHOW CREATE VIEW: %s", def)
	}

	// Aggregating views are not updatable (MySQL's error, naming the view).
	_, err := a.ExecContext(ctx, "UPDATE big_spenders SET name = 'x'")
	expectErr(t, err, 1288)
	if !strings.Contains(err.Error(), "big_spenders") {
		t.Fatalf("error should name the view: %v", err)
	}
	// Merge views are: writes go to the base table, within the view's WHERE, in the branch.
	mustExec(t, integ, "CREATE VIEW amsterdam AS SELECT * FROM customer WHERE city = 'Amsterdam'")
	r := mustExec(t, a, "UPDATE amsterdam SET name = CONCAT(name, '!')")
	if n, _ := r.RowsAffected(); n != 3 {
		t.Fatalf("view update affected %d", n)
	}
	mustExec(t, a, "UPDATE amsterdam AS x NATURAL JOIN amsterdam AS y SET x.city = 'Amsterdam' WHERE x.id = 5")
	mustExec(t, a, "DELETE FROM amsterdam WHERE id = 5")
	mustExec(t, a, "INSERT INTO amsterdam (id, name, city) VALUES (60, 'ViaView', 'Amsterdam')")
	expect(t, rows(t, a, "SELECT id, name FROM amsterdam ORDER BY id"), "1|Alice!", "2|Bob!", "60|ViaView")
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 3"), "Carol") // outside the view: untouched
	expect(t, rows(t, integ, "SELECT id, name FROM amsterdam ORDER BY id"), "1|Alice", "2|Bob", "5|Eve")
	mustExec(t, integ, "DROP VIEW amsterdam")

	mustExec(t, integ, "CREATE OR REPLACE VIEW top_name (who) AS SELECT name FROM big_spenders WHERE total < 100")
	expectSet(t, rows(t, integ, "SELECT who FROM top_name"), "Carol", "Eve") // (Eve was deleted in A above)
	mustExec(t, integ, "DROP VIEW top_name, big_spenders")
	_, err = a.ExecContext(ctx, "SELECT * FROM big_spenders")
	expectErr(t, err, 1146)

	// INSERT ... SELECT between merge views with subqueries; EXPLAIN of it.
	mustExec(t, a, "CREATE VIEW few AS SELECT * FROM orders WHERE customer_id IN (SELECT id FROM customer WHERE city = 'Utrecht')")
	mustExec(t, a, "CREATE VIEW cheap AS SELECT * FROM orders WHERE amount < 60")
	if len(rows(t, a, "EXPLAIN INSERT INTO few SELECT id + 100, 3, amount FROM cheap")) == 0 {
		t.Fatal("EXPLAIN printed no plan")
	}
	mustExec(t, a, "INSERT INTO few SELECT id + 100, 3, amount FROM cheap")
	expect(t, rows(t, a, "SELECT id, amount FROM few ORDER BY id"), "12|500", "111|50", "113|20")

	// Views that rename and compute columns: renamed ones are writable,
	// computed ones are not (1348), INSERT without a column list needs all (1471).
	mustExec(t, a, "CREATE VIEW renamed (cid, label, town, plus1) AS SELECT id, name, city, id + 1 FROM customer WHERE city = 'Utrecht'")
	mustExec(t, a, "INSERT INTO renamed (cid, label, town) VALUES (77, 'Viewed', 'Utrecht')")
	mustExec(t, a, "UPDATE renamed SET label = CONCAT(label, '*') WHERE plus1 = 78")
	expect(t, rows(t, a, "SELECT name, city FROM customer WHERE id = 77"), "Viewed*|Utrecht")
	expect(t, rows(t, a, "SELECT label, plus1 FROM renamed WHERE cid = 77"), "Viewed*|78")
	_, err = a.ExecContext(ctx, "UPDATE renamed SET plus1 = 5")
	expectErr(t, err, 1348)
	_, err = a.ExecContext(ctx, "INSERT INTO renamed VALUES (78, 'x', 'Utrecht', 79)")
	expectErr(t, err, 1471)
	// ...in multi-table UPDATEs too.
	mustExec(t, a, "UPDATE renamed r JOIN orders o ON o.customer_id = r.cid SET r.label = CONCAT(r.label, '+') WHERE o.id = 12")
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 3"), "Carol+")
	_, err = a.ExecContext(ctx, "UPDATE renamed r JOIN orders o ON o.customer_id = r.cid SET r.plus1 = 1")
	expectErr(t, err, 1348)
	// A column list renaming SELECT *.
	mustExec(t, a, "CREATE VIEW starred (x, y, z) AS SELECT * FROM orders")
	expect(t, columns(t, a, "SELECT * FROM starred"), "x", "y", "z")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM starred WHERE x = 12"), "1")
	// INSERT into a join view whose columns all come from one table.
	mustExec(t, a, "CREATE VIEW cust_orders AS SELECT o.id, o.customer_id, o.amount FROM orders o JOIN customer c ON c.id = o.customer_id")
	mustExec(t, a, "INSERT INTO cust_orders (id, customer_id, amount) VALUES (500, 1, 9)")
	if len(rows(t, a, "EXPLAIN INSERT INTO cust_orders VALUES (501, 1, 9)")) == 0 {
		t.Fatal("no plan")
	}
	expect(t, rows(t, a, "SELECT amount FROM orders WHERE id = 500"), "9")
	mustExec(t, a, "CREATE ALGORITHM=TEMPTABLE VIEW tmpv AS SELECT * FROM customer")
	_, err = a.ExecContext(ctx, "UPDATE tmpv SET name = 'x'")
	expectErr(t, err, 1288)
	mustExec(t, a, "CREATE VIEW checked AS SELECT * FROM customer WHERE city = 'Utrecht' WITH CHECK OPTION")
	_, err = a.ExecContext(ctx, "UPDATE checked SET city = 'Delft'")
	expectErr(t, err, 1235) // refused rather than written without the check
	r = mustExec(t, a, "DELETE FROM renamed WHERE label LIKE 'Viewed%'")
	if n, _ := r.RowsAffected(); n != 1 {
		t.Fatalf("DELETE through a renaming view: %d rows", n)
	}
}

func TestRangeLocks(t *testing.T) {
	e := newEnv(t, "bm_range", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	mustExec(t, integ, "BRANCH CREATE B")
	t1, t2, other := e.conn(t, "A"), e.conn(t, "A"), e.conn(t, "B")

	// run executes q on c in the background and reports when it finished.
	run := func(c *sql.Conn, q string) chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := c.ExecContext(ctx, q)
			ch <- err
		}()
		return ch
	}
	blocked := func(ch chan error) bool {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			return false
		case <-time.After(600 * time.Millisecond):
			return true
		}
	}

	// A range FOR UPDATE blocks inserts into the range (no phantoms)...
	mustExec(t, t1, "BEGIN")
	expect(t, rows(t, t1, "SELECT id FROM customer WHERE city = 'Amsterdam' FOR UPDATE"), "1", "2", "5")
	ins := run(t2, "INSERT INTO customer (id, name, city) VALUES (80, 'Phantom', 'Amsterdam')")
	if !blocked(ins) {
		t.Fatal("insert into a locked range did not wait")
	}
	// ...and updates moving a row into it, but not writes outside it or in
	// another branch.
	mustExec(t, other, "INSERT INTO customer (id, name, city) VALUES (80, 'OtherBranch', 'Amsterdam')")
	t3 := e.conn(t, "A")
	mustExec(t, t3, "INSERT INTO customer (id, name, city) VALUES (81, 'Outside', 'Delft')")
	mv := run(t3, "UPDATE customer SET city = 'Amsterdam' WHERE id = 81")
	if !blocked(mv) {
		t.Fatal("update into a locked range did not wait")
	}
	expect(t, rows(t, t1, "SELECT id FROM customer WHERE city = 'Amsterdam' FOR UPDATE"), "1", "2", "5") // still no phantom
	mustExec(t, t1, "COMMIT")
	if err := <-ins; err != nil {
		t.Fatal(err)
	}
	if err := <-mv; err != nil {
		t.Fatal(err)
	}
	expect(t, rows(t, t1, "SELECT COUNT(*) FROM customer WHERE city = 'Amsterdam'"), "5")

	// A range UPDATE in a transaction locks its range too.
	mustExec(t, t1, "BEGIN")
	mustExec(t, t1, "UPDATE customer SET name = UPPER(name) WHERE city = 'Utrecht'")
	ins = run(t2, "INSERT INTO customer (id, name, city) VALUES (82, 'Late', 'Utrecht')")
	if !blocked(ins) {
		t.Fatal("insert into an updated range did not wait")
	}
	mustExec(t, t1, "COMMIT")
	if err := <-ins; err != nil {
		t.Fatal(err)
	}

	// The lock holder waits for uncommitted rows that match.
	mustExec(t, t2, "BEGIN")
	mustExec(t, t2, "INSERT INTO customer (id, name, city) VALUES (83, 'Pending', 'Zwolle')")
	mustExec(t, t1, "BEGIN")
	sel := make(chan []string, 1)
	go func() { sel <- rows(t, t1, "SELECT id FROM customer WHERE city = 'Zwolle' FOR UPDATE") }()
	select {
	case got := <-sel:
		t.Fatalf("locking read did not wait for the uncommitted insert: %q", got)
	case <-time.After(600 * time.Millisecond):
	}
	mustExec(t, t2, "COMMIT")
	expect(t, <-sel, "83")
	mustExec(t, t1, "COMMIT")

	// READ COMMITTED takes no range locks, as in InnoDB.
	mustExec(t, t1, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
	mustExec(t, t1, "BEGIN")
	rows(t, t1, "SELECT id FROM customer WHERE city = 'Delft' FOR UPDATE")
	mustExec(t, t2, "INSERT INTO customer (id, name, city) VALUES (84, 'Free', 'Delft')")
	mustExec(t, t1, "COMMIT")

	// Lock wait timeout: the statement fails, the transaction goes on.
	mustExec(t, t1, "BEGIN")
	rows(t, t1, "SELECT id FROM customer WHERE city = 'Gouda' FOR UPDATE")
	mustExec(t, t2, "SET SESSION innodb_lock_wait_timeout = 1")
	mustExec(t, t2, "BEGIN")
	mustExec(t, t2, "INSERT INTO customer (id, name, city) VALUES (85, 'Before', 'Leiden')")
	_, err := t2.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (86, 'Waits', 'Gouda')")
	expectErr(t, err, 1205)
	mustExec(t, t2, "COMMIT")
	expect(t, rows(t, t2, "SELECT id FROM customer WHERE id IN (85, 86)"), "85")
	mustExec(t, t1, "COMMIT")

	// Two range holders inserting into each other's ranges: a deadlock.
	mustExec(t, t1, "BEGIN")
	mustExec(t, t2, "BEGIN")
	rows(t, t1, "SELECT id FROM customer WHERE city = 'Ede' FOR UPDATE")
	rows(t, t2, "SELECT id FROM customer WHERE city = 'Oss' FOR UPDATE")
	w1 := run(t1, "INSERT INTO customer (id, name, city) VALUES (90, 'x', 'Oss')")
	time.Sleep(200 * time.Millisecond)
	_, err2 := t2.ExecContext(ctx, "INSERT INTO customer (id, name, city) VALUES (91, 'y', 'Ede')")
	expectErr(t, err2, 1213) // the second waiter closes the cycle
	if err := <-w1; err != nil {
		t.Fatal(err)
	}
	mustExec(t, t1, "COMMIT")

	// Multi-table UPDATE/DELETE lock their target tables in the branch.
	mustExec(t, t1, "BEGIN")
	mustExec(t, t1, "UPDATE customer c JOIN orders o ON o.customer_id = c.id SET c.name = 'Buyer' WHERE o.amount > 1000")
	ins = run(t2, "INSERT INTO customer (id, name, city) VALUES (95, 'Phantom', 'Gouda')")
	if !blocked(ins) {
		t.Fatal("insert into a table locked by a multi-table UPDATE did not wait")
	}
	mustExec(t, t1, "COMMIT")
	if err := <-ins; err != nil {
		t.Fatal(err)
	}
}

func TestSQLPreparedAndCreateVariants(t *testing.T) {
	e := newEnv(t, "bm_sqlprep", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")

	// PREPARE / EXECUTE go through the branch.
	mustExec(t, a, "PREPARE upd FROM 'UPDATE customer SET city = ? WHERE id = ?'")
	mustExec(t, a, "SET @c = 'Prepared', @i = 1")
	mustExec(t, a, "EXECUTE upd USING @c, @i")
	mustExec(t, a, "SET @q = 'SELECT city FROM customer WHERE id = ?'")
	mustExec(t, a, "PREPARE sel FROM @q")
	expect(t, rows(t, a, "EXECUTE sel USING @i"), "Prepared")
	expect(t, rows(t, integ, "SELECT city FROM customer WHERE id = 1"), "Amsterdam")
	_, err := a.ExecContext(ctx, "EXECUTE sel")
	expectErr(t, err, 1210)
	mustExec(t, a, "DEALLOCATE PREPARE sel")
	_, err = a.ExecContext(ctx, "EXECUTE sel USING @i")
	expectErr(t, err, 1243)

	// CREATE TABLE ... LIKE copies the application's definition.
	mustExec(t, integ, "CREATE TABLE customer_copy LIKE customer")
	expect(t, columns(t, e.backend, "SELECT * FROM customer_copy"), "id", "name", "city")
	mustExec(t, integ, "CREATE UNIQUE INDEX city_name ON customer (city, name)") // PK column after a listed one

	// A new table with a foreign key to a branched table is branched itself.
	mustExec(t, integ, "CREATE TABLE note (id INT PRIMARY KEY, customer_id INT, txt VARCHAR(20), FOREIGN KEY (customer_id) REFERENCES customer (id) ON DELETE CASCADE)")
	mustExec(t, integ, "INSERT INTO note VALUES (1, 2, 'hi')")
	mustExec(t, integ, "BRANCH CREATE B")
	b := e.conn(t, "B")
	_, err = b.ExecContext(ctx, "INSERT INTO note VALUES (2, 99, 'orphan')")
	expectErr(t, err, 1452)
	mustExec(t, b, "DELETE FROM customer WHERE id = 2")
	expect(t, rows(t, b, "SELECT COUNT(*) FROM note"), "0")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM note"), "1")

	// autocommit = 0 with a passthrough statement before a write.
	mustExec(t, a, "SET autocommit = 0")
	rows(t, a, "EXPLAIN SELECT 1")
	mustExec(t, a, "UPDATE customer SET name = 'AC0' WHERE id = 3")
	mustExec(t, a, "COMMIT")
	mustExec(t, a, "SET autocommit = 1")
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 3"), "AC0")
}

func TestPrepareMetadata(t *testing.T) {
	e := newEnv(t, "bm_prepmeta", defaultOpts(), shopSchema, "customer", "orders")
	c, err := gmclient.Connect(e.addr, "app", "secret", e.db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	st, err := c.Prepare("SELECT c.id, c.name, COUNT(o.id) AS n FROM customer c LEFT JOIN orders o ON o.customer_id = c.id WHERE c.city = ? GROUP BY c.id, c.name")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.ParamNum() != 1 || st.ColumnNum() != 3 {
		t.Fatalf("params %d, columns %d", st.ParamNum(), st.ColumnNum())
	}
	var names []string
	for _, raw := range st.RawColumnFields {
		f := &gmmysql.Field{}
		if err := f.Parse(raw); err != nil {
			t.Fatal(err)
		}
		names = append(names, string(f.Name)+"/"+string(f.OrgTable))
	}
	expect(t, names, "id/customer", "name/customer", "n/")
	r, err := st.Execute("Amsterdam")
	if err != nil {
		t.Fatal(err)
	}
	if r.RowNumber() != 3 {
		t.Fatalf("rows %d", r.RowNumber())
	}
}

func TestCatalogSyncAndLockPurge(t *testing.T) {
	e := newEnv(t, "bm_sync", defaultOpts(), shopSchema, "customer")
	cfg := backendDSN(t)
	// A second proxy process on the same database.
	p2, err := proxy.New(proxy.Config{BackendAddr: cfg.Addr, BackendUser: cfg.User, BackendPassword: cfg.Passwd,
		BackendDB: e.db, Users: map[string]string{"app": "secret"}, LockPurgeInterval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go p2.Serve(ln)
	e2 := &env{db: e.db, addr: ln.Addr().String(), backend: e.backend}
	c1, c2 := e.conn(t, ""), e2.conn(t, "")

	// DDL through proxy 1 reaches proxy 2 within a couple of seconds.
	mustExec(t, c1, "BRANCH MANAGE orders")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if cols := columns(t, c2, "SELECT * FROM orders"); len(cols) == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("proxy 2 did not pick up the catalog change")
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Idle lock records are purged; a held one keeps working.
	mustExec(t, c2, "UPDATE customer SET city = 'x' WHERE id IN (1, 2, 3)")
	mustExec(t, c2, "BEGIN")
	mustExec(t, c2, "UPDATE customer SET city = 'y' WHERE id = 4")
	deadline = time.Now().Add(10 * time.Second)
	for scalar(t, e.backend, "SELECT COUNT(*) FROM _bm_locks") != "0" {
		if time.Now().After(deadline) {
			t.Fatal("idle lock records were not purged")
		}
		time.Sleep(200 * time.Millisecond)
	}
	c3 := e2.conn(t, "")
	done := make(chan error, 1)
	go func() {
		_, err := c3.ExecContext(context.Background(), "UPDATE customer SET city = 'z' WHERE id = 4")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("writer of a held key did not wait after the purge: %v", err)
	case <-time.After(1500 * time.Millisecond): // a purge ran meanwhile
	}
	mustExec(t, c2, "COMMIT")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	expect(t, rows(t, c1, "SELECT city FROM customer WHERE id = 4"), "z")
}

func TestPrimaryKeyUpdates(t *testing.T) {
	e := newEnv(t, "bm_pkupd", defaultOpts(), append(append([]string{}, shopSchema...),
		`CREATE TABLE parent (id INT PRIMARY KEY, name VARCHAR(20))`,
		`CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, CONSTRAINT fk_p FOREIGN KEY (parent_id) REFERENCES parent (id))`,
		`INSERT INTO parent VALUES (1, 'p1'), (2, 'p2')`,
		`INSERT INTO child VALUES (10, 1)`,
		`CREATE TABLE cat (id INT PRIMARY KEY)`,
		`CREATE TABLE item (id INT PRIMARY KEY, cat_id INT, UNIQUE KEY u_cat (cat_id, id), CONSTRAINT fk_c FOREIGN KEY (cat_id) REFERENCES cat (id) ON UPDATE CASCADE)`,
		`CREATE TABLE tag (id INT PRIMARY KEY, cat_id INT, CONSTRAINT fk_t FOREIGN KEY (cat_id) REFERENCES cat (id) ON DELETE CASCADE ON UPDATE SET NULL)`,
		`INSERT INTO cat VALUES (1), (2)`,
		`INSERT INTO item VALUES (100, 1), (101, 1), (102, 2)`,
		`INSERT INTO tag VALUES (200, 1), (201, 2)`,
	), "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH MANAGE parent child cat item tag")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	affected := func(q string, want int64) {
		t.Helper()
		r := mustExec(t, a, q)
		if n, _ := r.RowsAffected(); n != want {
			t.Fatalf("%s: affected %d, want %d", q, n, want)
		}
	}

	affected("UPDATE customer SET id = 100 WHERE id = 1", 1)
	expect(t, rows(t, a, "SELECT id, name FROM customer WHERE id IN (1, 100)"), "100|Alice")
	expect(t, rows(t, integ, "SELECT id, name FROM customer WHERE id IN (1, 100)"), "1|Alice")
	// Rows move one at a time, as in MySQL: a swap fails on the first row...
	_, err := a.ExecContext(ctx, "UPDATE customer SET id = CASE id WHEN 2 THEN 3 ELSE 2 END WHERE id IN (2, 3)")
	expectErr(t, err, 1062)
	// ...ORDER BY decides the order.
	affected("UPDATE customer SET id = id + 10 WHERE id IN (2, 3) ORDER BY id DESC", 2)
	affected("UPDATE customer SET id = id - 10 WHERE id IN (12, 13)", 2)
	expect(t, rows(t, a, "SELECT id, name FROM customer WHERE id IN (2, 3) ORDER BY id"), "2|Bob", "3|Carol")
	_, err = a.ExecContext(ctx, "UPDATE customer SET id = id + 1 WHERE id IN (2, 3) ORDER BY id DESC")
	expectErr(t, err, 1062) // 3 -> 4 (Dave)
	// IGNORE skips the rows whose new key is taken.
	affected("UPDATE IGNORE customer SET id = id + 1 WHERE id IN (3, 5)", 1)
	expect(t, rows(t, a, "SELECT id FROM customer WHERE id BETWEEN 2 AND 6 ORDER BY id"), "2", "3", "4", "6")
	affected("UPDATE customer SET id = 5 WHERE id = 6", 1)
	// Moving onto an existing key.
	_, err = a.ExecContext(ctx, "UPDATE customer SET id = 4 WHERE id = 5")
	expectErr(t, err, 1062)
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 5"), "Eve")
	// Left to right: later assignments see the new key.
	mustExec(t, a, "UPDATE customer SET id = id + 1000, name = CONCAT(name, '#', id) WHERE id = 4")
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 1004"), "Dave#1004")
	// Bulk renumbering.
	affected("UPDATE customer SET id = id + 10", 5)
	expect(t, rows(t, a, "SELECT id FROM customer ORDER BY id"), "12", "13", "15", "110", "1014")
	expect(t, rows(t, integ, "SELECT id FROM customer ORDER BY id"), "1", "2", "3", "4", "5")

	// A referenced key can't move (ON UPDATE RESTRICT); an unreferenced one can.
	_, err = a.ExecContext(ctx, "UPDATE parent SET id = 9 WHERE id = 1")
	expectErr(t, err, 1451)
	mustExec(t, a, "UPDATE parent SET id = 9 WHERE id = 2")
	expect(t, rows(t, a, "SELECT id FROM parent ORDER BY id"), "1", "9")
	// The child side: moving a child onto a missing parent fails.
	_, err = a.ExecContext(ctx, "UPDATE child SET id = 11, parent_id = 5 WHERE id = 10")
	expectErr(t, err, 1452)

	// ON UPDATE CASCADE / SET NULL follow the moved key, in the branch only.
	mustExec(t, a, "UPDATE cat SET id = 7 WHERE id = 1")
	expect(t, rows(t, a, "SELECT id, cat_id FROM item ORDER BY id"), "100|7", "101|7", "102|2")
	expect(t, rows(t, a, "SELECT id, IFNULL(cat_id, 'null') FROM tag ORDER BY id"), "200|null", "201|2")
	expect(t, rows(t, integ, "SELECT id, cat_id FROM item ORDER BY id"), "100|1", "101|1", "102|2")
	mustExec(t, a, "UPDATE cat SET id = id + 10")
	expect(t, rows(t, a, "SELECT cat_id, COUNT(*) FROM item GROUP BY cat_id ORDER BY cat_id"), "12|1", "17|2")
	mustExec(t, a, "UPDATE cat SET id = CASE id WHEN 12 THEN 30 ELSE 12 END ORDER BY id") // 12 -> 30, then 17 -> 12
	expect(t, rows(t, a, "SELECT cat_id, COUNT(*) FROM item GROUP BY cat_id ORDER BY cat_id"), "12|2", "30|1")
}

func TestLockTables(t *testing.T) {
	e := newEnv(t, "bm_locktables", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	mustExec(t, integ, "BRANCH CREATE B")
	a, a2, a3, b := e.conn(t, "A"), e.conn(t, "A"), e.conn(t, "A"), e.conn(t, "B")
	run := func(c *sql.Conn, q string) chan error {
		ch := make(chan error, 1)
		go func() {
			_, err := c.ExecContext(ctx, q)
			ch <- err
		}()
		return ch
	}
	waits := func(ch chan error) bool {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			return false
		case <-time.After(600 * time.Millisecond):
			return true
		}
	}

	mustExec(t, a, "LOCK TABLES customer WRITE, orders READ")
	mustExec(t, a, "INSERT INTO customer (id, name, city) VALUES (60, 'Locked', 'Delft')")
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 60"), "Locked")
	_, err := a.ExecContext(ctx, "UPDATE orders SET amount = 0")
	expectErr(t, err, 1099)
	mustExec(t, e.backend, "CREATE TABLE plain_t (id INT PRIMARY KEY)")
	mustExec(t, integ, "BRANCH MANAGE plain_t")
	_, err = a.ExecContext(ctx, "SELECT * FROM plain_t")
	expectErr(t, err, 1100)
	// Other sessions' writes to the locked tables in the branch wait...
	w := run(a2, "UPDATE customer SET city = 'X' WHERE id = 1")
	mustExec(t, a3, "LOCK TABLES orders READ") // ...a READ lock next to a READ lock doesn't
	if !waits(w) {
		t.Fatal("write to a WRITE-locked table did not wait")
	}
	// ...other branches don't.
	mustExec(t, b, "UPDATE customer SET city = 'B' WHERE id = 1")
	// COMMIT keeps the table locks.
	mustExec(t, a, "COMMIT")
	if !waits(w) {
		t.Fatal("write went through after COMMIT under LOCK TABLES")
	}
	mustExec(t, a, "UNLOCK TABLES")
	if err := <-w; err != nil {
		t.Fatal(err)
	}
	mustExec(t, a3, "UNLOCK TABLES")
	expect(t, rows(t, a2, "SELECT city FROM customer WHERE id IN (1, 60) ORDER BY id"), "X", "Delft")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM customer"), "5")

	// Two WRITE locks exclude each other.
	mustExec(t, a, "LOCK TABLES customer WRITE")
	l := run(a2, "LOCK TABLES customer WRITE")
	if !waits(l) {
		t.Fatal("second WRITE lock did not wait")
	}
	mustExec(t, a, "UNLOCK TABLES")
	if err := <-l; err != nil {
		t.Fatal(err)
	}
	mustExec(t, a2, "UNLOCK TABLES")
}

func TestLoadData(t *testing.T) {
	e := newEnv(t, "bm_load", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	var dir string
	if err := e.backend.QueryRowContext(ctx, "SELECT @@secure_file_priv").Scan(&dir); err != nil || dir == "" {
		t.Skip("backend has no secure_file_priv directory")
	}
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	file := fmt.Sprintf("%sbm_load_%d.txt", dir, time.Now().UnixNano())
	// A file with a duplicate key (1), new rows, and a defaulted column.
	mustExec(t, e.backend, fmt.Sprintf("SELECT * FROM (SELECT 1 AS id, 'Dup' AS name UNION ALL SELECT 70, 'New1' UNION ALL SELECT 71, 'New2') AS s INTO OUTFILE '%s' FIELDS TERMINATED BY ','", file))
	_, err := a.ExecContext(ctx, fmt.Sprintf("LOAD DATA INFILE '%s' INTO TABLE customer FIELDS TERMINATED BY ',' (id, name) SET city = 'Loaded'", file))
	expectErr(t, err, 1062)
	expect(t, rows(t, a, "SELECT COUNT(*) FROM customer"), "5") // nothing loaded
	r := mustExec(t, a, fmt.Sprintf("LOAD DATA INFILE '%s' IGNORE INTO TABLE customer FIELDS TERMINATED BY ',' (id, name) SET city = 'Loaded'", file))
	if n, _ := r.RowsAffected(); n != 2 {
		t.Fatalf("IGNORE: affected %d, want 2", n)
	}
	expect(t, rows(t, a, "SELECT id, name, city FROM customer WHERE id IN (1, 70, 71) ORDER BY id"), "1|Alice|Amsterdam", "70|New1|Loaded", "71|New2|Loaded")
	r = mustExec(t, a, fmt.Sprintf("LOAD DATA INFILE '%s' REPLACE INTO TABLE customer FIELDS TERMINATED BY ',' (id, @n) SET name = UPPER(@n), city = 'R'", file))
	if n, _ := r.RowsAffected(); n != 6 {
		t.Fatalf("REPLACE: affected %d, want 6", n)
	}
	expect(t, rows(t, a, "SELECT name FROM customer WHERE id = 1"), "DUP")
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM customer WHERE id >= 70"), "0")
	_, err = a.ExecContext(ctx, fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE customer", file))
	if err == nil {
		t.Fatal("LOAD DATA LOCAL into a branched table succeeded")
	}
}

func TestCallMultiResults(t *testing.T) {
	e := newEnv(t, "bm_call", defaultOpts(), shopSchema, "customer", "orders")
	mustExec(t, e.backend, "CREATE PROCEDURE two_sets() BEGIN SELECT 1 AS a; SELECT 'x' AS b, 2 AS c; END")
	mustExec(t, e.backend, "CREATE PROCEDURE three_plus(x INT) BEGIN SELECT x + 3; END")
	a := e.conn(t, "")
	r, err := a.QueryContext(context.Background(), "CALL two_sets()")
	if err != nil {
		t.Fatal(err)
	}
	var sets [][]string
	for {
		var got []string
		cols, _ := r.Columns()
		for r.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, v.String)
			}
			got = append(got, strings.Join(parts, "|"))
		}
		sets = append(sets, got)
		if !r.NextResultSet() {
			break
		}
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if fmt.Sprint(sets) != "[[1] [x|2]]" {
		t.Fatalf("result sets: %v", sets)
	}
	// Stored program definitions in a multi-statement query (not parseable
	// by the proxy, touching no branched table) run natively.
	db, err := sql.Open("mysql", fmt.Sprintf("app:secret@tcp(%s)/%s?multiStatements=true", e.addr, e.db))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var connBefore, connAfter int64
	if err := db.QueryRow("SELECT CONNECTION_ID()").Scan(&connBefore); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DROP PROCEDURE IF EXISTS three; CREATE PROCEDURE three() BEGIN DECLARE x INT DEFAULT 3; SELECT x; END"); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT CONNECTION_ID()").Scan(&connAfter); err != nil || connAfter != connBefore {
		t.Fatalf("connection replaced after a native multi-statement query: %d -> %d (%v)", connBefore, connAfter, err)
	}
	var three int
	if err := db.QueryRow("CALL three()").Scan(&three); err != nil || three != 3 {
		t.Fatalf("CALL three(): %v %v", three, err)
	}
	// Prepared CALL with several result sets.
	stmt, err := db.Prepare("CALL two_sets()")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for i := 0; i < 2; i++ {
		pr, err := stmt.Query()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for {
			for pr.Next() {
				n++
			}
			if !pr.NextResultSet() {
				break
			}
		}
		pr.Close()
		if n != 2 {
			t.Fatalf("prepared CALL: %d rows over all result sets, want 2", n)
		}
	}
	var echo int
	if err := db.QueryRow("CALL three_plus(?)", 39).Scan(&echo); err != nil || echo != 42 {
		t.Fatalf("CALL three_plus(?): %v %v", echo, err)
	}
	// A result set, then an error raised by the procedure.
	if _, err := db.Exec("DROP PROCEDURE IF EXISTS sig;\nCREATE PROCEDURE sig(ret INT)\nBEGIN\n SELECT ret;\n SIGNAL SQLSTATE '45001' SET MESSAGE_TEXT = \"an error\", MYSQL_ERRNO = 45001;\nEND"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CALL sig(42)", "CALL sig(43)", "CALL sig(?)"} {
		var qargs []any
		if strings.Contains(q, "?") {
			qargs = []any{44}
		}
		sr, err := db.Query(q, qargs...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		for sr.Next() {
		}
		sr.NextResultSet()
		sr.Close()
	}
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	expect(t, rows(t, a, "SELECT 1"), "1")
	// The connection stays usable.
	expect(t, rows(t, a, "SELECT COUNT(*) FROM customer"), "5")
}

func TestCaseInsensitiveKeys(t *testing.T) {
	e := newEnv(t, "bm_ci", defaultOpts(), []string{
		`CREATE TABLE code (c VARCHAR(10) NOT NULL PRIMARY KEY, v INT)`,
		`INSERT INTO code VALUES ('abc', 1), ('Éte', 2)`,
	}, "code")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	// Keys equal under the column's collation are the same row, as in MySQL.
	_, err := a.ExecContext(ctx, "INSERT INTO code VALUES ('ABC', 2)")
	expectErr(t, err, 1062)
	_, err = a.ExecContext(ctx, "INSERT INTO code VALUES ('ete', 3)") // accent-insensitive (0900_ai_ci)
	expectErr(t, err, 1062)
	mustExec(t, a, "INSERT INTO code VALUES ('ABC', 9) ON DUPLICATE KEY UPDATE v = 10")
	expect(t, rows(t, a, "SELECT c, v FROM code ORDER BY v"), "Éte|2", "abc|10")
	mustExec(t, a, "UPDATE code SET c = 'ABD' WHERE c = 'ABC'")
	_, err = a.ExecContext(ctx, "UPDATE code SET c = 'ETE' WHERE c = 'abd'")
	expectErr(t, err, 1062)
	mustExec(t, a, "REPLACE INTO code VALUES ('abd', 11)")
	expect(t, rows(t, a, "SELECT c, v FROM code ORDER BY v"), "Éte|2", "abd|11")
	expect(t, rows(t, integ, "SELECT c, v FROM code ORDER BY v"), "abc|1", "Éte|2")
}

func TestSupersededMarking(t *testing.T) {
	e := newEnv(t, "bm_sup", defaultOpts(), shopSchema, "customer", "orders")
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	for _, c := range []string{"X", "Y", "Z"} {
		mustExec(t, a, "UPDATE customer SET city = '"+c+"' WHERE id = 1")
	}
	mustExec(t, a, "DELETE FROM customer WHERE id = 2")
	// Each version records its successor's revision in the branch.
	expect(t, rows(t, e.backend, "SELECT city, revision, superseded_at FROM customer WHERE id = 1 AND branch_id <> 1 ORDER BY revision"),
		"X|1|2", "Y|2|3", "Z|3|0")
	expect(t, rows(t, e.backend, "SELECT superseded_at FROM customer WHERE id = 1 AND branch_id = 1"), "0")
	// Reads at every revision, through every plan, still see the right version.
	for _, st := range []string{"latest POINT OFF", "notexists", "window", "latest"} {
		mustExec(t, a, "BRANCH STRATEGY "+st)
		for rev, want := range map[int]string{1: "X", 2: "Y", 3: "Z", 4: "Z"} {
			mustExec(t, a, fmt.Sprintf("BRANCH USE A AT %d", rev))
			expect(t, rows(t, a, "SELECT city FROM customer WHERE id IN (1, 3) AND city <> 'Utrecht'"), want)
		}
		mustExec(t, a, "BRANCH USE A")
		expect(t, rows(t, a, "SELECT COUNT(*) FROM customer WHERE id IN (1, 2)"), "1")
	}
	// A branch forked before the later versions sees the version of its fork.
	mustExec(t, integ, "BRANCH CREATE B FROM A")
	mustExec(t, a, "UPDATE customer SET city = 'W' WHERE id = 1")
	b := e.conn(t, "B")
	mustExec(t, b, "BRANCH STRATEGY latest POINT OFF")
	expect(t, rows(t, b, "SELECT city FROM customer WHERE id = 1 OR city = 'Z'"), "Z")
}

func TestAdminUnderAutocommitOff(t *testing.T) {
	e := newEnv(t, "bm_ac0", defaultOpts(), shopSchema, "customer", "orders")
	c := e.conn(t, "")
	mustExec(t, c, "SET autocommit = 0")
	mustExec(t, c, "BRANCH CREATE K")
	c.Close()
	// The branch survives the session (it was committed) and is usable.
	k := e.conn(t, "K")
	expect(t, rows(t, k, "SELECT COUNT(*) FROM customer"), "5")
	mustExec(t, k, "UPDATE customer SET city = 'K' WHERE id = 1")
	expect(t, rows(t, e.backend, "SELECT COUNT(*) FROM _bm_branches WHERE name = 'K'"), "1")
}

func TestTablesWithoutPrimaryKey(t *testing.T) {
	e := newEnv(t, "bm_nopk", defaultOpts(), []string{
		`CREATE TABLE log (msg VARCHAR(50), n INT, KEY by_n (n))`,
		`INSERT INTO log VALUES ('a', 1), ('a', 1), ('b', 2)`,
	}, "log")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	// The invisible row id stays invisible.
	expect(t, columns(t, a, "SELECT * FROM log"), "msg", "n")
	expect(t, rows(t, a, "SELECT msg, n FROM log ORDER BY msg"), "a|1", "a|1", "b|2")
	// Duplicate rows are separate rows: a branch can change one of them.
	r := mustExec(t, a, "UPDATE log SET n = 5 WHERE msg = 'a' LIMIT 1")
	if n, _ := r.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE ... LIMIT 1 changed %d rows", n)
	}
	expect(t, rows(t, a, "SELECT n FROM log WHERE msg = 'a' ORDER BY n"), "1", "5")
	mustExec(t, a, "INSERT INTO log VALUES ('c', 3)")
	mustExec(t, a, "DELETE FROM log WHERE msg = 'b'")
	expect(t, rows(t, a, "SELECT msg FROM log ORDER BY msg, n"), "a", "a", "c")
	expect(t, rows(t, integ, "SELECT msg, n FROM log ORDER BY msg, n"), "a|1", "a|1", "b|2")
	// Introspection shows the application's table: no primary key.
	ddl := rows(t, a, "SHOW CREATE TABLE log")[0]
	if strings.Contains(ddl, "PRIMARY") || strings.Contains(ddl, "_bm_") || strings.Contains(ddl, "AUTO_INCREMENT") {
		t.Fatalf("SHOW CREATE TABLE leaks the row id: %s", ddl)
	}
	expect(t, rows(t, a, "SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'log'"), "0")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'log'"), "1")
	_, err := a.ExecContext(ctx, "DROP VIEW log")
	expectErr(t, err, 1347)
	// Like MySQL's invisible columns, the row id can be named explicitly.
	expect(t, rows(t, a, "SELECT COUNT(DISTINCT _bm_rowid) FROM log"), "3")
	_ = ctx
}

func TestTemporaryTablesShadow(t *testing.T) {
	e := newEnv(t, "bm_tmp", defaultOpts(), shopSchema, "customer", "orders")
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	a := e.conn(t, "A")
	mustExec(t, a, "UPDATE customer SET city = 'A' WHERE id = 1")
	// A temporary table named like a branched table hides it, as in MySQL.
	mustExec(t, a, "CREATE TEMPORARY TABLE customer (id INT, note VARCHAR(10))")
	mustExec(t, a, "INSERT INTO customer VALUES (1, 'tmp')")
	expect(t, rows(t, a, "SELECT id, note FROM customer"), "1|tmp")
	mustExec(t, a, "ALTER TABLE customer ADD COLUMN x INT")
	mustExec(t, a, "DROP TABLE customer")
	expect(t, rows(t, a, "SELECT city FROM customer WHERE id = 1"), "A")
	// CREATE TEMPORARY TABLE ... AS SELECT reads through the branch.
	mustExec(t, a, "CREATE TEMPORARY TABLE snap AS SELECT id, city FROM customer WHERE id = 1")
	expect(t, rows(t, a, "SELECT city FROM snap"), "A")
	mustExec(t, a, "DROP TEMPORARY TABLE snap")
	expect(t, rows(t, integ, "SELECT city FROM customer WHERE id = 1"), "Amsterdam")
}

func TestResetConnection(t *testing.T) {
	e := newEnv(t, "bm_reset", defaultOpts(), shopSchema, "customer", "orders")
	c, err := gmclient.Connect(e.addr, "app", "secret", e.db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, q := range []string{"SET @x = 1", "CREATE TEMPORARY TABLE customer (id INT)", "SET autocommit = 0", "UPDATE orders SET amount = 0"} {
		if _, err := c.Execute(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := c.ResetConnection(); err != nil {
		t.Fatal(err)
	}
	r, err := c.Execute("SELECT @x IS NULL, @@autocommit, (SELECT COUNT(*) FROM customer), (SELECT SUM(amount) FROM orders)")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for i := 0; i < 4; i++ {
		v, _ := r.GetString(0, i)
		got = append(got, v)
	}
	if strings.Join(got, "|") != "1|1|5|240" {
		t.Fatalf("after COM_RESET_CONNECTION: %v", got)
	}
}

func TestTemporaryTableRenames(t *testing.T) {
	e := newEnv(t, "bm_tmpren", defaultOpts(), shopSchema, "customer", "orders")
	a := e.conn(t, "")
	mustExec(t, a, "CREATE TEMPORARY TABLE customer (x INT)")
	mustExec(t, a, "ALTER TABLE customer RENAME tmp2")
	expect(t, rows(t, a, "SELECT COUNT(*) FROM customer"), "5") // the branched table again
	mustExec(t, a, "INSERT INTO tmp2 VALUES (1)")
	mustExec(t, a, "DROP TABLE tmp2")
	mustExec(t, a, "CREATE VIEW cv AS SELECT id FROM customer")
	mustExec(t, a, "ALTER VIEW cv AS SELECT id, name FROM customer")
	expect(t, columns(t, a, "SELECT * FROM cv"), "id", "name")
	_, err := a.ExecContext(context.Background(), "ALTER VIEW nosuch AS SELECT id FROM customer")
	expectErr(t, err, 1146)
}

func TestTemporaryTablesAutoManage(t *testing.T) {
	autoManage = true
	defer func() { autoManage = false }()
	e := newEnv(t, "bm_tmpauto", defaultOpts(), nil)
	a := e.conn(t, "")
	for _, q := range []string{
		"CREATE TABLE t1 (c int not null, d char (10) not null)",
		"insert into t1 values(1,''),(2,'a'),(3,'b')",
		"CREATE TEMPORARY TABLE t1 (a int not null, b char (10) not null)",
		"insert into t1 values(4,'e'),(5,'f'),(6,'g')",
		"alter table t1 rename t2",
		"select * from t1", "select * from t2",
		"CREATE TABLE t2 (x int not null, y int not null)",
		"alter table t2 rename t1",
		"select * from t1",
		"create TEMPORARY TABLE t2 engine=heap select * from t1",
		"create TEMPORARY TABLE IF NOT EXISTS t2 (a int) engine=heap",
		"select * from t2",
		"alter table t2 add primary key (a,b)",
		"drop table t1,t2",
		"select * from t1",
		"drop table t2",
		"create temporary table t1 select *,2 as e from t1",
		"select * from t1",
		"drop table t1",
		"drop table t1",
	} {
		if _, err := a.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func TestSkipLockedNowait(t *testing.T) {
	e := newEnv(t, "bm_skiplocked", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	w1, w2, w3 := e.conn(t, "A"), e.conn(t, "A"), e.conn(t, "A")

	// A job queue: each worker takes the first row nobody else holds.
	mustExec(t, w1, "BEGIN")
	expect(t, rows(t, w1, "SELECT id FROM customer WHERE city = 'Amsterdam' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"), "1")
	mustExec(t, w2, "BEGIN")
	expect(t, rows(t, w2, "SELECT id FROM customer WHERE city = 'Amsterdam' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"), "2")
	// LIMIT applies after skipping; the offset rows are locked too.
	expect(t, rows(t, w3, "SELECT id FROM customer ORDER BY id LIMIT 1, 2 FOR UPDATE SKIP LOCKED"), "4", "5")
	expect(t, rows(t, w3, "SELECT id FROM customer ORDER BY id FOR SHARE SKIP LOCKED"), "3", "4", "5")
	expect(t, rows(t, w3, "SELECT id, name FROM customer WHERE id IN (1, 3) FOR UPDATE SKIP LOCKED"), "3|Carol")

	// NOWAIT fails at once on a row another transaction holds ...
	start := time.Now()
	_, err := tryRows(w3, "SELECT id FROM customer WHERE id = 1 FOR UPDATE NOWAIT")
	expectErr(t, err, 3572)
	_, err = tryRows(w3, "SELECT id FROM customer WHERE city = 'Amsterdam' FOR SHARE NOWAIT")
	expectErr(t, err, 3572)
	if time.Since(start) > 2*time.Second {
		t.Fatalf("NOWAIT waited %v", time.Since(start))
	}
	// ... and locks the free ones, so a writer of them waits.
	mustExec(t, w3, "BEGIN")
	expect(t, rows(t, w3, "SELECT id, city FROM customer WHERE id = 3 FOR UPDATE NOWAIT"), "3|Utrecht")
	_, err = tryRows(w1, "SELECT id FROM customer WHERE id = 3 FOR UPDATE NOWAIT")
	expectErr(t, err, 3572)
	// Shared locks do not conflict with each other.
	mustExec(t, w1, "ROLLBACK")
	mustExec(t, w1, "BEGIN")
	expect(t, rows(t, w1, "SELECT id FROM customer WHERE id = 4 FOR SHARE NOWAIT"), "4")
	expect(t, rows(t, w2, "SELECT id FROM customer WHERE id = 4 FOR SHARE SKIP LOCKED"), "4")
	expect(t, rows(t, integ, "SELECT id FROM customer WHERE id = 4 FOR UPDATE SKIP LOCKED"), "4") // other branch: other lock records
	mustExec(t, w1, "ROLLBACK")
	mustExec(t, w2, "ROLLBACK")
	mustExec(t, w3, "ROLLBACK")

	// Rows written (and so locked) by an open transaction, including a new
	// key whose lock record does not exist yet.
	mustExec(t, w1, "BEGIN")
	mustExec(t, w1, "UPDATE customer SET city = 'Rotterdam' WHERE id = 5")
	mustExec(t, w1, "INSERT INTO customer (id, name, city) VALUES (77, 'New', 'Amsterdam')")
	expect(t, rows(t, w2, "SELECT id FROM customer WHERE id >= 4 ORDER BY id FOR UPDATE SKIP LOCKED"), "4")
	_, err = tryRows(w2, "SELECT id FROM customer WHERE id = 5 FOR UPDATE NOWAIT")
	expectErr(t, err, 3572)
	mustExec(t, w1, "COMMIT")
	expect(t, rows(t, w2, "SELECT id FROM customer WHERE id >= 4 ORDER BY id FOR UPDATE SKIP LOCKED"), "4", "5", "77")

	// Prepared statements bind LIMIT and the predicate first.
	mustExec(t, w1, "BEGIN")
	expect(t, rows(t, w1, "SELECT id FROM customer WHERE id > ? ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED", 1, 1), "2")
	expect(t, rows(t, w2, "SELECT id FROM customer WHERE id > ? ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED", 1, 1), "3")
	mustExec(t, w1, "ROLLBACK")

	// Concurrent workers: every job is claimed exactly once, nobody waits.
	for i := 0; i < 40; i++ {
		mustExec(t, w1, "INSERT INTO orders VALUES (?, 1, 0)", 1000+i)
	}
	var mu sync.Mutex
	claimed := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c := e.conn(t, "A")
			for {
				tx, err := c.BeginTx(ctx, nil)
				if err != nil {
					t.Error(err)
					return
				}
				var id string
				err = tx.QueryRowContext(ctx, "SELECT id FROM orders WHERE amount = 0 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED").Scan(&id)
				if err == sql.ErrNoRows {
					tx.Rollback()
					return
				}
				if err == nil {
					_, err = tx.ExecContext(ctx, "UPDATE orders SET amount = ? WHERE id = ?", w+1, id)
				}
				if err == nil {
					err = tx.Commit()
				}
				if err != nil {
					t.Error(err)
					tx.Rollback()
					return
				}
				mu.Lock()
				claimed[id]++
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	if len(claimed) != 40 {
		t.Fatalf("claimed %d jobs, want 40", len(claimed))
	}
	for id, n := range claimed {
		if n != 1 {
			t.Fatalf("job %s claimed %d times", id, n)
		}
	}
	expect(t, rows(t, w1, "SELECT COUNT(*) FROM orders WHERE id >= 1000 AND amount = 0"), "0")
}

func TestBranchDelete(t *testing.T) {
	e := newEnv(t, "bm_brdelete", defaultOpts(), shopSchema, "customer", "orders")
	ctx := context.Background()
	integ := e.conn(t, "")
	mustExec(t, integ, "BRANCH CREATE A")
	mustExec(t, integ, "BRANCH CREATE B FROM A")
	a := e.open(t, "A")
	mustExec(t, a, "UPDATE customer SET city = 'X' WHERE id <= 3")
	mustExec(t, a, "INSERT INTO orders VALUES (99, 1, 1)")
	mustExec(t, a, "DELETE FROM orders WHERE id = 10")
	a.Close()

	// Refused: the root, a branch with children, the current branch.
	_, err := integ.ExecContext(ctx, "BRANCH DELETE integration")
	if err == nil || !strings.Contains(err.Error(), "cannot be deleted") {
		t.Fatalf("root delete: %v", err)
	}
	_, err = integ.ExecContext(ctx, "BRANCH DELETE A")
	if err == nil || !strings.Contains(err.Error(), "child branches (B)") {
		t.Fatalf("parent delete: %v", err)
	}
	// In use by another session.
	b := e.conn(t, "B")
	expect(t, rows(t, b, "SELECT COUNT(*) FROM customer WHERE city = 'X'"), "0") // forked before A's changes
	_, err = integ.ExecContext(ctx, "BRANCH DELETE B")
	if err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("in-use delete: %v", err)
	}
	_, err = b.ExecContext(ctx, "BRANCH DELETE B")
	if err == nil || !strings.Contains(err.Error(), "current branch") {
		t.Fatalf("current delete: %v", err)
	}
	mustExec(t, b, "BRANCH USE integration")
	mustExec(t, integ, "BRANCH DELETE B")
	// A's last session closed above; the proxy notices asynchronously.
	var r sql.Result
	for i := 0; ; i++ {
		r, err = integ.ExecContext(ctx, "BRANCH DROP A")
		if err == nil || i == 50 || !strings.Contains(err.Error(), "in use") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := r.RowsAffected(); n != 5 { // 3 customers, 1 new order, 1 deletion marker
		t.Fatalf("rows deleted: %d", n)
	}
	expect(t, rows(t, integ, "SELECT COUNT(*) FROM customer WHERE city = 'X'"), "0")
	expect(t, rows(t, e.backend, "SELECT name FROM _bm_branches ORDER BY id"), "integration")
	expect(t, rows(t, e.backend, "SELECT COUNT(*) FROM customer WHERE branch_id <> 1"), "0")
	expect(t, rows(t, e.backend, "SELECT COUNT(*) FROM orders WHERE branch_id <> 1"), "0")
	expect(t, rows(t, e.backend, "SELECT COUNT(*) FROM _bm_locks WHERE branch_id <> 1"), "0")
	_, err = integ.ExecContext(ctx, "BRANCH USE A")
	expectErr(t, err, 1049)
	if _, err := e.open(t, "A").Exec("SELECT 1"); err == nil {
		t.Fatal("login to a deleted branch succeeded")
	}
	// The name can be used again; the new branch starts from the parent.
	mustExec(t, integ, "BRANCH CREATE A")
	a2 := e.conn(t, "A")
	expect(t, rows(t, a2, "SELECT COUNT(*) FROM orders"), "4")

	// A transaction still open on a branch that another proxy process
	// deletes cannot commit (simulated: the branch row renamed directly).
	mustExec(t, a2, "BEGIN")
	mustExec(t, a2, "UPDATE orders SET amount = 0 WHERE id = 10")
	mustExec(t, e.backend, "UPDATE _bm_branches SET name = CONCAT('#deleted-', id) WHERE name = 'A'")
	if _, err := a2.ExecContext(ctx, "COMMIT"); err == nil || !strings.Contains(err.Error(), "was deleted") {
		t.Fatalf("commit on a deleted branch: %v", err)
	}
	// The interrupted deletion is finished by maintenance (called directly here).
	mustExec(t, e.backend, "INSERT INTO orders (id, customer_id, amount, branch_id, revision, is_deleted) VALUES (500, 1, 1, (SELECT id FROM _bm_branches WHERE name LIKE '#deleted-%'), 1, 0)")
	_, err = integ.ExecContext(ctx, "BRANCH CREATE C FROM A")
	expectErr(t, err, 1049)
	cc, err := client.Connect(e.cfg.Addr, e.cfg.User, e.cfg.Passwd, e.db)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	if err := e.proxy.Catalog().FinishDeletedBranches(cc); err != nil {
		t.Fatal(err)
	}
	expect(t, rows(t, e.backend, "SELECT name FROM _bm_branches ORDER BY id"), "integration")
	expect(t, rows(t, e.backend, "SELECT COUNT(*) FROM orders WHERE branch_id <> 1"), "0")
}
