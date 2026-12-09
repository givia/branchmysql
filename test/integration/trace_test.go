package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/trace"
)

var hotelSchema = []string{
	`CREATE TABLE hotels (hotel_id INT PRIMARY KEY, name VARCHAR(50) NOT NULL, price DECIMAL(10,2) NOT NULL)`,
	`CREATE TABLE rooms (room_id INT PRIMARY KEY, hotel_id INT NOT NULL, number INT NOT NULL, price DECIMAL(10,2) NOT NULL,
		available TINYINT(1) NOT NULL DEFAULT 1, UNIQUE KEY hotel_number (hotel_id, number),
		CONSTRAINT rooms_hotel FOREIGN KEY (hotel_id) REFERENCES hotels (hotel_id))`,
	`CREATE TABLE bookings (id INT AUTO_INCREMENT PRIMARY KEY, room_id INT NOT NULL, guest VARCHAR(50) NOT NULL, created TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6))`,
	`INSERT INTO hotels VALUES (123, 'Grand', 100.00), (124, 'Budget', 50.00)`,
	`INSERT INTO rooms VALUES (10, 123, 1, 90.00, 1), (20, 123, 2, 110.00, 1), (30, 123, 3, 80.00, 1), (50, 124, 1, 40.00, 1)`,
}

// traceEnv is a proxy with services hotel and pricing (aware) and room
// (legacy), and an in-process coordinator.
type traceEnv struct {
	*env
	coord *trace.Coordinator
	cconn *client.Conn
	integ *sql.DB
}

func newTraceEnv(t *testing.T, name string) *traceEnv {
	traceRoles = map[string]string{"hotel": "aware", "pricing": "aware", "room": "legacy"}
	defer func() { traceRoles = nil }()
	e := newEnv(t, name, defaultOpts(), hotelSchema, "hotels rooms", "bookings")
	cfg := backendDSN(t)
	conn, err := client.Connect(cfg.Addr, cfg.User, cfg.Passwd, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	cat := catalog.New(name, "integration", "")
	if err := cat.Load(conn); err != nil {
		t.Fatal(err)
	}
	return &traceEnv{env: e, coord: &trace.Coordinator{Cat: cat, LockWait: 3}, cconn: conn, integ: e.openAs(t, "app", "")}
}

func (te *traceEnv) start(t *testing.T, target string) *trace.Trace {
	tr, err := te.coord.Create(te.cconn, target, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func (te *traceEnv) finalize(t *testing.T, tr *trace.Trace) *trace.Trace {
	f, err := te.coord.Finalize(te.cconn, tr.TraceID)
	if err != nil {
		t.Fatal(err)
	}
	if err := te.coord.Cleanup(te.cconn, tr.TraceID); err != nil {
		t.Fatal(err)
	}
	return f
}

// ctx is the sqlcommenter prefix carrying the trace context.
func tctx(tr *trace.Trace) string {
	return fmt.Sprintf("/*traceparent='00-%s-%016x-01',tracestate='bm%%3D%s'*/ ", tr.TraceID, time.Now().UnixNano(), tr.Token)
}

func isAborted(err error) bool { return err != nil && strings.Contains(err.Error(), "aborted") }

func TestTraceScenarios(t *testing.T) {
	te := newTraceEnv(t, "bm_trace")
	ctx := context.Background()
	mustExec(t, te.integ, "BRANCH CREATE `feature-A`")
	hotel, pricing, room := te.openAs(t, "hotel", ""), te.openAs(t, "pricing", ""), te.openAs(t, "room", "")
	shared := func() []string { return rows(t, te.integ, "SELECT hotel_id, name, price FROM hotels UNION ALL SELECT room_id, available, price FROM rooms ORDER BY 1") }
	sharedBefore := shared()
	fa := te.openAs(t, "app", "feature-A")

	t.Run("A compatible legacy read", func(t *testing.T) {
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		mustExec(t, hotel, c+"UPDATE hotels SET name = 'Grand Hotel' WHERE hotel_id = 123")
		mustExec(t, pricing, c+"UPDATE hotels SET price = price * 1.10 WHERE hotel_id = 123")
		// Aware participants see each other's private work.
		expect(t, rows(t, pricing, c+"SELECT name, price FROM hotels WHERE hotel_id = 123"), "Grand Hotel|110.00")
		expect(t, rows(t, room, c+"SELECT room_id FROM rooms WHERE hotel_id = 123 ORDER BY room_id"), "10", "20", "30")
		// Nothing visible outside the trace yet.
		expect(t, rows(t, fa, "SELECT name FROM hotels WHERE hotel_id = 123"), "Grand")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, fa, "SELECT name, price FROM hotels WHERE hotel_id = 123"), "Grand Hotel|110.00")
		expect(t, shared(), sharedBefore...)
	})

	t.Run("B conflicting legacy read", func(t *testing.T) {
		mustExec(t, fa, "INSERT INTO rooms VALUES (40, 123, 4, 70.00, 1)")
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		mustExec(t, hotel, c+"UPDATE hotels SET name = 'Grand B' WHERE hotel_id = 123")
		_, err := tryRows(room, c+"SELECT room_id FROM rooms WHERE hotel_id = 123 ORDER BY room_id")
		if !isAborted(err) {
			t.Fatalf("expected abort, got %v", err)
		}
		_, err = tryRows(hotel, c+"SELECT 1")
		if err == nil {
			t.Fatal("aborted trace accepted another statement")
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
		expect(t, rows(t, fa, "SELECT name FROM hotels WHERE hotel_id = 123"), "Grand Hotel")
		expect(t, shared(), sharedBefore...)
	})

	t.Run("C compatible legacy write, read back", func(t *testing.T) {
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		r := mustExec(t, room, c+"UPDATE rooms SET price = price + 5 WHERE room_id = 10")
		if n, _ := r.RowsAffected(); n != 1 {
			t.Fatalf("affected %d", n)
		}
		expect(t, rows(t, room, c+"SELECT price FROM rooms WHERE room_id = 10"), "95.00")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, fa, "SELECT price FROM rooms WHERE room_id = 10"), "95.00")
		expect(t, rows(t, te.integ, "SELECT price FROM rooms WHERE room_id = 10"), "90.00")
	})

	t.Run("D conflicting legacy write", func(t *testing.T) {
		// feature-A's room 10 costs 95, shared's 90.
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		_, err := room.ExecContext(ctx, c+"UPDATE rooms SET price = price * 1.10 WHERE room_id = 10")
		if !isAborted(err) {
			t.Fatalf("expected abort, got %v", err)
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
	})

	t.Run("E equal counts, different rows", func(t *testing.T) {
		// shared: rooms < 100 are 10 (90), 30 (80), 50 (40); feature-A: 30, 40, 50 (10 costs 95... still < 100).
		mustExec(t, fa, "UPDATE rooms SET price = 120 WHERE room_id = 10")
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		_, err := room.ExecContext(ctx, c+"UPDATE rooms SET available = 0 WHERE price < 100")
		if !isAborted(err) {
			t.Fatalf("expected abort, got %v", err)
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
	})

	t.Run("F constraint mismatch", func(t *testing.T) {
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		// Number 4 of hotel 123 is taken in feature-A (room 40), free in shared.
		_, err := room.ExecContext(ctx, c+"INSERT INTO rooms VALUES (41, 123, 4, 60.00, 1)")
		if !isAborted(err) {
			t.Fatalf("expected abort, got %v", err)
		}
		te.finalize(t, tr)
	})

	t.Run("legacy insert with AUTO_INCREMENT, read after write", func(t *testing.T) {
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		r := mustExec(t, room, c+"INSERT INTO bookings (room_id, guest) VALUES (20, 'Ann')")
		id, _ := r.LastInsertId()
		expect(t, rows(t, room, c+"SELECT guest FROM bookings WHERE id = ?", id), "Ann")
		expect(t, rows(t, room, c+"SELECT LAST_INSERT_ID() = ?", id), "1")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, fa, "SELECT guest FROM bookings WHERE id = ?", id), "Ann")
		expect(t, rows(t, te.integ, "SELECT COUNT(*) FROM bookings"), "0")
	})

	t.Run("local transaction across statements, rollback", func(t *testing.T) {
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		conn, err := room.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, c+"UPDATE rooms SET available = 0 WHERE room_id = 20")
		expect(t, rows(t, conn, c+"SELECT available FROM rooms WHERE room_id = 20"), "0")
		mustExec(t, conn, "ROLLBACK")
		expect(t, rows(t, conn, c+"SELECT available FROM rooms WHERE room_id = 20"), "1")
		// A statement without context inside a traced transaction aborts.
		mustExec(t, conn, "BEGIN")
		mustExec(t, conn, c+"SELECT 1")
		_, err = conn.ExecContext(ctx, "UPDATE rooms SET available = 0 WHERE room_id = 20")
		if !isAborted(err) {
			t.Fatalf("expected abort, got %v", err)
		}
		if f := te.finalize(t, tr); f.State != trace.Aborted {
			t.Fatalf("state %s", f.State)
		}
	})

	t.Run("refusals", func(t *testing.T) {
		tr := te.start(t, "feature-A")
		c := tctx(tr)
		_, err := hotel.ExecContext(ctx, c+"CREATE TABLE x (a INT)")
		if !isAborted(err) {
			t.Fatalf("DDL: %v", err)
		}
		// A bad token is refused without touching the trace.
		tr2 := te.start(t, "feature-A")
		bad := *tr2
		bad.Token = strings.Repeat("0", 64)
		_, err = hotel.ExecContext(ctx, tctx(&bad)+"SELECT 1")
		if err == nil || isAborted(err) {
			t.Fatalf("bad token: %v", err)
		}
		// The app user has no role.
		_, err = te.integ.ExecContext(ctx, tctx(tr2)+"SELECT 1")
		if err == nil {
			t.Fatal("user without role joined a trace")
		}
		// Workspaces cannot be selected.
		_, err = te.integ.ExecContext(ctx, fmt.Sprintf("BRANCH USE `~t%d.T`", tr2.PK))
		expectErr(t, err, 1049)
		te.finalize(t, tr)
		if f := te.finalize(t, tr2); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
	})

	t.Run("I concurrent traces on one target", func(t *testing.T) {
		t1, t2 := te.start(t, "feature-A"), te.start(t, "feature-A")
		mustExec(t, hotel, tctx(t1)+"UPDATE hotels SET name = 'T1' WHERE hotel_id = 124")
		mustExec(t, hotel, tctx(t2)+"UPDATE hotels SET name = 'T2' WHERE hotel_id = 124")
		if f := te.finalize(t, t1); f.State != trace.Committed {
			t.Fatalf("t1 %s (%s)", f.State, f.Reason)
		}
		if f := te.finalize(t, t2); f.State != trace.Aborted {
			t.Fatalf("t2 %s", f.State)
		}
		expect(t, rows(t, fa, "SELECT name FROM hotels WHERE hotel_id = 124"), "T1")
	})
	expect(t, shared(), sharedBefore...)
	expect(t, rows(t, te.backend, "SELECT COUNT(*) FROM _bm_branches WHERE name LIKE '~%' OR name LIKE '#%'"), "0")
}
