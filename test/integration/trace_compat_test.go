package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/givia/branchmysql/internal/trace"
)

// TestTraceCompatibility runs the constructs of docs/TRACE_COMPATIBILITY.md
// through a legacy participant on a target equal to shared integration (so
// every supported statement must be accepted), and checks the refusals.
func TestTraceCompatibility(t *testing.T) {
	te := newTraceEnv(t, "bm_trace_compat")
	ctx := context.Background()
	room, hotel := te.openAs(t, "room", ""), te.openAs(t, "hotel", "")

	t.Run("accepted legacy constructs", func(t *testing.T) {
		b := te.branch(t, "compat")
		tr := te.start(t, "compat")
		c := tctx(tr)
		affected := func(q string, want int64) {
			t.Helper()
			r := mustExec(t, room, c+q)
			if n, _ := r.RowsAffected(); n != want {
				t.Fatalf("%s: affected %d, want %d", q, n, want)
			}
		}
		affected("REPLACE INTO rooms VALUES (20, 123, 2, 111.00, 1)", 2)
		affected("INSERT INTO rooms VALUES (30, 123, 3, 80.00, 1) ON DUPLICATE KEY UPDATE price = price + 1", 2)
		affected("INSERT IGNORE INTO rooms VALUES (10, 123, 1, 1.00, 1)", 0)
		affected("UPDATE rooms r JOIN hotels h ON h.hotel_id = r.hotel_id SET r.price = h.price WHERE h.hotel_id = 124", 1)
		affected("DELETE FROM rooms WHERE room_id = 50", 1)
		affected("INSERT INTO rooms VALUES (50, 124, 1, 45.00, 1)", 1)
		// Prepared statement (binary protocol), parameters.
		expect(t, rows(t, room, c+"SELECT price FROM rooms WHERE room_id = ?", 20), "111.00")
		// Reads.
		expect(t, rows(t, room, c+"SELECT room_id FROM rooms WHERE hotel_id = 123 UNION SELECT hotel_id FROM hotels ORDER BY 1"), "10", "20", "30", "123", "124")
		expect(t, rows(t, room, c+`WITH r AS (SELECT room_id, price, RANK() OVER (PARTITION BY hotel_id ORDER BY price DESC) AS rk FROM rooms)
			SELECT room_id FROM r WHERE rk = 1 ORDER BY room_id`), "20", "50")
		expect(t, rows(t, room, c+"SELECT COUNT(*), SUM(price) FROM rooms"), "4|327.00")
		expect(t, rows(t, room, c+"SHOW TABLES LIKE 'rooms'"), "rooms")
		// Local transaction with a savepoint, locking read, user variable.
		conn, err := room.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		mustExec(t, conn, "BEGIN")
		expect(t, rows(t, conn, c+"SELECT price FROM rooms WHERE room_id = 10 FOR UPDATE"), "90.00")
		mustExec(t, conn, c+"UPDATE rooms SET price = 91 WHERE room_id = 10")
		mustExec(t, conn, "SAVEPOINT s1")
		mustExec(t, conn, c+"UPDATE rooms SET price = 92 WHERE room_id = 10")
		mustExec(t, conn, "ROLLBACK TO SAVEPOINT s1")
		mustExec(t, conn, c+"SET @p = (SELECT price FROM rooms WHERE room_id = 10)")
		expect(t, rows(t, conn, c+"SELECT @p"), "91.00")
		mustExec(t, conn, "COMMIT")
		// NOW() and RAND(seed) are deterministic across the two executions.
		mustExec(t, room, c+"INSERT INTO bookings (room_id, guest, created) VALUES (10, CONCAT('r', FLOOR(RAND(7) * 100)), NOW(6))")
		expect(t, rows(t, room, c+"SELECT COUNT(*) FROM bookings WHERE guest LIKE 'r%' AND created > NOW() - INTERVAL 1 HOUR"), "1")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
		expect(t, rows(t, b, "SELECT room_id, price FROM rooms ORDER BY room_id"), "10|91.00", "20|111.00", "30|81.00", "50|45.00")
	})

	refusals := []struct {
		user, sql, why string
	}{
		{"room", "SELECT RAND()", "RAND"},
		{"room", "INSERT INTO bookings (room_id, guest) VALUES (10, 'a'), (20, 'b')", "AUTO_INCREMENT"},
		{"room", "INSERT INTO bookings (room_id, guest) SELECT room_id, 'x' FROM rooms", "AUTO_INCREMENT"},
		{"room", "EXPLAIN SELECT * FROM rooms", "EXPLAIN"},
		{"room", "SELECT UUID()", "UUID"},
		{"hotel", "SET GLOBAL max_connections = 100", "SET GLOBAL"},
		{"hotel", "LOCK TABLES rooms READ", "statement"},
		{"hotel", "TRUNCATE TABLE rooms", "statement"},
		{"hotel", "SELECT * FROM rooms INTO OUTFILE '/tmp/x'", "OUTFILE"},
		{"hotel", "CALL p()", "statement"},
		{"room", "SELECT price FROM rooms WHERE room_id = 10 INTO @p", "parsed"},
	}
	for _, rf := range refusals {
		t.Run("refused "+rf.sql, func(t *testing.T) {
			tr := te.start(t, "compat")
			db := room
			if rf.user == "hotel" {
				db = hotel
			}
			_, err := db.ExecContext(ctx, tctx(tr)+rf.sql)
			if !isAborted(err) || !strings.Contains(err.Error(), rf.why) {
				t.Fatalf("got %v", err)
			}
			if f := te.finalize(t, tr); f.State != trace.Aborted {
				t.Fatalf("state %s", f.State)
			}
		})
	}

	t.Run("aware participants may use what legacy ones may not", func(t *testing.T) {
		tr := te.start(t, "compat")
		c := tctx(tr)
		mustExec(t, hotel, c+"EXPLAIN SELECT * FROM rooms")
		mustExec(t, hotel, c+"INSERT INTO bookings (room_id, guest) VALUES (10, UUID()), (20, 'b')")
		if f := te.finalize(t, tr); f.State != trace.Committed {
			t.Fatalf("state %s (%s)", f.State, f.Reason)
		}
	})

	t.Run("identity-only difference", func(t *testing.T) {
		// Shared: room 30 is number 3 of hotel 123. The target replaced it
		// with room 31, identical except for its key. The legacy write
		// changes one row with equal values in both workspaces, but not the
		// same row: the trace must abort.
		b := te.branch(t, "ident")
		mustExec(t, b, "DELETE FROM rooms WHERE room_id = 30")
		mustExec(t, b, "INSERT INTO rooms VALUES (31, 123, 3, 80.00, 1)")
		tr := te.start(t, "ident")
		_, err := room.ExecContext(ctx, tctx(tr)+"UPDATE rooms SET available = 0 WHERE hotel_id = 123 AND number = 3")
		if !isAborted(err) {
			t.Fatalf("expected abort, got %v", err)
		}
		te.finalize(t, tr)
	})
}

// TestSetSubqueryVisibility: SET's subqueries read the session's branch
// (found by the trace compatibility tests; an ordinary-path bug).
func TestSetSubqueryVisibility(t *testing.T) {
	e := newEnv(t, "bm_set_subquery", defaultOpts(), hotelSchema, "hotels rooms")
	root := e.open(t, "")
	defer root.Close()
	mustExec(t, root, "BRANCH CREATE b1")
	b1 := e.open(t, "b1")
	defer b1.Close()
	mustExec(t, b1, "UPDATE rooms SET price = 91 WHERE room_id = 10")
	conn, err := b1.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	mustExec(t, conn, "SET @p = (SELECT price FROM rooms WHERE room_id = 10)")
	expect(t, rows(t, conn, "SELECT @p"), "91.00")
	rc, err := root.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	mustExec(t, rc, "SET @p = (SELECT COUNT(*) FROM rooms)")
	expect(t, rows(t, rc, "SELECT @p"), "4")
}
