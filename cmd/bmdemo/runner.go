package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// The runner sets up the data through the proxy (user app), then plays the
// scenarios through the gateway and checks every branch's state directly.

type runner struct {
	gw, coord     string
	user, pass    string
	addr, db      string
	dbs           map[string]*sql.DB
	pass_, fail_ int
	failures      []string
}

func runRunner() int {
	r := &runner{
		gw: env("GATEWAY", "http://gateway:8080"), coord: env("COORD", "http://coordinator:8090"),
		user: env("ADMIN_USER", "app"), pass: env("ADMIN_PASSWORD", "app"), addr: env("PROXY", "proxy:3307"), db: env("DB", "app"),
		dbs: map[string]*sql.DB{},
	}
	r.waitHTTP(r.gw + "/healthz")
	r.waitHTTP(r.coord + "/healthz")
	if err := r.setup(); err != nil {
		fmt.Println("setup failed:", err)
		return 2
	}
	for _, sc := range []struct {
		name string
		fn   func() error
	}{
		{"A compatible legacy read", r.scenarioA},
		{"B conflicting legacy read", r.scenarioB},
		{"C compatible legacy write", r.scenarioC},
		{"D conflicting legacy write", r.scenarioD},
		{"E equal affected-row counts", r.scenarioE},
		{"F constraint mismatch", r.scenarioF},
		{"G late conflict", r.scenarioG},
		{"H swallowed error", r.scenarioH},
		{"I concurrent traces", r.scenarioI},
		{"J coordinator crash and recovery", r.scenarioJ},
		{"K nested branches", r.scenarioK},
		{"L gradual migration", r.scenarioL},
		{"Z ordinary (untraced) requests", r.scenarioZ},
	} {
		t0 := time.Now()
		shared := r.state("")
		err := sc.fn()
		if err == nil && sc.name[0] != 'Z' {
			if now := r.state(""); now != shared {
				err = fmt.Errorf("shared integration changed:\n%s\n->\n%s", shared, now)
			}
		}
		if err != nil {
			r.fail_++
			r.failures = append(r.failures, sc.name)
			fmt.Printf("FAIL  %-36s %v\n", sc.name, err)
		} else {
			r.pass_++
			fmt.Printf("PASS  %-36s (%s)\n", sc.name, time.Since(t0).Round(time.Millisecond))
		}
	}
	// Cleanup runs after finalization, asynchronously.
	var left string
	for i := 0; i < 50; i++ {
		if left = r.scalar("", "SELECT COUNT(*) FROM _bm_branches WHERE name LIKE '~%'"); left == "0" {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Printf("\n%d passed, %d failed; workspace branches left: %s\n", r.pass_, r.fail_, left)
	if left != "0" {
		r.fail_++
	}
	if r.fail_ > 0 {
		fmt.Println("failed:", strings.Join(r.failures, ", "))
		return 1
	}
	return 0
}

func (r *runner) waitHTTP(url string) {
	for i := 0; i < 240; i++ {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	fmt.Println("timed out waiting for", url)
	os.Exit(2)
}

// conn returns a pool on a branch ("" = shared integration).
func (r *runner) conn(branch string) *sql.DB {
	if db := r.dbs[branch]; db != nil {
		return db
	}
	user := r.user
	if branch != "" {
		user += "+" + branch
	}
	db := openDB(fmt.Sprintf("%s:%s@tcp(%s)/%s", user, r.pass, r.addr, r.db))
	r.dbs[branch] = db
	return db
}

func (r *runner) exec(branch string, qs ...string) error {
	for _, q := range qs {
		if _, err := r.conn(branch).Exec(q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	return nil
}

func (r *runner) scalar(branch, q string) string {
	var s sql.NullString
	if err := r.conn(branch).QueryRow(q).Scan(&s); err != nil {
		return "error: " + err.Error()
	}
	return s.String
}

// state is the application data of a branch.
func (r *runner) state(branch string) string {
	rows, err := r.conn(branch).Query(`SELECT CONCAT('hotel ', hotel_id, ' ', name, ' ', price) FROM hotels
		UNION ALL SELECT CONCAT('room ', room_id, ' h', hotel_id, ' #', number, ' ', price, IF(available, '', ' taken')) FROM rooms
		UNION ALL SELECT CONCAT('booking ', id, ' room ', room_id, ' ', guest) FROM bookings ORDER BY 1`)
	if err != nil {
		return "error: " + err.Error()
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		out = append(out, s)
	}
	return strings.Join(out, "; ")
}

func (r *runner) setup() error {
	if r.scalar("", "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'hotels'") != "0" {
		return fmt.Errorf("the demo needs a fresh database: run `docker compose -f demo/docker-compose.yml down -v` first")
	}
	return r.exec("",
		`CREATE TABLE hotels (hotel_id INT PRIMARY KEY, name VARCHAR(50) NOT NULL, price DECIMAL(10,2) NOT NULL)`,
		`CREATE TABLE rooms (room_id INT PRIMARY KEY, hotel_id INT NOT NULL, number INT NOT NULL, price DECIMAL(10,2) NOT NULL,
			available TINYINT(1) NOT NULL DEFAULT 1, UNIQUE KEY hotel_number (hotel_id, number),
			CONSTRAINT rooms_hotel FOREIGN KEY (hotel_id) REFERENCES hotels (hotel_id))`,
		`CREATE TABLE bookings (id INT AUTO_INCREMENT PRIMARY KEY, room_id INT NOT NULL, guest VARCHAR(50) NOT NULL)`,
		`INSERT INTO hotels VALUES (123, 'Grand', 100.00), (124, 'Budget', 50.00)`,
		`INSERT INTO rooms VALUES (10, 123, 1, 90.00, 1), (20, 123, 2, 110.00, 1), (30, 123, 3, 80.00, 1)`,
		"BRANCH MANAGE hotels rooms",
		"BRANCH MANAGE bookings",
		"BRANCH CREATE `feature-A` FROM integration",
	)
}

// ---------------------------------------------------------------------------
// Gateway requests

type S = step

func st(svc, method, path string, body any) S {
	s := S{Svc: svc, Method: method, Path: path}
	if body != nil {
		s.Body, _ = json.Marshal(body)
	}
	return s
}

var (
	renameHotel = func(id int, name string) S { return st("hotel", "POST", fmt.Sprintf("/hotels/%d/rename", id), map[string]any{"name": name}) }
	priceHotel  = func(id int, f float64) S { return st("pricing", "POST", fmt.Sprintf("/hotels/%d/price", id), map[string]any{"factor": f}) }
	priceRooms  = func(id int, d float64) S { return st("pricing", "POST", fmt.Sprintf("/hotels/%d/rooms/price", id), map[string]any{"delta": d}) }
	listRooms   = func(id int) S { return st("room", "GET", fmt.Sprintf("/hotels/%d/rooms", id), nil) }
	getRoom     = func(id int) S { return st("room", "GET", fmt.Sprintf("/rooms/%d", id), nil) }
	setRoom     = func(id int, p float64) S { return st("room", "POST", fmt.Sprintf("/rooms/%d/price", id), map[string]any{"price": p}) }
	addRoom     = func(id, hotel, num int, p float64) S {
		return st("room", "POST", "/rooms", map[string]any{"room_id": id, "hotel_id": hotel, "number": num, "price": p})
	}
	bookRoom   = func(id int, g string) S { return st("room", "POST", fmt.Sprintf("/rooms/%d/book", id), map[string]any{"guest": g}) }
	closeRooms = func(id int, below float64) S {
		return st("room", "POST", fmt.Sprintf("/hotels/%d/rooms/close", id), map[string]any{"below": below})
	}
)

func (r *runner) run(req runReq) (*runResp, error) {
	b, _ := json.Marshal(req)
	resp, err := http.Post(r.gw+"/run", "application/json", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var out runResp
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("gateway answered %d: %s", resp.StatusCode, data)
	}
	return &out, nil
}

func (r *runner) finalize(id string) (*runResp, error) {
	resp, err := http.Post(r.gw+"/finalize/"+id, "application/json", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out runResp
	err = json.NewDecoder(resp.Body).Decode(&out)
	return &out, err
}

// expect runs a traced request on target and checks its outcome.
func (r *runner) expect(target, config, want string, steps ...S) (*runResp, error) {
	out, err := r.run(runReq{Target: target, Config: config, Steps: steps})
	if err != nil {
		return nil, err
	}
	if out.State != want {
		return out, fmt.Errorf("trace %s: want %s, got %s (%s)", out.TraceID, want, out.State, out.Reason)
	}
	return out, nil
}

func check(what, got, want string) error {
	if got != want {
		return fmt.Errorf("%s: got %q, want %q", what, got, want)
	}
	return nil
}

func first(errs ...error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Scenarios

func (r *runner) scenarioA() error {
	out, err := r.expect("feature-A", "default", "COMMITTED", renameHotel(123, "Grand Hotel"), priceHotel(123, 1.1), listRooms(123))
	if err != nil {
		return err
	}
	return first(
		check("room list seen by the legacy service", string(out.Steps[2].Body), `[{"room_id":10,"hotel_id":123,"number":1,"price":90,"available":true},{"room_id":20,"hotel_id":123,"number":2,"price":110,"available":true},{"room_id":30,"hotel_id":123,"number":3,"price":80,"available":true}]`),
		check("feature-A hotel", r.scalar("feature-A", "SELECT CONCAT(name, ' ', price) FROM hotels WHERE hotel_id = 123"), "Grand Hotel 110.00"),
		check("shared hotel", r.scalar("", "SELECT CONCAT(name, ' ', price) FROM hotels WHERE hotel_id = 123"), "Grand 100.00"),
	)
}

func (r *runner) scenarioB() error {
	if err := r.exec("feature-A", "INSERT INTO rooms VALUES (40, 123, 4, 70.00, 1)"); err != nil {
		return err
	}
	before := r.state("feature-A")
	out, err := r.expect("feature-A", "default", "ABORTED", renameHotel(123, "Grand B"), priceHotel(123, 2), listRooms(123))
	if err != nil {
		return err
	}
	return first(
		check("abort reason mentions the rows", fmt.Sprint(strings.Contains(out.Reason, "rows differ") || strings.Contains(out.Reason, "row count")), "true"),
		check("feature-A unchanged", r.state("feature-A"), before),
	)
}

func (r *runner) scenarioC() error {
	out, err := r.expect("feature-A", "default", "COMMITTED", setRoom(20, 115), getRoom(20))
	if err != nil {
		return err
	}
	return first(
		check("read back by the legacy service", string(out.Steps[1].Body), `{"room_id":20,"hotel_id":123,"number":2,"price":115,"available":true}`),
		check("feature-A room 20", r.scalar("feature-A", "SELECT price FROM rooms WHERE room_id = 20"), "115.00"),
		check("shared room 20", r.scalar("", "SELECT price FROM rooms WHERE room_id = 20"), "110.00"),
	)
}

func (r *runner) scenarioD() error {
	// feature-A's room 20 costs 115, shared's 110: the same UPDATE has
	// different inputs (before-images).
	before := r.state("feature-A")
	if _, err := r.expect("feature-A", "default", "ABORTED", renameHotel(124, "D"), setRoom(20, 120)); err != nil {
		return err
	}
	return check("feature-A unchanged", r.state("feature-A"), before)
}

func (r *runner) scenarioE() error {
	// Rooms below 100: shared 10 (90) and 30 (80); feature-A 30 (80) and
	// 40 (70) once room 10 costs 120 there. Two rows each, not the same rows.
	if err := r.exec("feature-A", "UPDATE rooms SET price = 120 WHERE room_id = 10"); err != nil {
		return err
	}
	before := r.state("feature-A")
	out, err := r.expect("feature-A", "default", "ABORTED", closeRooms(123, 100))
	if err != nil {
		return err
	}
	return first(
		check("reason", fmt.Sprint(strings.Contains(out.Reason, "write set")), "true"),
		check("feature-A unchanged", r.state("feature-A"), before),
	)
}

func (r *runner) scenarioF() error {
	before := r.state("feature-A")
	// Number 4 of hotel 123 is room 40 in feature-A, free in shared.
	if _, err := r.expect("feature-A", "default", "ABORTED", renameHotel(124, "F"), addRoom(41, 123, 4, 60)); err != nil {
		return err
	}
	return check("feature-A unchanged", r.state("feature-A"), before)
}

func (r *runner) scenarioG() error {
	before := r.state("feature-A")
	out, err := r.expect("feature-A", "default", "ABORTED",
		renameHotel(124, "G"), priceHotel(124, 3), bookRoom(30, "Gina"), setRoom(30, 85), getRoom(30),
		listRooms(123)) // the last operation conflicts (room 40)
	if err != nil {
		return err
	}
	if len(out.Steps) != 6 {
		return fmt.Errorf("steps run: %d", len(out.Steps))
	}
	for i, s := range out.Steps[:5] {
		if s.Status != 200 {
			return fmt.Errorf("step %d failed early: %s", i+1, s.Body)
		}
	}
	return check("feature-A unchanged", r.state("feature-A"), before)
}

func (r *runner) scenarioH() error {
	before := r.state("feature-A")
	sw := closeRooms(123, 100)
	sw.Path += "?swallow=1"
	out, err := r.run(runReq{Target: "feature-A", Steps: []S{renameHotel(124, "H"), sw}})
	if err != nil {
		return err
	}
	return first(
		check("legacy service answer", fmt.Sprint(out.Steps[1].Status), "200"),
		check("gateway outcome", out.State, "ABORTED"),
		check("feature-A unchanged", r.state("feature-A"), before),
	)
}

func (r *runner) scenarioI() error {
	t1, err := r.run(runReq{Target: "feature-A", Hold: true, Steps: []S{renameHotel(124, "I1")}})
	if err != nil {
		return err
	}
	t2, err := r.run(runReq{Target: "feature-A", Hold: true, Steps: []S{renameHotel(124, "I2"), getRoom(30)}})
	if err != nil {
		return err
	}
	if t1.State != "ACTIVE" || t2.State != "ACTIVE" {
		return fmt.Errorf("held traces: %s %s", t1.State, t2.State)
	}
	f1, err := r.finalize(t1.TraceID)
	if err != nil {
		return err
	}
	f2, err := r.finalize(t2.TraceID)
	if err != nil {
		return err
	}
	return first(
		check("first trace", f1.State, "COMMITTED"),
		check("second trace", f2.State, "ABORTED"),
		check("feature-A hotel 124", r.scalar("feature-A", "SELECT name FROM hotels WHERE hotel_id = 124"), "I1"),
	)
}

func (r *runner) coordGet(id string) (coordTrace, error) {
	var t coordTrace
	resp, err := http.Get(r.coord + "/traces/" + id)
	if err != nil {
		return t, err
	}
	defer resp.Body.Close()
	err = json.NewDecoder(resp.Body).Decode(&t)
	return t, err
}

func (r *runner) scenarioJ() error {
	// The coordinator dies in the middle of publication (after the first
	// table). Restarted, its recovery loop resumes the PREPARING trace.
	if err := r.exec("feature-A", "BRANCH CREATE `feature-J` FROM `feature-A`"); err != nil {
		return err
	}
	b, _ := json.Marshal(map[string]string{"point": "publish.after-first-table"})
	resp, err := http.Post(r.coord+"/debug/crash", "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("coordinator fault injection not enabled (%d)", resp.StatusCode)
	}
	before := r.state("feature-J")
	out, err := r.run(runReq{Target: "feature-J", Steps: []S{renameHotel(124, "J"), bookRoom(30, "Jo"), getRoom(30)}})
	if err != nil {
		return err
	}
	if out.State == "COMMITTED" || out.State == "ABORTED" {
		return fmt.Errorf("finalization did not crash: %s", out.State)
	}
	// While the coordinator restarts and recovers, every observation of
	// feature-J is all-before or all-after.
	deadline := time.Now().Add(90 * time.Second)
	var final coordTrace
	for time.Now().Before(deadline) {
		s := r.state("feature-J")
		if s != before && !(strings.Contains(s, "hotel 124 J ") && strings.Contains(s, "booking") && strings.Contains(s, "room 30 h123 #3 80.00 taken")) {
			return fmt.Errorf("partial state observed: %s", s)
		}
		if t, err := r.coordGet(out.TraceID); err == nil && (t.State == "COMMITTED" || t.State == "ABORTED") {
			final = t
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err := check("recovered trace", final.State, "COMMITTED"); err != nil {
		return err
	}
	after := r.state("feature-J")
	return first(
		check("hotel 124 after recovery", r.scalar("feature-J", "SELECT name FROM hotels WHERE hotel_id = 124"), "J"),
		check("booking after recovery", r.scalar("feature-J", "SELECT COUNT(*) FROM bookings WHERE guest = 'Jo'"), "1"),
		check("state changed", fmt.Sprint(after != before), "true"),
		check("feature-A unchanged by feature-J's trace", r.scalar("feature-A", "SELECT COUNT(*) FROM bookings"), "0"),
	)
}

func (r *runner) scenarioK() error {
	if err := r.exec("feature-A", "BRANCH CREATE `feature-B` FROM `feature-A`", "BRANCH CREATE `feature-C` FROM `feature-A`"); err != nil {
		return err
	}
	a, c, bBefore := r.state("feature-A"), r.state("feature-C"), r.state("feature-B")
	// Compatible: room 30 is the same in shared and in feature-B.
	if _, err := r.expect("feature-B", "default", "COMMITTED", renameHotel(124, "K"), getRoom(30), setRoom(30, 81)); err != nil {
		return err
	}
	bAfter := r.state("feature-B")
	// Conflicting: room 10 costs 120 in feature-B (inherited), 90 in shared.
	if _, err := r.expect("feature-B", "default", "ABORTED", renameHotel(124, "K2"), getRoom(10)); err != nil {
		return err
	}
	return first(
		check("feature-B changed by the first trace", fmt.Sprint(bAfter != bBefore), "true"),
		check("feature-B hotel 124", r.scalar("feature-B", "SELECT name FROM hotels WHERE hotel_id = 124"), "K"),
		check("feature-B room 30", r.scalar("feature-B", "SELECT price FROM rooms WHERE room_id = 30"), "81.00"),
		check("feature-B unchanged by the second trace", r.state("feature-B"), bAfter),
		check("parent feature-A unchanged", r.state("feature-A"), a),
		check("sibling feature-C unchanged", r.state("feature-C"), c),
	)
}

// scenarioL runs two workflows under each migration configuration, each on
// a fresh branch of shared integration.
func (r *runner) scenarioL() error {
	cfgs := []string{"all-legacy", "one-aware", "two-aware", "all-aware"}
	type wf struct {
		name  string
		steps []S
		check string // query whose answer the committed runs must agree on
		want  map[string]string
	}
	wfs := []wf{
		{"rename+reprice hotel, change+read room", []S{renameHotel(123, "Grand L"), priceHotel(123, 1.2), setRoom(20, 115), getRoom(20)},
			"SELECT CONCAT(h.name, ' ', h.price, ' ', r.price) FROM hotels h JOIN rooms r ON r.room_id = 20 WHERE h.hotel_id = 123",
			// pricing (legacy) updates the hotel row that hotel (aware) changed in T only
			map[string]string{"all-legacy": "COMMITTED", "one-aware": "ABORTED", "two-aware": "COMMITTED", "all-aware": "COMMITTED"}},
		{"reprice rooms, list rooms", []S{priceRooms(123, 5), listRooms(123)},
			"SELECT GROUP_CONCAT(price ORDER BY room_id) FROM rooms WHERE hotel_id = 123",
			// room (legacy) reads rows that pricing (aware) changed in T only
			map[string]string{"all-legacy": "COMMITTED", "one-aware": "COMMITTED", "two-aware": "ABORTED", "all-aware": "COMMITTED"}},
	}
	var errs []string
	for wi, w := range wfs {
		results := map[string]string{}
		var line []string
		for _, cfg := range cfgs {
			br := fmt.Sprintf("mig%d-%s", wi+1, cfg)
			if err := r.exec("", "BRANCH CREATE `"+br+"` FROM integration"); err != nil {
				return err
			}
			before := r.state(br)
			out, err := r.run(runReq{Target: br, Config: cfg, Steps: w.steps})
			if err != nil {
				return err
			}
			line = append(line, fmt.Sprintf("%s=%s", cfg, out.State))
			if out.State != w.want[cfg] {
				errs = append(errs, fmt.Sprintf("%q under %s: %s (%s), want %s", w.name, cfg, out.State, out.Reason, w.want[cfg]))
			}
			switch out.State {
			case "COMMITTED":
				results[cfg] = r.scalar(br, w.check)
			default:
				if r.state(br) != before {
					errs = append(errs, fmt.Sprintf("%q under %s: aborted but %s changed", w.name, cfg, br))
				}
			}
		}
		var ref string
		for _, cfg := range cfgs {
			if v, ok := results[cfg]; ok {
				if ref == "" {
					ref = v
				} else if v != ref {
					errs = append(errs, fmt.Sprintf("%q: %s gives %q, others %q", w.name, cfg, v, ref))
				}
			}
		}
		fmt.Printf("      L: %-42s %s -> %s\n", w.name, strings.Join(line, " "), ref)
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

func (r *runner) scenarioZ() error {
	// Without a target the services work on shared integration as before.
	out, err := r.run(runReq{Steps: []S{renameHotel(124, "Shared"), listRooms(123)}})
	if err != nil {
		return err
	}
	return first(
		check("state", out.State, "UNTRACED"),
		check("shared hotel 124", r.scalar("", "SELECT name FROM hotels WHERE hotel_id = 124"), "Shared"),
		check("feature-A hotel 124", r.scalar("feature-A", "SELECT name FROM hotels WHERE hotel_id = 124"), "I1"),
	)
}
