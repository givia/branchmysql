// Command bmddemo is the distributed trace demo (scripts/dist-demo.sh):
// three services, each owning one database behind its own BranchMySQL proxy
// on its own MySQL server, a gateway that runs workflows across them as
// distributed traces, and a runner that plays the scenarios.
//
//	bmddemo service   SERVICE=hotel|pricing|room DSN=svc:svc@tcp(proxy-a:3307)/app
//	bmddemo gateway   COORD=http://coordinator:8090 HOTEL=… PRICING=… ROOM=…
//	bmddemo runner <phase>   GATEWAY=… COORD=… PROXY_A=… PROXY_B=… PROXY_C=… MYSQL_A=…
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/pkg/bmtrace"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: bmddemo service|gateway|runner <phase>")
	}
	switch os.Args[1] {
	case "service":
		service()
	case "gateway":
		gateway()
	case "runner":
		phase := "all"
		if len(os.Args) > 2 {
			phase = os.Args[2]
		}
		os.Exit(runner(phase))
	}
}

// ---------------------------------------------------------------------------
// Services: generic instrumentation only (bmtrace), no branch logic.

var serviceSQL = map[string][2]string{
	"hotel":   {"UPDATE hotels SET stars = ? WHERE hotel_id = ?", "SELECT stars FROM hotels WHERE hotel_id = ?"},
	"pricing": {"UPDATE prices SET amount = ? WHERE hotel_id = ?", "SELECT amount FROM prices WHERE hotel_id = ?"},
	"room":    {"UPDATE rooms SET booked = ? WHERE room_id = ?", "SELECT booked FROM rooms WHERE room_id = ?"},
}

func service() {
	name := env("SERVICE", "hotel")
	raw, err := sql.Open("mysql", env("DSN", "svc:svc@tcp(127.0.0.1:3307)/app")+"?interpolateParams=true")
	if err != nil {
		log.Fatal(err)
	}
	db := bmtrace.DB{DB: raw}
	q := serviceSQL[name]
	mux := http.NewServeMux()
	// POST /item/{id}?v=N sets the service's value of item id; GET reads it.
	mux.HandleFunc("POST /item/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.Atoi(r.PathValue("id"))
		v, _ := strconv.Atoi(r.URL.Query().Get("v"))
		if r.URL.Query().Get("fail") == "1" {
			http.Error(w, name+": business rule failed", http.StatusUnprocessableEntity)
			return
		}
		tx, err := db.BeginTx(r.Context(), nil)
		if err == nil {
			if _, err = tx.ExecContext(r.Context(), q[0], v, id); err == nil {
				err = tx.Commit()
			} else {
				_ = tx.Rollback()
			}
		}
		if err != nil {
			http.Error(w, name+": "+err.Error(), http.StatusInternalServerError)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /item/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.Atoi(r.PathValue("id"))
		var v int
		if err := db.QueryRowContext(r.Context(), q[1], id).Scan(&v); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		fmt.Fprintln(w, v)
	})
	log.Printf("service %s on :8080", name)
	log.Fatal(http.ListenAndServe(":8080", bmtrace.Middleware(mux)))
}

// ---------------------------------------------------------------------------
// Gateway: POST /workflow?target=feature&v=N[&fail=room][&hold=1]

type wfResult struct {
	GID         string `json:"gid,omitempty"`
	TraceParent string `json:"traceparent,omitempty"`
	TraceState  string `json:"tracestate,omitempty"`
	State       string `json:"state"`
	G           int64  `json:"g,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

func post(ctx context.Context, url string, in any, out any, hdr http.Header) error {
	b, _ := json.Marshal(in)
	req, _ := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(b))
	for k, v := range hdr {
		req.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: %d %s", url, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if out != nil {
		return json.Unmarshal(body, out)
	}
	return nil
}

func gateway() {
	coord := env("COORD", "http://coordinator:8090")
	svcs := []string{env("HOTEL", "http://hotel:8080"), env("PRICING", "http://pricing:8080"), env("ROOM", "http://room:8080")}
	names := []string{"hotel", "pricing", "room"}
	ids := []int{1, 1, 10}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /workflow", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		target, v := r.URL.Query().Get("target"), r.URL.Query().Get("v")
		fail, hold := r.URL.Query().Get("fail"), r.URL.Query().Get("hold") == "1"
		res := wfResult{State: "ORDINARY"}
		hdr := http.Header{}
		if target != "" {
			var cr struct {
				GID, TraceParent, TraceState string
			}
			if err := post(ctx, coord+"/traces", map[string]any{"target": target}, &cr, nil); err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			res.GID, res.TraceParent, res.TraceState = cr.GID, cr.TraceParent, cr.TraceState
			hdr.Set("traceparent", cr.TraceParent)
			hdr.Set("tracestate", cr.TraceState)
		}
		var failed error
		for i, s := range svcs {
			u := fmt.Sprintf("%s/item/%d?v=%s", s, ids[i], v)
			if fail == names[i] {
				u += "&fail=1"
			}
			if err := post(ctx, u, nil, nil, hdr); err != nil {
				failed = err
				break
			}
		}
		if target == "" {
			if failed != nil {
				http.Error(w, failed.Error(), 500)
				return
			}
			_ = json.NewEncoder(w).Encode(res)
			return
		}
		if hold && failed == nil {
			res.State = "ACTIVE"
			_ = json.NewEncoder(w).Encode(res)
			return
		}
		var d wfResult
		var err error
		if failed != nil {
			err = post(ctx, coord+"/traces/"+res.GID+"/abort", map[string]string{"reason": failed.Error()}, &d, nil)
		} else {
			err = post(ctx, coord+"/traces/"+res.GID+"/finalize", nil, &d, nil)
		}
		if err != nil {
			// The outcome is unknown to the gateway: it is in the
			// coordinator's store, GET /traces/{gid} tells.
			res.State, res.Reason = "UNKNOWN", err.Error()
		} else {
			res.State, res.G, res.Reason = d.State, d.G, d.Reason
		}
		_ = json.NewEncoder(w).Encode(res)
	})
	log.Print("gateway on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

// ---------------------------------------------------------------------------
// Runner

type rn struct {
	failed  int
	passed  int
	gateway string
	coord   string
	proxies map[string]string
	dbs     map[string]*sql.DB
}

func (r *rn) check(name string, ok bool, format string, args ...any) {
	if ok {
		r.passed++
		log.Printf("PASS %s: %s", name, fmt.Sprintf(format, args...))
	} else {
		r.failed++
		log.Printf("FAIL %s: %s", name, fmt.Sprintf(format, args...))
	}
}

func (r *rn) workflow(target string, v int, extra string) (*wfResult, error) {
	var out wfResult
	err := post(context.Background(), fmt.Sprintf("%s/workflow?target=%s&v=%d%s", r.gateway, target, v, extra), nil, &out, nil)
	return &out, err
}

func (r *rn) db(db, branch string) *sql.DB {
	k := db + branch
	if r.dbs[k] == nil {
		user := "app"
		if branch != "" {
			user += "+" + branch
		}
		d, err := sql.Open("mysql", fmt.Sprintf("%s:app@tcp(%s)/app?timeout=5s&readTimeout=20s", user, r.proxies[db]))
		if err != nil {
			log.Fatal(err)
		}
		r.dbs[k] = d
	}
	return r.dbs[k]
}

var reads = map[string]string{"a": "SELECT stars FROM hotels WHERE hotel_id = 1", "b": "SELECT amount FROM prices WHERE hotel_id = 1", "c": "SELECT booked FROM rooms WHERE room_id = 10"}

// values reads the workflow's three values on branch at snapshot s (-1:
// latest), each on its own database.
func (r *rn) values(branch string, s int64) ([3]int, error) {
	var out [3]int
	for i, db := range []string{"a", "b", "c"} {
		conn, err := r.db(db, branch).Conn(context.Background())
		if err != nil {
			return out, err
		}
		if s >= 0 {
			if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("BRANCH SNAPSHOT %d", s)); err != nil {
				conn.Close()
				return out, err
			}
		}
		err = conn.QueryRowContext(context.Background(), reads[db]).Scan(&out[i])
		if s >= 0 {
			_, _ = conn.ExecContext(context.Background(), "BRANCH SNAPSHOT LATEST")
		}
		conn.Close()
		if err != nil {
			return out, fmt.Errorf("%s: %w", db, err)
		}
	}
	return out, nil
}

func (r *rn) snapshot() int64 {
	resp, err := http.Get(r.coord + "/snapshot")
	if err != nil {
		return -1
	}
	defer resp.Body.Close()
	var s struct{ S int64 }
	_ = json.NewDecoder(resp.Body).Decode(&s)
	return s.S
}

func (r *rn) traceState(gid string) string {
	resp, err := http.Get(r.coord + "/traces/" + gid)
	if err != nil {
		return "UNREACHABLE"
	}
	defer resp.Body.Close()
	var s struct{ State string }
	_ = json.NewDecoder(resp.Body).Decode(&s)
	return s.State
}

// observe runs snapshot observers until stop is closed and returns the
// number of observations and of inconsistent ones.
func (r *rn) observe(stop chan struct{}) func() (int64, int64, []string) {
	var n, bad atomic.Int64
	var mu sync.Mutex
	var ex []string
	var wg sync.WaitGroup
	for o := 0; o < 2; o++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				s := r.snapshot()
				v, err := r.values("feature", s)
				if err != nil {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				n.Add(1)
				if v[0] != v[1] || v[1] != v[2] {
					bad.Add(1)
					mu.Lock()
					ex = append(ex, fmt.Sprintf("S=%d %v", s, v))
					mu.Unlock()
				}
			}
		}()
	}
	return func() (int64, int64, []string) { wg.Wait(); return n.Load(), bad.Load(), ex }
}

func runner(phase string) int {
	r := &rn{gateway: env("GATEWAY", "http://gateway:8080"), coord: env("COORD", "http://coordinator:8090"),
		proxies: map[string]string{"a": env("PROXY_A", "proxy-a:3307"), "b": env("PROXY_B", "proxy-b:3307"), "c": env("PROXY_C", "proxy-c:3307")},
		dbs:     map[string]*sql.DB{}}
	switch phase {
	case "setup":
		r.setup()
	case "basic":
		r.basic()
	case "crash-check":
		r.crashCheck()
	case "hold":
		r.hold()
	case "finalize-held":
		r.finalizeHeld()
	case "after-restart":
		r.afterRestart()
	}
	log.Printf("phase %s: %d passed, %d failed", phase, r.passed, r.failed)
	if r.failed > 0 {
		return 1
	}
	return 0
}

var schema = map[string][]string{
	"a": {"CREATE TABLE hotels (hotel_id INT PRIMARY KEY, name VARCHAR(20) NOT NULL, stars INT NOT NULL)", "INSERT INTO hotels VALUES (1, 'Alpha', 0), (2, 'Beta', 4)"},
	"b": {"CREATE TABLE prices (hotel_id INT PRIMARY KEY, amount INT NOT NULL)", "INSERT INTO prices VALUES (1, 0), (2, 150)"},
	"c": {"CREATE TABLE rooms (room_id INT PRIMARY KEY, hotel_id INT NOT NULL, booked INT NOT NULL)", "INSERT INTO rooms VALUES (10, 1, 0), (20, 2, 0)"},
}

func (r *rn) setup() {
	for _, db := range []string{"a", "b", "c"} {
		raw, err := sql.Open("mysql", fmt.Sprintf("root:root@tcp(%s)/app", env("MYSQL_"+strings.ToUpper(db), "mysql-"+db+":3306")))
		if err != nil {
			log.Fatal(err)
		}
		for _, s := range schema[db] {
			if _, err := raw.Exec(s); err != nil {
				log.Fatalf("%s: %v", db, err)
			}
		}
		raw.Close()
		tables := map[string]string{"a": "hotels", "b": "prices", "c": "rooms"}[db]
		_, err = r.db(db, "").Exec("BRANCH MANAGE " + tables)
		r.check("setup", err == nil, "%s: BRANCH MANAGE %s: %v", db, tables, err)
	}
	err := post(context.Background(), r.coord+"/branches", map[string]string{"name": "feature", "parent": "integration"}, nil, nil)
	r.check("setup", err == nil, "global branch feature: %v", err)
}

func (r *rn) basic() {
	// A: a workflow across three services and three databases commits
	// atomically; shared integration is unchanged.
	res, err := r.workflow("feature", 1, "")
	v, _ := r.values("feature", -1)
	sh, _ := r.values("", -1)
	r.check("A commit", err == nil && res.State == "COMMITTED" && v == [3]int{1, 1, 1} && sh == [3]int{0, 0, 0},
		"%+v feature=%v integration=%v %v", res, v, sh, err)
	before, _ := r.values("feature", res.G-1)
	r.check("A snapshot", before == [3]int{0, 0, 0}, "state at snapshot g-1 = %v", before)

	// B: the room service fails; the gateway aborts; nothing is visible.
	res, err = r.workflow("feature", 2, "&fail=room")
	v, _ = r.values("feature", -1)
	r.check("B abort", err == nil && res.State == "ABORTED" && v == [3]int{1, 1, 1}, "%+v feature=%v", res, v)

	// C: two conflicting workflows at once: at most one commits.
	var wg sync.WaitGroup
	rs := make([]*wfResult, 2)
	for i := range rs {
		wg.Add(1)
		go func(i int) { defer wg.Done(); rs[i], _ = r.workflow("feature", 10+i, "") }(i)
	}
	wg.Wait()
	commits := 0
	for _, x := range rs {
		if x != nil && x.State == "COMMITTED" {
			commits++
		}
	}
	v, _ = r.values("feature", -1)
	r.check("C conflict", commits <= 1 && v[0] == v[1] && v[1] == v[2], "%d committed, feature=%v", commits, v)

	// D: an ordinary request (no trace) on shared integration.
	res, err = r.workflow("", 7, "")
	sh, _ = r.values("", -1)
	r.check("D ordinary", err == nil && sh == [3]int{7, 7, 7}, "integration=%v %v", sh, err)

	// E: observers at global snapshots during 20 committing workflows.
	stop := make(chan struct{})
	wait := r.observe(stop)
	for i := 0; i < 20; i++ {
		_, _ = r.workflow("feature", 100+i, "")
	}
	close(stop)
	n, bad, ex := wait()
	r.check("E observers", n > 0 && bad == 0, "%d observations, %d inconsistent %v", n, bad, ex)
}

// crashCheck runs after the coordinator was started with a crash point:
// the workflow's finalization kills the coordinator; after its restart,
// recovery decides and every database converges. Observers never see a
// partial state.
func (r *rn) crashCheck() {
	stop := make(chan struct{})
	wait := r.observe(stop)
	res, err := r.workflow("feature", 500, "")
	r.check("F gateway", err == nil && res.State == "UNKNOWN", "gateway sees %+v %v", res, err)
	st := ""
	for i := 0; i < 120 && st != "COMMITTED"; i++ {
		time.Sleep(500 * time.Millisecond)
		st = r.traceState(res.GID)
	}
	var v [3]int
	for i := 0; i < 60; i++ {
		if v, err = r.values("feature", -1); err == nil && v == [3]int{500, 500, 500} {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	close(stop)
	n, bad, ex := wait()
	r.check("F coordinator crash", st == "COMMITTED" && v == [3]int{500, 500, 500} && bad == 0,
		"trace %s, feature=%v, %d observations, %d inconsistent %v", st, v, n, bad, ex)
}

// hold starts a workflow without finalizing it and saves its id.
func (r *rn) hold() {
	res, err := r.workflow("feature", 600, "&hold=1")
	r.check(scen()+" hold", err == nil && res.State == "ACTIVE", "%+v %v", res, err)
	_ = os.WriteFile("/tmp/held", []byte(res.GID), 0o644)
	if p := env("HELD_FILE", ""); p != "" {
		_ = os.WriteFile(p, []byte(res.GID), 0o644)
	}
}

func heldGID() string {
	b, _ := os.ReadFile(env("HELD_FILE", "/tmp/held"))
	return strings.TrimSpace(string(b))
}

// finalizeHeld runs while one participant (proxy or database) is down: the
// trace must abort, and the reachable databases must show nothing of it.
func (r *rn) finalizeHeld() {
	gid := heldGID()
	var d wfResult
	err := post(context.Background(), r.coord+"/traces/"+gid+"/finalize", nil, &d, nil)
	r.check(scen()+" finalize with a participant down", err == nil && d.State == "ABORTED", "%+v %v", d, err)
	ok := true
	for _, db := range []string{"a", "b", "c"} {
		var x int
		if err := r.db(db, "feature").QueryRow(reads[db]).Scan(&x); err == nil && x == 600 {
			ok = false
		}
	}
	r.check(scen()+" nothing visible", ok, "no database shows the aborted trace")
}

func (r *rn) afterRestart() {
	var v [3]int
	var err error
	for i := 0; i < 60; i++ {
		if v, err = r.values("feature", -1); err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	r.check(scen()+" recovery", err == nil && v[0] == v[1] && v[1] == v[2] && v[0] != 600, "feature=%v %v", v, err)
	// A service connection whose database restarted fails once (the proxy
	// then closes it, as MySQL does); that workflow aborts cleanly. The next
	// one must commit.
	var res *wfResult
	var tries []string
	for i := 0; i < 3; i++ {
		res, err = r.workflow("feature", 700, "")
		if err == nil && res.State == "COMMITTED" {
			break
		}
		if err == nil && res.State != "ABORTED" {
			break // anything but a clean abort is a failure
		}
		tries = append(tries, fmt.Sprintf("%+v %v", res, err))
	}
	r.check(scen()+" service resumes", err == nil && res.State == "COMMITTED", "%+v %v (earlier attempts: %v)", res, err, tries)
	v, _ = r.values("feature", -1)
	r.check(scen()+" consistent", v == [3]int{700, 700, 700}, "feature=%v", v)
}

// scen labels the participant-outage phases (G: proxy down, H: database down).
func scen() string { return env("SCENARIO", "G") }
