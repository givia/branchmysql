// Command bmdemo is the end-to-end demonstration of trace-scoped branching
// (docs/TRACE_ARCHITECTURE.md): three small services (hotel, pricing, room),
// an HTTP gateway, and a runner that plays scenarios A-L against them.
//
//	bmdemo service   SERVICE=hotel|pricing|room, DSN=user:pass@tcp(proxy)/app
//	bmdemo gateway   instance URLs in HOTEL_AWARE, HOTEL_LEGACY, PRICING_AWARE,
//	                 PRICING_LEGACY, ROOM_AWARE, ROOM_LEGACY; COORD=coordinator URL
//	bmdemo runner    ADMIN_DSN (proxy, user app), GATEWAY, COORD
//
// The services contain no branch-specific logic. They use the generic tracing
// instrumentation of pkg/bmtrace (W3C trace context from HTTP headers into
// SQL comments). Whether a service is "aware" or "legacy" is not known to it:
// it is the trace role of the database user it connects as, configured in
// the proxy. The same service code therefore runs as either, which is how
// scenario L migrates services one at a time.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/givia/branchmysql/pkg/bmtrace"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: bmdemo service|gateway|runner")
	}
	switch os.Args[1] {
	case "service":
		runService()
	case "gateway":
		runGateway()
	case "runner":
		os.Exit(runRunner())
	default:
		log.Fatalf("unknown mode %q", os.Args[1])
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func openDB(dsn string) *sql.DB {
	for i := 0; ; i++ {
		db, err := sql.Open("mysql", dsn)
		if err == nil {
			if err = db.Ping(); err == nil {
				db.SetMaxOpenConns(8)
				return db
			}
		}
		if i > 120 {
			log.Fatalf("database: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Services

type service struct {
	name string
	db   bmtrace.DB
}

type room struct {
	ID        int     `json:"room_id"`
	Hotel     int     `json:"hotel_id"`
	Number    int     `json:"number"`
	Price     float64 `json:"price"`
	Available bool    `json:"available"`
}

func runService() {
	s := &service{name: env("SERVICE", "room"), db: bmtrace.DB{DB: openDB(env("DSN", "room:room@tcp(proxy:3307)/app"))}}
	mux := http.NewServeMux()
	switch s.name {
	case "hotel":
		mux.HandleFunc("GET /hotels/{id}", s.hotelGet)
		mux.HandleFunc("POST /hotels/{id}/rename", s.hotelRename)
	case "pricing":
		mux.HandleFunc("POST /hotels/{id}/price", s.pricingHotel)
		mux.HandleFunc("POST /hotels/{id}/rooms/price", s.pricingRooms)
	case "room":
		mux.HandleFunc("GET /hotels/{id}/rooms", s.roomList)
		mux.HandleFunc("GET /rooms/{id}", s.roomGet)
		mux.HandleFunc("POST /rooms/{id}/price", s.roomPrice)
		mux.HandleFunc("POST /rooms", s.roomAdd)
		mux.HandleFunc("POST /rooms/{id}/book", s.roomBook)
		mux.HandleFunc("POST /hotels/{id}/rooms/close", s.roomClose)
	default:
		log.Fatalf("unknown service %q", s.name)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"ok": s.name}) })
	addr := env("LISTEN", ":8080")
	log.Printf("%s service on %s", s.name, addr)
	log.Fatal(http.ListenAndServe(addr, bmtrace.Middleware(mux)))
}

func (s *service) fail(w http.ResponseWriter, r *http.Request, code int, err error) {
	// A careless legacy endpoint: with ?swallow=1 it hides database errors
	// and answers 200 (scenario H).
	if r.URL.Query().Get("swallow") == "1" {
		log.Printf("%s: ignoring error: %v", s.name, err)
		writeJSON(w, 200, map[string]any{"ok": true})
		return
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func pathInt(r *http.Request, k string) int {
	n, _ := strconv.Atoi(r.PathValue(k))
	return n
}

func body(r *http.Request, v any) error { return json.NewDecoder(r.Body).Decode(v) }

func (s *service) hotelGet(w http.ResponseWriter, r *http.Request) {
	var name string
	var price float64
	err := s.db.QueryRowContext(r.Context(), "SELECT name, price FROM hotels WHERE hotel_id = ?", pathInt(r, "id")).Scan(&name, &price)
	if err != nil {
		s.fail(w, r, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"name": name, "price": price})
}

func (s *service) exec(w http.ResponseWriter, r *http.Request, q string, args ...any) {
	res, err := s.db.ExecContext(r.Context(), q, args...)
	if err != nil {
		s.fail(w, r, 500, err)
		return
	}
	n, _ := res.RowsAffected()
	writeJSON(w, 200, map[string]any{"ok": true, "affected": n})
}

func (s *service) hotelRename(w http.ResponseWriter, r *http.Request) {
	var b struct{ Name string }
	if err := body(r, &b); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	s.exec(w, r, "UPDATE hotels SET name = ? WHERE hotel_id = ?", b.Name, pathInt(r, "id"))
}

func (s *service) pricingHotel(w http.ResponseWriter, r *http.Request) {
	var b struct{ Factor float64 }
	if err := body(r, &b); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	s.exec(w, r, "UPDATE hotels SET price = ROUND(price * ?, 2) WHERE hotel_id = ?", b.Factor, pathInt(r, "id"))
}

func (s *service) pricingRooms(w http.ResponseWriter, r *http.Request) {
	var b struct{ Delta float64 }
	if err := body(r, &b); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	s.exec(w, r, "UPDATE rooms SET price = price + ? WHERE hotel_id = ?", b.Delta, pathInt(r, "id"))
}

func (s *service) roomList(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.QueryContext(r.Context(), "SELECT room_id, hotel_id, number, price, available FROM rooms WHERE hotel_id = ? ORDER BY room_id", pathInt(r, "id"))
	if err != nil {
		s.fail(w, r, 500, err)
		return
	}
	defer rows.Close()
	out := []room{}
	for rows.Next() {
		var x room
		if err := rows.Scan(&x.ID, &x.Hotel, &x.Number, &x.Price, &x.Available); err != nil {
			s.fail(w, r, 500, err)
			return
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		s.fail(w, r, 500, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *service) roomGet(w http.ResponseWriter, r *http.Request) {
	var x room
	err := s.db.QueryRowContext(r.Context(), "SELECT room_id, hotel_id, number, price, available FROM rooms WHERE room_id = ?", pathInt(r, "id")).
		Scan(&x.ID, &x.Hotel, &x.Number, &x.Price, &x.Available)
	if err != nil {
		s.fail(w, r, 500, err)
		return
	}
	writeJSON(w, 200, x)
}

func (s *service) roomPrice(w http.ResponseWriter, r *http.Request) {
	var b struct{ Price float64 }
	if err := body(r, &b); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	s.exec(w, r, "UPDATE rooms SET price = ? WHERE room_id = ?", b.Price, pathInt(r, "id"))
}

func (s *service) roomAdd(w http.ResponseWriter, r *http.Request) {
	var x room
	if err := body(r, &x); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	s.exec(w, r, "INSERT INTO rooms (room_id, hotel_id, number, price, available) VALUES (?, ?, ?, ?, 1)", x.ID, x.Hotel, x.Number, x.Price)
}

func (s *service) roomClose(w http.ResponseWriter, r *http.Request) {
	var b struct{ Below float64 }
	if err := body(r, &b); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	s.exec(w, r, "UPDATE rooms SET available = 0 WHERE hotel_id = ? AND price < ?", pathInt(r, "id"), b.Below)
}

// roomBook is a local transaction of three statements.
func (s *service) roomBook(w http.ResponseWriter, r *http.Request) {
	var b struct{ Guest string }
	if err := body(r, &b); err != nil {
		s.fail(w, r, 400, err)
		return
	}
	ctx := r.Context()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.fail(w, r, 500, err)
		return
	}
	defer tx.Rollback()
	var avail bool
	if err := tx.QueryRowContext(ctx, "SELECT available FROM rooms WHERE room_id = ? FOR UPDATE", pathInt(r, "id")).Scan(&avail); err != nil {
		s.fail(w, r, 500, err)
		return
	}
	if !avail {
		s.fail(w, r, 409, errors.New("room not available"))
		return
	}
	if _, err := tx.ExecContext(ctx, "UPDATE rooms SET available = 0 WHERE room_id = ?", pathInt(r, "id")); err != nil {
		s.fail(w, r, 500, err)
		return
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO bookings (room_id, guest) VALUES (?, ?)", pathInt(r, "id"), b.Guest)
	if err != nil {
		s.fail(w, r, 500, err)
		return
	}
	id, _ := res.LastInsertId()
	if err := tx.Commit(); err != nil {
		s.fail(w, r, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "booking": id})
}

// ---------------------------------------------------------------------------
// Gateway

// configs maps a migration configuration to the role of each service's
// instance (scenario L). "default" is hotel and pricing aware, room legacy.
var configs = map[string]map[string]string{
	"default":    {"hotel": "aware", "pricing": "aware", "room": "legacy"},
	"all-legacy": {"hotel": "legacy", "pricing": "legacy", "room": "legacy"},
	"one-aware":  {"hotel": "aware", "pricing": "legacy", "room": "legacy"},
	"two-aware":  {"hotel": "aware", "pricing": "aware", "room": "legacy"},
	"all-aware":  {"hotel": "aware", "pricing": "aware", "room": "aware"},
}

type step struct {
	Svc    string          `json:"svc"`
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body,omitempty"`
}

type stepResult struct {
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body"`
}

type runReq struct {
	Target string `json:"target"` // "" = ordinary, untraced request
	Config string `json:"config"`
	Steps  []step `json:"steps"`
	Hold   bool   `json:"hold"` // do not finalize (the runner finalizes later)
	TraceID string `json:"trace_id"` // continue a held trace
}

type runResp struct {
	TraceID string       `json:"trace_id,omitempty"`
	State   string       `json:"state"`
	Reason  string       `json:"reason,omitempty"`
	Steps   []stepResult `json:"steps"`
}

type gateway struct {
	coord string
	urls  map[string]string // svc/role -> base URL
	mu    sync.Mutex
	held  map[string]*bmtrace.Context
}

func runGateway() {
	g := &gateway{coord: env("COORD", "http://coordinator:8090"), urls: map[string]string{}, held: map[string]*bmtrace.Context{}}
	for _, svc := range []string{"hotel", "pricing", "room"} {
		for _, role := range []string{"aware", "legacy"} {
			g.urls[svc+"/"+role] = os.Getenv(strings.ToUpper(svc + "_" + role))
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /run", g.run)
	mux.HandleFunc("POST /finalize/{id}", g.finalize)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"ok": "gateway"}) })
	addr := env("LISTEN", ":8080")
	log.Printf("gateway on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func post(ctx context.Context, url string, in, out any) (int, error) {
	var rd io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, rd)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if out != nil {
		_ = json.Unmarshal(data, out)
	}
	return resp.StatusCode, nil
}

type coordTrace struct {
	TraceID     string `json:"trace_id"`
	State       string `json:"state"`
	Reason      string `json:"reason"`
	TraceParent string `json:"traceparent"`
	TraceState  string `json:"tracestate"`
	Error       string `json:"error"`
}

func (g *gateway) run(w http.ResponseWriter, r *http.Request) {
	var req runReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	cfg := configs[req.Config]
	if cfg == nil {
		cfg = configs["default"]
	}
	ctx := r.Context()
	resp := runResp{State: "UNTRACED"}
	var tc *bmtrace.Context
	switch {
	case req.TraceID != "":
		g.mu.Lock()
		tc = g.held[req.TraceID]
		g.mu.Unlock()
		if tc == nil {
			writeJSON(w, 404, map[string]string{"error": "unknown held trace"})
			return
		}
		resp.TraceID = req.TraceID
	case req.Target != "":
		var t coordTrace
		code, err := post(ctx, g.coord+"/traces", map[string]any{"target": req.Target, "ttl_seconds": 300}, &t)
		if err != nil || code != 201 {
			writeJSON(w, 502, map[string]any{"error": fmt.Sprintf("coordinator: %v %d %s", err, code, t.Error)})
			return
		}
		tc = &bmtrace.Context{TraceParent: t.TraceParent, TraceState: t.TraceState}
		resp.TraceID = t.TraceID
	}
	if tc != nil {
		ctx = bmtrace.With(ctx, tc)
	}
	failed := ""
	for i, st := range req.Steps {
		base := g.urls[st.Svc+"/"+cfg[st.Svc]]
		var rd io.Reader
		if len(st.Body) > 0 {
			rd = bytes.NewReader(st.Body)
		}
		hr, _ := http.NewRequestWithContext(ctx, st.Method, base+st.Path, rd)
		hr.Header.Set("Content-Type", "application/json")
		bmtrace.Inject(ctx, hr)
		res, err := http.DefaultClient.Do(hr)
		if err != nil {
			resp.Steps = append(resp.Steps, stepResult{Status: 0, Body: json.RawMessage(strconv.Quote(err.Error()))})
			failed = fmt.Sprintf("step %d (%s %s): %v", i+1, st.Svc, st.Path, err)
			break
		}
		data, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if !json.Valid(data) {
			data = []byte(strconv.Quote(string(data)))
		}
		resp.Steps = append(resp.Steps, stepResult{Status: res.StatusCode, Body: data})
		if res.StatusCode >= 400 {
			failed = fmt.Sprintf("step %d (%s %s) answered %d", i+1, st.Svc, st.Path, res.StatusCode)
			break
		}
	}
	if resp.TraceID == "" {
		code := 200
		if failed != "" {
			resp.State, resp.Reason, code = "FAILED", failed, 502
		}
		writeJSON(w, code, resp)
		return
	}
	if failed != "" {
		// A failed step invalidates the whole request.
		var t coordTrace
		_, _ = post(ctx, g.coord+"/traces/"+resp.TraceID+"/abort", map[string]string{"reason": "gateway: " + failed}, &t)
	} else if req.Hold {
		g.mu.Lock()
		g.held[resp.TraceID] = tc
		g.mu.Unlock()
		resp.State = "ACTIVE"
		writeJSON(w, 200, resp)
		return
	}
	g.finish(ctx, w, &resp)
}

// finish finalizes a trace. Its outcome is the coordinator's, whatever the
// services answered: a swallowed error still fails the request.
func (g *gateway) finish(ctx context.Context, w http.ResponseWriter, resp *runResp) {
	var t coordTrace
	code, err := post(ctx, g.coord+"/traces/"+resp.TraceID+"/finalize", nil, &t)
	if err != nil || code != 200 {
		resp.State, resp.Reason = "UNKNOWN", fmt.Sprintf("finalize: %v %d %s", err, code, t.Error)
		writeJSON(w, 504, resp)
		return
	}
	resp.State, resp.Reason = t.State, t.Reason
	status := 200
	if t.State != "COMMITTED" {
		status = 409
	}
	writeJSON(w, status, resp)
}

func (g *gateway) finalize(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	g.mu.Lock()
	delete(g.held, id)
	g.mu.Unlock()
	g.finish(r.Context(), w, &runResp{TraceID: id})
}
