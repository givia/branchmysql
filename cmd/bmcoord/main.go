// Command bmcoord is the trace coordinator: an HTTP API over the trace
// tables in MySQL (the authoritative store). Any number of instances may run;
// all decisions are transactions in MySQL.
//
//	POST /traces                {"target": "feature-A", "traceparent": "...", "ttl_seconds": 300}
//	GET  /traces/{id}
//	POST /traces/{id}/finalize  prepare + publish (idempotent)
//	POST /traces/{id}/abort     {"reason": "..."}
//
// Responses are a trace object: trace_id, state (effective), reason,
// traceparent and tracestate (on create, for propagation), published_rev.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/trace"
)

type server struct {
	addr, user, pass, db string
	coord                *trace.Coordinator
	pool                 chan *client.Conn
	faults               bool
}

func (s *server) conn() (*client.Conn, error) {
	select {
	case c := <-s.pool:
		if err := c.Ping(); err == nil {
			return c, nil
		}
		c.Close()
	default:
	}
	return client.Connect(s.addr, s.user, s.pass, s.db)
}

func (s *server) put(c *client.Conn, err error) {
	if err != nil {
		c.Close() // state unknown (e.g. open transaction): never reuse
		return
	}
	select {
	case s.pool <- c:
	default:
		c.Close()
	}
}

type traceJSON struct {
	TraceID      string `json:"trace_id"`
	State        string `json:"state"`
	StoredState  string `json:"stored_state"`
	Reason       string `json:"reason,omitempty"`
	TraceParent  string `json:"traceparent,omitempty"`
	TraceState   string `json:"tracestate,omitempty"`
	TargetBranch int64  `json:"target_branch"`
	TargetStart  int64  `json:"target_start_revision"`
	SharedStart  int64  `json:"shared_start_revision"`
	StartSeq     int64  `json:"start_seq"`
	CommitSeq    int64  `json:"commit_seq,omitempty"`
	PublishedRev int64  `json:"published_revision,omitempty"`
}

func toJSON(t *trace.Trace) traceJSON {
	reason := t.Reason
	if reason == "" {
		reason = t.AbortPending
	}
	j := traceJSON{TraceID: t.TraceID, State: t.Effective(), StoredState: t.State, Reason: reason,
		TargetBranch: t.Target, TargetStart: t.TargetStart, SharedStart: t.SharedStart, StartSeq: t.PK,
		CommitSeq: t.CommitSeq, PublishedRev: t.PublishedRev}
	if t.Token != "" {
		j.TraceParent = fmt.Sprintf("00-%s-%016x-01", t.TraceID, time.Now().UnixNano())
		j.TraceState = "bm=" + t.Token
	}
	return j
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, err error) {
	reply(w, code, map[string]string{"error": err.Error()})
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(r.URL.Path, "/")
	parts := strings.Split(path, "/")
	if parts[0] == "healthz" {
		reply(w, 200, map[string]string{"ok": "yes"})
		return
	}
	if parts[0] == "debug" && len(parts) == 2 && parts[1] == "crash" && s.faults && r.Method == http.MethodPost {
		var req struct {
			Point string `json:"point"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		trace.Hooks = func(point string) error {
			if point == req.Point {
				log.Printf("debug: crashing at %s", point)
				os.Exit(3)
			}
			return nil
		}
		reply(w, 200, map[string]string{"armed": req.Point})
		return
	}
	if parts[0] != "traces" {
		fail(w, 404, fmt.Errorf("not found"))
		return
	}
	c, err := s.conn()
	if err != nil {
		fail(w, 503, err)
		return
	}
	var opErr error
	defer func() { s.put(c, opErr) }()
	switch {
	case len(parts) == 1 && r.Method == http.MethodPost:
		var req struct {
			Target      string `json:"target"`
			TraceParent string `json:"traceparent"`
			TTL         int    `json:"ttl_seconds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			fail(w, 400, err)
			return
		}
		id := ""
		if req.TraceParent != "" {
			f := strings.Split(req.TraceParent, "-")
			if len(f) != 4 {
				fail(w, 400, fmt.Errorf("malformed traceparent"))
				return
			}
			id = f[1]
		}
		t, err := s.coord.Create(c, req.Target, id, time.Duration(req.TTL)*time.Second)
		if err != nil {
			opErr = err
			fail(w, 409, err)
			return
		}
		reply(w, 201, toJSON(t))
	case len(parts) == 2 && r.Method == http.MethodGet:
		t, err := s.coord.Get(c, parts[1])
		s.answer(w, t, err, &opErr)
	case len(parts) == 3 && parts[2] == "finalize" && r.Method == http.MethodPost:
		t, err := s.coord.Finalize(c, parts[1])
		if err == nil && t != nil && (t.State == trace.Committed || t.State == trace.Aborted) {
			id := parts[1]
			go s.cleanup(id) // the outcome is durable; cleanup is not part of it
		}
		s.answer(w, t, err, &opErr)
	case len(parts) == 3 && parts[2] == "abort" && r.Method == http.MethodPost:
		var req struct {
			Reason string `json:"reason"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Reason == "" {
			req.Reason = "aborted by request"
		}
		t, err := s.coord.Abort(c, parts[1], req.Reason)
		if err == nil && t != nil && t.State == trace.Aborted {
			go s.cleanup(parts[1])
		}
		s.answer(w, t, err, &opErr)
	default:
		fail(w, 404, fmt.Errorf("not found"))
	}
}

func (s *server) answer(w http.ResponseWriter, t *trace.Trace, err error, opErr *error) {
	if err != nil {
		*opErr = err
		fail(w, 500, err)
		return
	}
	if t == nil {
		fail(w, 404, fmt.Errorf("unknown trace"))
		return
	}
	reply(w, 200, toJSON(t))
}

func (s *server) cleanup(id string) {
	c, err := s.conn()
	if err != nil {
		return
	}
	err = s.coord.Cleanup(c, id)
	if err != nil {
		log.Printf("cleanup %s: %v (recovery will retry)", id, err)
	}
	s.put(c, err)
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	listen := flag.String("listen", env("BMC_LISTEN", ":8090"), "HTTP listen address")
	backend := flag.String("backend", env("BM_BACKEND", "127.0.0.1:3306"), "MySQL address")
	user := flag.String("backend-user", env("BM_BACKEND_USER", "root"), "MySQL user")
	pass := flag.String("backend-password", env("BM_BACKEND_PASSWORD", ""), "MySQL password")
	db := flag.String("db", env("BM_DB", "app"), "branched database")
	metaDB := flag.String("meta-db", env("BM_META_DB", ""), "metadata schema (default: -db)")
	root := flag.String("root-branch", env("BM_ROOT_BRANCH", "integration"), "shared integration branch")
	lockWait := flag.Int("lock-wait", 10, "seconds finalization waits for a running participant")
	recoverEvery := flag.Duration("recover-every", 5*time.Second, "recovery interval")
	stale := flag.Duration("recover-stale", 30*time.Second, "a PREPARING trace older than this is resumed by recovery")
	faults := flag.Bool("debug-faults", env("BMC_DEBUG_FAULTS", "") != "", "TESTING ONLY: enable POST /debug/crash {\"point\": ...}, which makes the process exit at that point")
	flag.Parse()

	cat := catalog.New(*db, *root, *metaDB)
	s := &server{addr: *backend, user: *user, pass: *pass, db: *db, coord: &trace.Coordinator{Cat: cat, LockWait: *lockWait}, pool: make(chan *client.Conn, 16), faults: *faults}
	for {
		c, err := s.conn()
		if err == nil {
			if err = cat.Load(c); err == nil {
				err = trace.Bootstrap(c, cat)
			}
			s.put(c, err)
		}
		if err == nil {
			break
		}
		log.Printf("waiting for the backend: %v", err)
		time.Sleep(2 * time.Second)
	}
	go func() {
		for range time.Tick(*recoverEvery) {
			c, err := s.conn()
			if err != nil {
				continue
			}
			changed, err := s.coord.Recover(c, *stale)
			if len(changed) > 0 {
				log.Printf("recovery: %v", changed)
			}
			if err != nil {
				log.Printf("recovery: %v", err)
			}
			s.put(c, err)
		}
	}()
	log.Printf("trace coordinator on %s (database %s)", *listen, *db)
	log.Fatal(http.ListenAndServe(*listen, s))
}
