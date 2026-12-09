package dtrace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HTTP transport. Refusals (*Error) travel as 409 with their code; any
// other failure as 500; a call that gets no answer is ErrUnavailable
// (outcome unknown) on the client side.

type httpErr struct {
	Error string `json:"error"`
	Code  uint16 `json:"code,omitempty"`
}

func writeJSON(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		var de *Error
		st, body := http.StatusInternalServerError, httpErr{Error: err.Error()}
		if errors.As(err, &de) {
			st, body.Code = http.StatusConflict, de.Code
		}
		w.WriteHeader(st)
		_ = json.NewEncoder(w).Encode(body)
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

func call(ctx context.Context, hc *http.Client, method, u string, in, out any) error {
	var body *bytes.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	} else {
		body = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w: %v", method, u, ErrUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var he httpErr
		_ = json.NewDecoder(resp.Body).Decode(&he)
		if resp.StatusCode == http.StatusConflict {
			return &Error{Code: he.Code, Msg: he.Error}
		}
		return fmt.Errorf("%s %s: %s (%d)", method, u, he.Error, resp.StatusCode)
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return fmt.Errorf("%s %s: %w: bad answer: %v", method, u, ErrUnavailable, err)
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Coordinator

// CreateRequest is POST /traces.
type CreateRequest struct {
	Target     string `json:"target"`
	TraceID    string `json:"trace_id,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

// CreateResponse carries the context to propagate.
type CreateResponse struct {
	Created
	TraceParent string `json:"traceparent"`
	TraceState  string `json:"tracestate"`
}

// CoordHandler serves the coordinator's API: the gateway's (create,
// finalize, abort, status, branches, snapshot) and the participants'
// (enlist, decision, abort request).
func CoordHandler(c *Coordinator) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /traces", func(w http.ResponseWriter, r *http.Request) {
		var in CreateRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			writeJSON(w, nil, &Error{Msg: "bad request: " + err.Error()})
			return
		}
		cr, err := c.Create(r.Context(), in.Target, in.TraceID, time.Duration(in.TTLSeconds)*time.Second)
		if err != nil {
			writeJSON(w, nil, err)
			return
		}
		writeJSON(w, &CreateResponse{Created: *cr, TraceParent: fmt.Sprintf("00-%s-%s-01", cr.GID, randomHex(8)), TraceState: "bm=" + cr.Token}, nil)
	})
	mux.HandleFunc("GET /traces/{gid}", func(w http.ResponseWriter, r *http.Request) {
		st, err := c.Status(r.Context(), r.PathValue("gid"))
		if err == nil && st == nil {
			err = &Error{Code: 1049, Msg: "unknown trace"}
		}
		writeJSON(w, st, err)
	})
	mux.HandleFunc("POST /traces/{gid}/finalize", func(w http.ResponseWriter, r *http.Request) {
		d, err := c.Finalize(r.Context(), r.PathValue("gid"))
		writeJSON(w, d, err)
	})
	mux.HandleFunc("POST /traces/{gid}/abort", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Reason string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		if in.Reason == "" {
			in.Reason = "aborted by the gateway"
		}
		d, err := c.Abort(r.Context(), r.PathValue("gid"), in.Reason)
		writeJSON(w, d, err)
	})
	mux.HandleFunc("POST /branches", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Name, Parent string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		err := c.CreateBranch(r.Context(), in.Name, in.Parent)
		writeJSON(w, map[string]string{"branch": in.Name}, err)
	})
	mux.HandleFunc("GET /snapshot", func(w http.ResponseWriter, r *http.Request) {
		s, err := c.Snapshot(r.Context())
		writeJSON(w, s, err)
	})
	mux.HandleFunc("POST /recover", func(w http.ResponseWriter, r *http.Request) {
		ids, err := c.Recover(r.Context(), 0)
		writeJSON(w, map[string]any{"traces": ids}, err)
	})
	// Participant API.
	mux.HandleFunc("POST /enlist", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ GID, Token, DB string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		e, err := c.Enlist(r.Context(), in.GID, in.Token, in.DB)
		writeJSON(w, e, err)
	})
	mux.HandleFunc("GET /decision/{gid}", func(w http.ResponseWriter, r *http.Request) {
		d, err := c.Decision(r.Context(), r.PathValue("gid"))
		writeJSON(w, d, err)
	})
	mux.HandleFunc("POST /abort-request", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ GID, Reason string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		d, err := c.RequestAbort(r.Context(), in.GID, in.Reason)
		writeJSON(w, d, err)
	})
	return mux
}

// CoordClient is CoordAPI over HTTP.
type CoordClient struct {
	Base string // e.g. http://coordinator:8090
	HTTP *http.Client
}

func (c *CoordClient) Enlist(ctx context.Context, gid, token, db string) (*EnlistInfo, error) {
	var out EnlistInfo
	err := call(ctx, c.HTTP, "POST", c.Base+"/enlist", map[string]string{"gid": gid, "token": token, "db": db}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *CoordClient) Decision(ctx context.Context, gid string) (*Decision, error) {
	var out Decision
	if err := call(ctx, c.HTTP, "GET", c.Base+"/decision/"+url.PathEscape(gid), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *CoordClient) Snapshot(ctx context.Context) (*Snapshot, error) {
	var out Snapshot
	if err := call(ctx, c.HTTP, "GET", c.Base+"/snapshot", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *CoordClient) RequestAbort(ctx context.Context, gid, reason string) (*Decision, error) {
	var out Decision
	if err := call(ctx, c.HTTP, "POST", c.Base+"/abort-request", map[string]string{"gid": gid, "reason": reason}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ---------------------------------------------------------------------------
// Participant

// PartHandler serves a participant's API (in each proxy).
func PartHandler(p *Participant) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /prepare/{gid}", func(w http.ResponseWriter, r *http.Request) {
		v, err := p.Prepare(r.Context(), r.PathValue("gid"))
		writeJSON(w, map[string]string{"vote": v}, err)
	})
	mux.HandleFunc("POST /resolve/{gid}", func(w http.ResponseWriter, r *http.Request) {
		st, err := p.Resolve(r.Context(), r.PathValue("gid"))
		writeJSON(w, map[string]string{"state": st}, err)
	})
	mux.HandleFunc("POST /cleanup/{gid}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]string{}, p.Cleanup(r.Context(), r.PathValue("gid")))
	})
	mux.HandleFunc("POST /branches", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Name, Parent string
			S            int64
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		writeJSON(w, map[string]string{}, p.CreateBranch(r.Context(), in.Name, in.Parent, in.S))
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]string{"db": p.Name}, nil)
	})
	return mux
}

// PartClient is PartAPI over HTTP.
type PartClient struct {
	Base string
	HTTP *http.Client
}

func (c *PartClient) Prepare(ctx context.Context, gid string) (string, error) {
	var out struct{ Vote string }
	err := call(ctx, c.HTTP, "POST", c.Base+"/prepare/"+url.PathEscape(gid), nil, &out)
	return out.Vote, err
}

func (c *PartClient) Resolve(ctx context.Context, gid string) (string, error) {
	var out struct{ State string }
	err := call(ctx, c.HTTP, "POST", c.Base+"/resolve/"+url.PathEscape(gid), nil, &out)
	return out.State, err
}

func (c *PartClient) Cleanup(ctx context.Context, gid string) error {
	return call(ctx, c.HTTP, "POST", c.Base+"/cleanup/"+url.PathEscape(gid), nil, nil)
}

func (c *PartClient) CreateBranch(ctx context.Context, name, parent string, s int64) error {
	return call(ctx, c.HTTP, "POST", c.Base+"/branches", map[string]any{"name": name, "parent": parent, "s": s}, nil)
}

// ParseParticipants parses "a=http://host:port,b=…".
func ParseParticipants(s string) map[string]string {
	out := map[string]string{}
	for _, kv := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(strings.TrimSpace(kv), "="); ok {
			out[k] = v
		}
	}
	return out
}
