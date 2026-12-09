// Package bmtrace is the generic tracing instrumentation services use to take
// part in BranchMySQL traces. It carries no business logic and nothing
// branch-specific:
//
//   - Middleware reads the W3C traceparent / tracestate headers of an incoming
//     HTTP request into its context;
//   - Inject copies them onto an outgoing request;
//   - DB wraps a *sql.DB: in a traced context every statement gets a
//     sqlcommenter comment with the context, so the proxy can route it.
//
// A traced request is one whose tracestate has a "bm" member (the capability
// token the trace coordinator issued). DB fails closed: a statement of a
// traced request cannot run without its context, and a transaction started
// in a traced request stays bound to it.
package bmtrace

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

// Context is the trace context of a request.
type Context struct {
	TraceParent string // W3C traceparent
	TraceState  string // W3C tracestate (with bm=<token>)
}

// Traced reports whether the context belongs to a BranchMySQL trace.
func (c *Context) Traced() bool { return c != nil && token(c.TraceState) != "" }

// TraceID is the trace-id part of traceparent ("" if malformed).
func (c *Context) TraceID() string {
	if c == nil {
		return ""
	}
	m := reTP.FindStringSubmatch(c.TraceParent)
	if m == nil {
		return ""
	}
	return m[1]
}

var reTP = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$`)

func token(state string) string {
	for _, m := range strings.Split(state, ",") {
		if k, v, ok := strings.Cut(strings.TrimSpace(m), "="); ok && k == "bm" {
			return v
		}
	}
	return ""
}

type key struct{}

// With returns ctx carrying c.
func With(ctx context.Context, c *Context) context.Context { return context.WithValue(ctx, key{}, c) }

// From returns the context's trace context (nil if none).
func From(ctx context.Context) *Context {
	c, _ := ctx.Value(key{}).(*Context)
	return c
}

// ErrBadContext is returned for a malformed traceparent in a traced request.
var ErrBadContext = errors.New("bmtrace: malformed trace context")

// Middleware puts the request's trace context into its context. A request
// with a BranchMySQL tracestate but a malformed traceparent is refused (400):
// it cannot be routed safely.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := &Context{TraceParent: r.Header.Get("traceparent"), TraceState: r.Header.Get("tracestate")}
		if c.TraceParent == "" && c.TraceState == "" {
			next.ServeHTTP(w, r)
			return
		}
		if c.Traced() && c.TraceID() == "" {
			http.Error(w, ErrBadContext.Error(), http.StatusBadRequest)
			return
		}
		next.ServeHTTP(w, r.WithContext(With(r.Context(), c)))
	})
}

// Inject copies the trace context onto an outgoing request.
func Inject(ctx context.Context, r *http.Request) {
	if c := From(ctx); c != nil {
		if c.TraceParent != "" {
			r.Header.Set("traceparent", c.TraceParent)
		}
		if c.TraceState != "" {
			r.Header.Set("tracestate", c.TraceState)
		}
	}
}

// Comment is the sqlcommenter comment for a context ("" if not traced).
func Comment(c *Context) string {
	if !c.Traced() {
		return ""
	}
	return fmt.Sprintf("/*traceparent='%s',tracestate='%s'*/ ", url.QueryEscape(c.TraceParent), url.QueryEscape(c.TraceState))
}

// DB is a *sql.DB whose statements carry the trace context of their ctx.
type DB struct{ *sql.DB }

func (d DB) q(ctx context.Context, query string) (string, error) {
	c := From(ctx)
	if c == nil {
		return query, nil
	}
	if c.Traced() && c.TraceID() == "" {
		return "", ErrBadContext
	}
	return Comment(c) + query, nil
}

// ExecContext runs a statement with the context's trace.
func (d DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	q, err := d.q(ctx, query)
	if err != nil {
		return nil, err
	}
	return d.DB.ExecContext(ctx, q, args...)
}

// QueryContext runs a query with the context's trace.
func (d DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	q, err := d.q(ctx, query)
	if err != nil {
		return nil, err
	}
	return d.DB.QueryContext(ctx, q, args...)
}

// QueryRowContext runs a single-row query with the context's trace.
func (d DB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	q, err := d.q(ctx, query)
	if err != nil {
		q = "SELECT 1 FROM (SELECT 1) AS x WHERE 'bmtrace: malformed trace context' = ''" // returns sql.ErrNoRows
	}
	return d.DB.QueryRowContext(ctx, q, args...)
}

// Tx is a transaction bound to the trace context it was started with.
type Tx struct {
	*sql.Tx
	c *Context
}

// BeginTx starts a transaction; its statements carry the context of ctx.
func (d DB) BeginTx(ctx context.Context, opts *sql.TxOptions) (*Tx, error) {
	tx, err := d.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &Tx{Tx: tx, c: From(ctx)}, nil
}

// ExecContext runs a statement in the transaction.
func (t *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.Tx.ExecContext(ctx, Comment(t.c)+query, args...)
}

// QueryContext runs a query in the transaction.
func (t *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return t.Tx.QueryContext(ctx, Comment(t.c)+query, args...)
}

// QueryRowContext runs a single-row query in the transaction.
func (t *Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return t.Tx.QueryRowContext(ctx, Comment(t.c)+query, args...)
}
