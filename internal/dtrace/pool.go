package dtrace

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/givia/branchmysql/internal/catalog"
)

// pool is a minimal connection pool of go-mysql client connections.
type pool struct {
	addr, user, pass, db string
	mu                   sync.Mutex
	free                 []*client.Conn
	closed               bool
}

func newPool(addr, user, pass, db string) *pool {
	return &pool{addr: addr, user: user, pass: pass, db: db}
}

func (p *pool) get() (*client.Conn, error) {
	p.mu.Lock()
	if n := len(p.free); n > 0 {
		c := p.free[n-1]
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()
	c, err := client.Connect(p.addr, p.user, p.pass, p.db)
	if err != nil {
		return nil, errors.Join(ErrUnavailable, err)
	}
	return c, nil
}

// put returns a connection; a connection that failed (or is in an unknown
// transaction state) is closed instead.
func (p *pool) put(c *client.Conn, ok bool) {
	if c == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !ok || p.closed || len(p.free) >= 32 {
		c.Close()
		return
	}
	p.free = append(p.free, c)
}

func (p *pool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, c := range p.free {
		c.Close()
	}
	p.free = nil
}

// with runs fn on a pooled connection. A hook crash or an error closes the
// connection (InnoDB rolls back whatever fn left open).
func (p *pool) with(fn func(c *client.Conn) error) error {
	c, err := p.get()
	if err != nil {
		return err
	}
	err = fn(c)
	p.put(c, err == nil)
	return err
}

// TokenSHA is the stored form of a capability token.
func TokenSHA(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// ValidTraceID reports whether s is a W3C trace-id.
func ValidTraceID(s string) bool {
	if len(s) != 32 || s == strings.Repeat("0", 32) {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func q(s string) string { return catalog.QuoteString(s, false) }

func rollback(c *client.Conn) { _, _ = c.Execute("ROLLBACK") }

func begin(c *client.Conn, iso string) error {
	if _, err := c.Execute("SET TRANSACTION ISOLATION LEVEL " + iso); err != nil {
		return err
	}
	_, err := c.Execute("BEGIN")
	return err
}

func isLockTimeout(err error) bool {
	var me *mysql.MyError
	return errors.As(err, &me) && (me.Code == mysql.ER_LOCK_WAIT_TIMEOUT || me.Code == mysql.ER_LOCK_DEADLOCK)
}

func truncate(s string) string {
	if len(s) > 1900 {
		return s[:1900] + "..."
	}
	return s
}

func str(r *mysql.Result, row, col int) string {
	s, _ := r.GetString(row, col)
	return s
}

func num(r *mysql.Result, row, col int) int64 {
	n, _ := r.GetInt(row, col)
	return n
}
