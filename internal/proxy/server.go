// Package proxy implements the BranchMySQL wire-protocol proxy.
package proxy

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"log"
	"math/big"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/dtrace"
	"github.com/givia/branchmysql/internal/rewrite"
	"github.com/givia/branchmysql/internal/trace"
)

// Config configures a proxy instance.
type Config struct {
	BackendAddr     string
	BackendUser     string
	BackendPassword string
	// BackendDB is the database whose tables can be managed (branched).
	BackendDB string

	// Users maps proxy user names to passwords. A client logs in as
	// "user" (default branch) or "user+branch".
	Users map[string]string

	RootBranch    string // name of the root branch (created on bootstrap)
	DefaultBranch string // branch used when the user name has no +branch
	AuthMethod    string // mysql_native_password (default) or caching_sha2_password

	Rewrite rewrite.Options
	Verbose bool

	// TLS for client connections. With TLSCert/TLSKey empty a self-signed
	// certificate is generated at start-up (clients then need to skip
	// verification, e.g. --ssl-mode=REQUIRED or tls=skip-verify). TLSOff
	// disables TLS.
	TLSCert, TLSKey string
	TLSOff          bool

	// LockPurgeInterval: how often idle lock records are deleted (default 1m).
	LockPurgeInterval time.Duration

	// MetaDB is the schema for _bm_* metadata tables (default: BackendDB).
	MetaDB string
	// AutoManage (testing only): every table created through the proxy in
	// BackendDB that can be branched becomes a managed table, and managed
	// tables may be dropped.
	AutoManage bool

	// TraceRoles gives proxy users (services) their trace role: "aware"
	// (traced statements run in the trace's target workspace) or "legacy"
	// (run in both workspaces, validated). Users without a role cannot
	// send traced statements. This is trusted configuration.
	TraceRoles map[string]string
	// TraceRequired: users with a role must send trace context with every
	// statement (no ordinary statements).
	TraceRequired bool
	// TraceLockWait bounds waits for a trace's lock, in seconds (default 10).
	TraceLockWait int

	// Dist makes the proxy a participant of a distributed cluster
	// (docs/DIST_PROTOCOL.md). Nil: single-server mode.
	Dist *DistConfig
}

// BranchSeparator splits "user+branch" login names.
const BranchSeparator = "+"

// Proxy is a running BranchMySQL instance.
type Proxy struct {
	cfg        Config
	cat        *catalog.Catalog
	srv        *server.Server
	preds      *predRegistry
	purgeEvery time.Duration
	started    sync.Once
	side       chan *client.Conn // autocommit connections for lock-record creation

	usersMu sync.Mutex
	users   map[int64]int // sessions per branch id (this process)

	dist *dtrace.Participant
}

// useBranch moves one session from branch old to branch b (0: none).
func (p *Proxy) useBranch(old, b int64) {
	p.usersMu.Lock()
	defer p.usersMu.Unlock()
	if old != 0 {
		if p.users[old]--; p.users[old] <= 0 {
			delete(p.users, old)
		}
	}
	if b != 0 {
		p.users[b]++
	}
}

func (p *Proxy) branchUsers(b int64) int {
	p.usersMu.Lock()
	defer p.usersMu.Unlock()
	return p.users[b]
}

// New connects to the backend, bootstraps metadata and prepares the server.
func New(cfg Config) (*Proxy, error) {
	if cfg.RootBranch == "" {
		cfg.RootBranch = "integration"
	}
	if cfg.DefaultBranch == "" {
		cfg.DefaultBranch = cfg.RootBranch
	}
	if cfg.AuthMethod == "" {
		cfg.AuthMethod = mysql.AUTH_NATIVE_PASSWORD
	}
	if cfg.Rewrite.Strategy == "" {
		cfg.Rewrite.Strategy = rewrite.Latest
	}
	conn, err := client.Connect(cfg.BackendAddr, cfg.BackendUser, cfg.BackendPassword, cfg.BackendDB)
	if err != nil {
		return nil, fmt.Errorf("connect backend: %w", err)
	}
	defer conn.Close()
	cat := catalog.New(cfg.BackendDB, cfg.RootBranch, cfg.MetaDB)
	if err := cat.Bootstrap(conn); err != nil {
		return nil, err
	}
	if err := trace.Bootstrap(conn, cat); err != nil {
		return nil, err
	}
	var key *rsa.PrivateKey
	if cfg.AuthMethod != mysql.AUTH_NATIVE_PASSWORD {
		if key, err = rsa.GenerateKey(rand.Reader, 2048); err != nil {
			return nil, err
		}
	}
	var tlsConf *tls.Config
	if !cfg.TLSOff {
		if tlsConf, err = loadOrGenerateTLS(cfg.TLSCert, cfg.TLSKey); err != nil {
			return nil, err
		}
	}
	version := conn.GetServerVersion() + "-branchmysql"
	srv := server.NewServer(version, mysql.DEFAULT_COLLATION_ID, cfg.AuthMethod, key, tlsConf)
	// Advertise CLIENT_FOUND_ROWS so drivers can request it; the session
	// passes the client's choice on to its backend connection.
	if err := srv.SetCapability(mysql.CLIENT_FOUND_ROWS | mysql.CLIENT_MULTI_STATEMENTS); err != nil {
		return nil, err
	}
	purge := cfg.LockPurgeInterval
	if purge <= 0 {
		purge = time.Minute
	}
	px := &Proxy{cfg: cfg, cat: cat, srv: srv, preds: newPredRegistry(), purgeEvery: purge, side: make(chan *client.Conn, 8), users: map[int64]int{}}
	if cfg.Dist != nil {
		if px.dist, err = dtrace.NewParticipant(cfg.Dist.Name, cat, cfg.BackendAddr, cfg.BackendUser, cfg.BackendPassword, cfg.Dist.Coord); err != nil {
			return nil, err
		}
		if cfg.Verbose {
			px.dist.Logf = log.Printf
		}
	}
	return px, nil
}

// Catalog exposes the metadata cache (used by tests and tools).
func (p *Proxy) Catalog() *catalog.Catalog { return p.cat }

// Serve accepts client connections until the listener is closed.
func (p *Proxy) Serve(ln net.Listener) error {
	p.started.Do(func() { go p.maintain(); p.startDist() })
	for {
		nc, err := ln.Accept()
		if err != nil {
			return err
		}
		go p.handleConn(nc)
	}
}

func (p *Proxy) handleConn(nc net.Conn) {
	s := newSession(p)
	defer s.close()
	c, err := p.srv.NewCustomizedConn(nc, &authHandler{p: p, s: s}, s)
	if err != nil {
		if p.cfg.Verbose {
			log.Printf("handshake from %s: %v", nc.RemoteAddr(), err)
		}
		return
	}
	// MySQL closes connections idle for longer than wait_timeout; the proxy
	// does the same with the session's wait_timeout so drivers see the
	// connection close (and discard it) instead of meeting a dead backend.
	done := make(chan struct{})
	defer close(done)
	go s.reapIdle(c, done)
	for !c.Closed() {
		if err := c.HandleCommand(); err != nil {
			return
		}
		if s.broken {
			c.Close()
			return
		}
	}
}

func loadOrGenerateTLS(certFile, keyFile string) (*tls.Config, error) {
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
	}
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "BranchMySQL self-signed"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().AddDate(10, 0, 0),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: k}}, MinVersion: tls.VersionTLS12}, nil
}

func splitUser(u string) (user, branch string) {
	if i := strings.Index(u, BranchSeparator); i >= 0 {
		return u[:i], u[i+1:]
	}
	return u, ""
}

type authHandler struct {
	p *Proxy
	s *Session
}

func (a *authHandler) GetCredential(username string) (server.Credential, bool, error) {
	user, _ := splitUser(username)
	pw, ok := a.p.cfg.Users[user]
	if !ok {
		return server.Credential{}, false, nil
	}
	return server.Credential{Passwords: []string{pw}, AuthPluginName: a.p.cfg.AuthMethod}, true, nil
}

func (a *authHandler) OnAuthSuccess(c *server.Conn) error { return a.s.init(c) }

func (a *authHandler) OnAuthFailure(c *server.Conn, err error) {}
