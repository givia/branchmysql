// Command branchmysql runs the transparent MySQL branching proxy.
package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/givia/branchmysql/internal/dtrace"
	"github.com/givia/branchmysql/internal/proxy"
	"github.com/givia/branchmysql/internal/rewrite"
)

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

func main() {
	listen := flag.String("listen", env("BM_LISTEN", "0.0.0.0:3307"), "address to accept MySQL clients on")
	backend := flag.String("backend", env("BM_BACKEND", "127.0.0.1:3306"), "backend MySQL address")
	beUser := flag.String("backend-user", env("BM_BACKEND_USER", "root"), "backend user")
	bePass := flag.String("backend-password", env("BM_BACKEND_PASSWORD", ""), "backend password")
	db := flag.String("db", env("BM_DB", "app"), "database whose tables can be branched")
	users := flag.String("users", env("BM_USERS", "app:app"), "proxy users, user:password[,user:password]")
	root := flag.String("root-branch", env("BM_ROOT_BRANCH", "integration"), "root branch name")
	def := flag.String("default-branch", env("BM_DEFAULT_BRANCH", ""), "branch for logins without +branch (default: root)")
	auth := flag.String("auth", env("BM_AUTH", "mysql_native_password"), "client auth plugin")
	strategy := flag.String("strategy", env("BM_STRATEGY", "latest"), "read strategy: latest|notexists|window")
	point := flag.Bool("point-lookups", env("BM_POINT_LOOKUPS", "true") == "true", "use index-dive plan for full primary key lookups")
	tlsCert := flag.String("tls-cert", env("BM_TLS_CERT", ""), "PEM certificate for client TLS (default: self-signed)")
	tlsKey := flag.String("tls-key", env("BM_TLS_KEY", ""), "PEM key for -tls-cert")
	tlsOff := flag.Bool("no-tls", env("BM_NO_TLS", "") != "", "disable TLS for clients")
	metaDB := flag.String("meta-db", env("BM_META_DB", ""), "schema for BranchMySQL metadata tables (default: -db)")
	autoManage := flag.Bool("auto-manage", env("BM_AUTO_MANAGE", "") != "", "TESTING ONLY: branch every eligible table created through the proxy")
	traceRoles := flag.String("trace-roles", env("BM_TRACE_ROLES", ""), "trace roles of proxy users: user=aware|legacy[,...]")
	traceRequired := flag.Bool("trace-required", env("BM_TRACE_REQUIRED", "") != "", "users with a trace role must send trace context with every statement")
	traceLockWait := flag.Int("trace-lock-wait", 10, "seconds a traced statement waits for its trace's lock")
	distName := flag.String("dist-name", env("BM_DIST_NAME", ""), "distributed mode: this database's name in the cluster")
	distCoord := flag.String("dist-coord", env("BM_DIST_COORD", ""), "distributed mode: coordinator URL (http://host:8090)")
	distListen := flag.String("dist-listen", env("BM_DIST_LISTEN", "0.0.0.0:8091"), "distributed mode: participant API address")
	verbose := flag.Bool("v", env("BM_VERBOSE", "") != "", "log generated SQL")
	flag.Parse()

	cfg := proxy.Config{
		BackendAddr: *backend, BackendUser: *beUser, BackendPassword: *bePass, BackendDB: *db,
		Users: map[string]string{}, RootBranch: *root, DefaultBranch: *def, AuthMethod: *auth,
		Rewrite: rewrite.Options{Strategy: rewrite.Strategy(*strategy), PointLookups: *point},
		Verbose: *verbose, TLSCert: *tlsCert, TLSKey: *tlsKey, TLSOff: *tlsOff,
		MetaDB: *metaDB, AutoManage: *autoManage,
		TraceRoles: map[string]string{}, TraceRequired: *traceRequired, TraceLockWait: *traceLockWait,
	}
	for _, ur := range strings.Split(*traceRoles, ",") {
		if u, r, ok := strings.Cut(strings.TrimSpace(ur), "="); ok {
			if r != proxy.RoleAware && r != proxy.RoleLegacy {
				log.Fatalf("trace role of %s must be aware or legacy, not %q", u, r)
			}
			cfg.TraceRoles[u] = r
		}
	}
	for _, up := range strings.Split(*users, ",") {
		u, p, _ := strings.Cut(up, ":")
		cfg.Users[u] = p
	}
	if *distName != "" {
		cfg.Dist = &proxy.DistConfig{Name: *distName, Coord: &dtrace.CoordClient{Base: *distCoord, HTTP: &http.Client{Timeout: 30 * time.Second}}}
	}
	p, err := proxy.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	if *distName != "" {
		go func() { log.Fatal(http.ListenAndServe(*distListen, dtrace.PartHandler(p.Participant()))) }()
		log.Printf("participant %s: API on %s, coordinator %s", *distName, *distListen, *distCoord)
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("BranchMySQL listening on %s, backend %s/%s", *listen, *backend, *db)
	log.Fatal(p.Serve(ln))
}
