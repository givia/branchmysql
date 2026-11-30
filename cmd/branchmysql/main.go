// Command branchmysql runs the transparent MySQL branching proxy.
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"strings"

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
	verbose := flag.Bool("v", env("BM_VERBOSE", "") != "", "log generated SQL")
	flag.Parse()

	cfg := proxy.Config{
		BackendAddr: *backend, BackendUser: *beUser, BackendPassword: *bePass, BackendDB: *db,
		Users: map[string]string{}, RootBranch: *root, DefaultBranch: *def, AuthMethod: *auth,
		Rewrite: rewrite.Options{Strategy: rewrite.Strategy(*strategy), PointLookups: *point},
		Verbose: *verbose, TLSCert: *tlsCert, TLSKey: *tlsKey, TLSOff: *tlsOff,
		MetaDB: *metaDB, AutoManage: *autoManage,
	}
	for _, up := range strings.Split(*users, ",") {
		u, p, _ := strings.Cut(up, ":")
		cfg.Users[u] = p
	}
	p, err := proxy.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("BranchMySQL listening on %s, backend %s/%s", *listen, *backend, *db)
	log.Fatal(p.Serve(ln))
}
