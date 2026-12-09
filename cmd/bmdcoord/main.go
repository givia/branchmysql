// Command bmdcoord is the distributed trace coordinator
// (docs/DIST_PROTOCOL.md): an HTTP API over its own MySQL store, which is
// the single authority for global decisions. It is stateless: any number of
// instances may run against one store, crash and restart.
//
//	POST /traces {"target": "feature", "ttl_seconds": 300}   create
//	POST /traces/{id}/finalize                              freeze, prepare, decide, resolve
//	POST /traces/{id}/abort {"reason": "..."}
//	GET  /traces/{id}                                        state and participants
//	POST /branches {"name": "feature", "parent": "integration"}   global fork
//	GET  /snapshot                                           global snapshot (watermark)
//	POST /enlist, GET /decision/{id}, POST /abort-request    participants (proxies)
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/givia/branchmysql/internal/dtrace"
)

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

func main() {
	listen := flag.String("listen", env("BM_LISTEN", "0.0.0.0:8090"), "HTTP address")
	store := flag.String("store", env("BM_STORE", "127.0.0.1:3306"), "MySQL address of the coordinator store")
	user := flag.String("store-user", env("BM_STORE_USER", "root"), "store user")
	pass := flag.String("store-password", env("BM_STORE_PASSWORD", ""), "store password")
	db := flag.String("db", env("BM_STORE_DB", "bmcoord"), "store database")
	parts := flag.String("participants", env("BM_PARTICIPANTS", ""), "participants: db=http://proxy:8091[,...]")
	lockWait := flag.Int("lock-wait", 10, "seconds to wait for a trace's lock")
	every := flag.Duration("recover-every", 2*time.Second, "recovery period (0: off)")
	stale := flag.Duration("recover-stale", 10*time.Second, "age after which a frozen, undecided trace is finalized by recovery")
	crash := flag.String("debug-crash-at", env("BM_DEBUG_CRASH_AT", ""), "TESTING ONLY: exit the process the first time this protocol point is reached")
	flag.Parse()

	c, err := dtrace.NewCoordinator(*store, *user, *pass, *db)
	if err != nil {
		log.Fatal(err)
	}
	c.LockWait = *lockWait
	c.Logf = log.Printf
	for name, base := range dtrace.ParseParticipants(*parts) {
		c.SetParticipant(name, &dtrace.PartClient{Base: base, HTTP: &http.Client{Timeout: 30 * time.Second}})
	}
	if *crash != "" {
		// Crash points are files so that a restarted process does not crash
		// again: the marker is removed before exiting.
		marker := "/tmp/bmdcoord-crash"
		if _, err := os.Stat(marker); os.IsNotExist(err) {
			_ = os.WriteFile(marker, []byte(*crash), 0o644)
		}
		c.Hook = func(p string) error {
			if b, err := os.ReadFile(marker); err == nil && string(b) == p {
				_ = os.WriteFile(marker, []byte("done"), 0o644)
				log.Printf("debug: crashing at %s", p)
				os.Exit(3)
			}
			return nil
		}
	}
	if *every > 0 {
		go func() {
			for {
				time.Sleep(*every)
				if ids, err := c.Recover(context.Background(), *stale); err != nil {
					log.Printf("recover: %v", err)
				} else if len(ids) > 0 {
					log.Printf("recovered %v", ids)
				}
			}
		}()
	}
	log.Printf("bmdcoord listening on %s, store %s/%s (cluster %s), participants %v", *listen, *store, *db, c.ClusterID, c.Databases())
	log.Fatal(http.ListenAndServe(*listen, dtrace.CoordHandler(c)))
}
