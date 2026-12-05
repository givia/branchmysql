package proxy

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/givia/branchmysql/internal/catalog"
)

// Background maintenance, on a connection of its own:
//   - every second: reload the catalog if another proxy process changed it;
//   - every minute: delete lock records no transaction holds (the lock table
//     otherwise grows by one row per key ever written per branch), and
//     finish BRANCH DELETEs that stopped before all rows were gone.

func (p *Proxy) maintain() {
	var conn *client.Conn
	connect := func() bool {
		if conn != nil {
			return true
		}
		c, err := client.Connect(p.cfg.BackendAddr, p.cfg.BackendUser, p.cfg.BackendPassword, p.cfg.BackendDB)
		if err != nil {
			return false
		}
		conn = c
		return true
	}
	sec := time.NewTicker(time.Second)
	defer sec.Stop()
	lastPurge := time.Now()
	for range sec.C {
		if !connect() {
			continue
		}
		if err := p.cat.Refresh(conn); err != nil {
			conn.Close()
			conn = nil
			continue
		}
		if time.Since(lastPurge) >= p.purgeEvery {
			lastPurge = time.Now()
			if n, err := p.purgeLocks(conn); err != nil {
				if p.cfg.Verbose {
					log.Printf("lock purge: %v", err)
				}
				conn.Close()
				conn = nil
			} else if n > 0 && p.cfg.Verbose {
				log.Printf("lock purge: removed %d idle lock records", n)
			}
			// Finish deletions of branches that were interrupted.
			if conn == nil {
				continue
			}
			if err := p.cat.FinishDeletedBranches(conn); err != nil && p.cfg.Verbose {
				log.Printf("branch delete: %v", err)
			}
		}
	}
}

// purgeLocks deletes lock records nobody holds: rows locked by an open
// transaction are skipped (SKIP LOCKED), and a session that wants a purged
// key simply inserts it again.
func (p *Proxy) purgeLocks(conn *client.Conn) (int, error) {
	total := 0
	for {
		if _, err := conn.Execute("BEGIN"); err != nil {
			return total, err
		}
		r, err := conn.Execute(fmt.Sprintf("SELECT table_id, branch_id, HEX(lock_key) FROM %s LIMIT 1000 FOR UPDATE SKIP LOCKED", p.cat.T(catalog.LocksTable)))
		if err != nil {
			conn.Execute("ROLLBACK")
			return total, err
		}
		n := r.RowNumber()
		if n > 0 {
			// One statement, so the records stay locked for milliseconds:
			// a NOWAIT or SKIP LOCKED reader meeting the purge's lock would
			// fail or skip the row.
			var tuples []string
			for i := 0; i < n; i++ {
				tid, _ := r.GetInt(i, 0)
				bid, _ := r.GetInt(i, 1)
				key, _ := r.GetString(i, 2)
				tuples = append(tuples, fmt.Sprintf("(%d, %d, X'%s')", tid, bid, key))
			}
			if _, err := conn.Execute(fmt.Sprintf("DELETE FROM %s WHERE (table_id, branch_id, lock_key) IN (%s)", p.cat.T(catalog.LocksTable), strings.Join(tuples, ", "))); err != nil {
				conn.Execute("ROLLBACK")
				return total, err
			}
		}
		if _, err := conn.Execute("COMMIT"); err != nil {
			return total, err
		}
		total += n
		if n < 1000 {
			return total, nil
		}
	}
}

// withSide runs fn on a pooled backend connection outside every session.
func (p *Proxy) withSide(fn func(*client.Conn) error) error {
	var conn *client.Conn
	select {
	case conn = <-p.side:
	default:
		c, err := client.Connect(p.cfg.BackendAddr, p.cfg.BackendUser, p.cfg.BackendPassword, p.cfg.BackendDB)
		if err != nil {
			return err
		}
		conn = c
	}
	err := fn(conn)
	select {
	case p.side <- conn:
	default:
		conn.Close()
	}
	return err
}

// sideExec runs one autocommit statement on a pooled backend connection of
// its own (outside every session's transaction).
func (p *Proxy) sideExec(sql string) error {
	var conn *client.Conn
	select {
	case conn = <-p.side:
	default:
		c, err := client.Connect(p.cfg.BackendAddr, p.cfg.BackendUser, p.cfg.BackendPassword, p.cfg.BackendDB)
		if err != nil {
			return err
		}
		conn = c
	}
	_, err := conn.Execute(sql)
	if err != nil {
		conn.Close()
		return err
	}
	select {
	case p.side <- conn:
	default:
		conn.Close()
	}
	return nil
}
