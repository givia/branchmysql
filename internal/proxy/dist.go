package proxy

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/givia/branchmysql/internal/catalog"
	"github.com/givia/branchmysql/internal/dtrace"
	"github.com/givia/branchmysql/internal/trace"
)

// Distributed traces (docs/DIST_PROTOCOL.md). With Config.Dist set, this
// proxy is a participant of a cluster of databases:
//
//   - traced statements enlist this database with the global coordinator
//     and run in a local sub-trace's workspace (aware participants only);
//   - ordinary reads of a non-root branch go through the visibility rule
//     (a pending reservation is read through its decision);
//   - ordinary writes to a non-root branch are refused while a reservation
//     is pending, and their commit fails if one happened meanwhile;
//   - BRANCH SNAPSHOT pins a session to a global snapshot (read-only).

// DistConfig makes the proxy a participant of a distributed cluster.
type DistConfig struct {
	Name  string          // this database's name in the cluster
	Coord dtrace.CoordAPI // how to reach the coordinator
	// ResolveEvery: period of the participant's resolver (0: 2s; <0: off).
	ResolveEvery time.Duration
}

// Participant returns the proxy's distributed participant (nil if the proxy
// is not in distributed mode).
func (p *Proxy) Participant() *dtrace.Participant { return p.dist }

func (p *Proxy) startDist() {
	if p.dist == nil {
		return
	}
	every := p.cfg.Dist.ResolveEvery
	if every < 0 {
		return
	}
	if every == 0 {
		every = 2 * time.Second
	}
	go func() {
		for {
			time.Sleep(every)
			if _, err := p.dist.ResolveAll(context.Background()); err != nil && p.cfg.Verbose {
				log.Printf("[%s] resolver: %v", p.dist.Name, err)
			}
		}
	}()
}

// traceGate is a participant's hold on a trace: the single-server trace
// gate or a distributed sub-trace gate.
type traceGate interface {
	Release() error
	Abort(reason string) error
	Check() (string, error)
}

func distErr(err error) error {
	var de *dtrace.Error
	if errors.As(err, &de) {
		return mysql.NewError(de.Code, de.Msg)
	}
	var me *mysql.MyError
	if errors.As(err, &me) {
		return err
	}
	return mysql.NewError(mysql.ER_UNKNOWN_ERROR, "BranchMySQL: "+err.Error())
}

// distBind binds the session's next local transaction to a distributed
// trace: enlist with the coordinator (write-ahead), open the local
// sub-trace, take its gate, move into its workspace.
func (s *Session) distBind(tc *traceContext, role string) error {
	if role != RoleAware {
		return traceErr(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "only aware participants can join distributed traces")
	}
	d := s.p.dist
	ctx := context.Background()
	sub, err := d.Sub(tc.traceID)
	if err != nil {
		return err
	}
	if sub == nil {
		info, err := d.Coord.Enlist(ctx, tc.traceID, tc.token, d.Name)
		if err != nil {
			return distErr(err)
		}
		if err := TestHook("dist.after-enlist"); err != nil {
			s.simulateCrash()
			return err
		}
		if _, err := d.Open(ctx, tc.traceID, tc.token, info); err != nil {
			// The trace cannot commit without this statement.
			_, _ = d.Coord.RequestAbort(ctx, tc.traceID, fmt.Sprintf("%s: %v", d.Name, err))
			return distErr(err)
		}
	}
	if s.tr.gateConn != nil && s.tr.gateConn.Ping() != nil {
		// The database restarted since the last local transaction.
		s.tr.gateConn.Close()
		s.tr.gateConn = nil
	}
	if s.tr.gateConn == nil {
		c, err := client.Connect(s.p.cfg.BackendAddr, s.p.cfg.BackendUser, s.p.cfg.BackendPassword, "")
		if err != nil {
			return err
		}
		s.tr.gateConn = c
	}
	g, late, err := d.Acquire(s.tr.gateConn, tc.traceID, tc.token, s.participant(), s.p.cfg.TraceLockWait)
	if err != nil {
		if late {
			_, _ = d.Coord.RequestAbort(ctx, tc.traceID, fmt.Sprintf("%s: %s: %v", d.Name, s.participant(), err))
		}
		var de *dtrace.Error
		if !errors.As(err, &de) {
			s.tr.gateConn.Close()
			s.tr.gateConn = nil
		}
		return distErr(err)
	}
	s.tr.gate, s.tr.ctx = g, tc
	ws, err := s.p.cat.BranchByID(s.be, g.Sub.WS)
	if err != nil || ws == nil {
		return s.traceAbort(fmt.Sprintf("workspace %d not found", g.Sub.WS))
	}
	if err := s.setBranch(ws, -1); err != nil {
		return s.traceAbort(err.Error())
	}
	return nil
}

// distAbortGlobal tells the coordinator (best effort; the local NO vote is
// what guarantees the abort).
func (s *Session) distAbortGlobal(traceID, reason string) {
	if s.p.dist == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = s.p.dist.Coord.RequestAbort(ctx, traceID, fmt.Sprintf("%s: %s", s.p.dist.Name, reason))
}

// distApplies: ordinary statements of this session follow the distributed
// visibility and write rules (a non-root, non-workspace branch).
func (s *Session) distApplies() bool {
	return s.p.dist != nil && s.branch != nil && s.branch.ParentID != 0 && !trace.IsWorkspace(s.branch.Name)
}

// distReadChain is the chain for a consistent read of the session's branch.
func (s *Session) distReadChain() ([]catalog.Level, error) {
	rr := s.inTx && s.txIso == "REPEATABLE-READ"
	if rr && s.distTxChain != nil {
		return s.distTxChain, nil
	}
	snap := s.distSnap
	v, err := s.p.dist.View(context.Background(), s.be, s.branch.ID, snap)
	if err != nil {
		return nil, distErr(err)
	}
	if v.Overlay != 0 && s.inTx && len(s.txWrites) > 0 {
		// The transaction wrote to the branch before a distributed commit
		// was reserved on it: it can no longer commit (its epoch moved).
		_, _ = s.rollbackTx()
		return nil, catalog.ErrPending(s.branch.Name)
	}
	c := append([]catalog.Level{}, s.chain...)
	if v.Bound != catalog.Unbounded && (c[0].Bound == catalog.Unbounded || v.Bound < c[0].Bound) {
		c[0].Bound = v.Bound
	}
	// A snapshot read is bounded by the head seen at the lookup: between
	// the lookup and the data read a trace with g > S could prepare, commit
	// and materialize (found by the model checker, DIST_PROTOCOL.md §4.4).
	// In a REPEATABLE READ transaction the lookup also pinned the InnoDB
	// snapshot, so the bound holds for the whole transaction.
	if (rr || snap >= 0) && (c[0].Bound == catalog.Unbounded || v.Head < c[0].Bound) {
		c[0].Bound = v.Head
	}
	if rr {
		c[0].Temp = s.txTemp
		s.snapRev = c[0].Bound
	}
	if v.Overlay != 0 {
		c = append([]catalog.Level{{Branch: v.Overlay, Bound: v.OvHead}}, c...)
	}
	if rr {
		s.distTxChain = c
	}
	return c, nil
}

// distWriteCheck runs before a write (or locking read) of an ordinary
// session: read-only global snapshots refuse; the first write of a
// transaction records the branch's epoch, refusing while a reservation is
// pending.
func (s *Session) distWriteCheck() error {
	if !s.distApplies() {
		return nil
	}
	if s.distSnap >= 0 {
		return mysql.NewError(mysql.ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION,
			fmt.Sprintf("BranchMySQL: session is pinned to global snapshot %d (read-only); BRANCH SNAPSHOT LATEST first", s.distSnap))
	}
	if s.distEpoch >= 0 {
		return nil
	}
	e, err := s.p.dist.WriteCheck(context.Background(), s.be, s.branch.ID, s.branch.Name)
	if err != nil {
		if s.inTx {
			_, _ = s.rollbackTx()
		}
		return err
	}
	s.distEpoch = e
	return nil
}

// distCommitCond is the extra condition of the branch head update of an
// ordinary commit: no reservation, and none happened since the first write.
func (s *Session) distCommitCond() string {
	if !s.distApplies() || s.distEpoch < 0 {
		return ""
	}
	return fmt.Sprintf(" AND dist_pending = 0 AND dist_epoch = %d", s.distEpoch)
}

// distSnapshotCmd handles BRANCH SNAPSHOT <n>|LATEST|NOW.
func (s *Session) distSnapshotCmd(f []string) (*mysql.Result, error) {
	if s.p.dist == nil {
		return nil, adminErr("BRANCH SNAPSHOT needs a proxy in distributed mode")
	}
	if len(f) != 3 {
		return nil, adminErr("usage: BRANCH SNAPSHOT <n>|LATEST|NOW")
	}
	switch strings.ToUpper(f[2]) {
	case "LATEST":
		s.distSnap = -1
	case "NOW":
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sn, err := s.p.dist.Coord.Snapshot(ctx)
		if err != nil {
			return nil, distErr(err)
		}
		s.distSnap = sn.S
	default:
		n, err := strconv.ParseInt(f[2], 10, 64)
		if err != nil || n < 0 {
			return nil, adminErr("invalid snapshot %q", f[2])
		}
		s.distSnap = n
	}
	return s.simple([]string{"snapshot"}, [][]any{{s.distSnap}})
}
