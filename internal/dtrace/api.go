// Package dtrace implements distributed traces: one trace whose
// branch-aware participants write to several independent MySQL servers, each
// behind its own BranchMySQL proxy, published atomically by one durable global
// decision. The protocol and its guarantees are in docs/DIST_PROTOCOL.md.
//
// Two roles:
//
//   - Coordinator (coord.go): the global trace state in its own MySQL store
//     K: creation, enlistment, admission freeze, votes, the decision (the
//     commit point, which assigns the global commit sequence), recovery.
//   - Participant (part.go): one per database, inside each proxy: local
//     sub-traces, workspaces, the gate, prepare (durable reservation),
//     resolution (materialization), cleanup, and the visibility rule
//     readers use.
//
// They talk through two small interfaces, CoordAPI and PartAPI, with an
// in-process implementation (tests), an HTTP one (deployment) and a
// fault-injecting wrapper (failure tests). No message carries authority: a
// participant learns a decision only by reading it from K.
package dtrace

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Global trace states (K).
const (
	Active    = "ACTIVE"
	Preparing = "PREPARING"
	Committed = "COMMITTED"
	Aborted   = "ABORTED"
)

// Local sub-trace states (each database).
const (
	SubActive    = "ACTIVE"
	SubPrepared  = "PREPARED"
	SubCommitted = "COMMITTED"
	SubAborted   = "ABORTED"
)

// Votes.
const (
	VoteYes = "YES"
	VoteNo  = "NO"
)

// Decision is a trace's global state as read from K in one consistent read,
// together with the store's watermark and identity.
type Decision struct {
	GID       string `json:"gid"`
	State     string `json:"state"` // "" if K does not know the trace
	G         int64  `json:"g"`     // global commit sequence (COMMITTED only)
	W         int64  `json:"w"`     // watermark at the time of the read
	ClusterID string `json:"cluster_id"`
	Reason    string `json:"reason,omitempty"`
}

// Decided reports whether the decision is final.
func (d *Decision) Decided() bool { return d.State == Committed || d.State == Aborted }

// EnlistInfo is what a participant needs to open its sub-trace.
type EnlistInfo struct {
	Target    string `json:"target"`
	S0        int64  `json:"s0"`
	TokenSHA  string `json:"token_sha"`
	ClusterID string `json:"cluster_id"`
	W         int64  `json:"w"` // watermark at enlistment (store fencing)
}

// Snapshot is a global snapshot: the watermark of K.
type Snapshot struct {
	S         int64  `json:"s"`
	ClusterID string `json:"cluster_id"`
}

// CoordAPI is what participants (proxies) ask the coordinator.
type CoordAPI interface {
	Enlist(ctx context.Context, gid, token, db string) (*EnlistInfo, error)
	Decision(ctx context.Context, gid string) (*Decision, error)
	Snapshot(ctx context.Context) (*Snapshot, error)
	RequestAbort(ctx context.Context, gid, reason string) (*Decision, error)
}

// PartAPI is what the coordinator asks a participant (a proxy of one
// database). Every call is idempotent and carries no decision.
type PartAPI interface {
	Prepare(ctx context.Context, gid string) (string, error) // vote
	Resolve(ctx context.Context, gid string) (string, error) // local state afterwards
	Cleanup(ctx context.Context, gid string) error
	CreateBranch(ctx context.Context, name, parent string, s int64) error
}

// Error is a protocol refusal with a MySQL error code for clients.
type Error struct {
	Code uint16
	Msg  string
}

func (e *Error) Error() string { return e.Msg }

func refuse(code uint16, format string, args ...any) error {
	return &Error{Code: code, Msg: "BranchMySQL: " + fmt.Sprintf(format, args...)}
}

// ErrUnavailable marks a failure to reach the other side (or a lost
// answer): the outcome of the call is unknown.
var ErrUnavailable = errors.New("unavailable")

// IsUnavailable reports whether err means "outcome unknown".
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrUnavailable) || err != nil && strings.Contains(err.Error(), "unavailable")
}

// Hooks lets tests inject crashes. A non-nil error from a hook stops the
// operation there as if the process had died: its connection is closed
// without COMMIT (InnoDB rolls back) and nothing else runs.
var Hooks func(point string) error

func hook(point string) error {
	if Hooks == nil {
		return nil
	}
	return Hooks(point)
}

// ErrCrash is what a hook returns to simulate a crash.
var ErrCrash = errors.New("injected crash")
