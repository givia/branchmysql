package dtrace

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Network models the links between the coordinator and the participants
// for failure tests. Every call between a coordinator and a participant (in
// either direction) goes through Deliver, which may drop the request, drop
// the response (the call ran but its answer is lost), duplicate it, delay
// it, or refuse it because of a partition.
type Network struct {
	mu        sync.Mutex
	cut       map[string]bool // "from>to" pairs that are partitioned
	rules     []*Rule
	rnd       *rand.Rand
	delayed   sync.WaitGroup
	Delivered int64
	Dropped   int64
}

// Rule is one fault. Match fields that are empty match anything. Count
// limits how many calls it affects (0: unlimited).
type Rule struct {
	From, To, Method string
	DropRequest      bool
	DropResponse     bool
	Duplicate        bool          // deliver twice (the second copy later, see Late)
	Late             time.Duration // a duplicate arrives this much later, asynchronously (reordering)
	Delay            time.Duration
	Prob             float64 // 0: always
	Count            int
}

// NewNetwork returns a network without faults.
func NewNetwork(seed int64) *Network {
	return &Network{cut: map[string]bool{}, rnd: rand.New(rand.NewSource(seed))}
}

// Partition cuts both directions between a and b ("*" for everyone).
func (n *Network) Partition(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[a+">"+b], n.cut[b+">"+a] = true, true
}

// Heal removes every partition.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = map[string]bool{}
}

// Add adds a fault rule.
func (n *Network) Add(r *Rule) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.rules = append(n.rules, r)
}

// Clear removes every rule (partitions stay).
func (n *Network) Clear() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.rules = nil
}

// Wait waits for late duplicates still in flight.
func (n *Network) Wait() { n.delayed.Wait() }

func (n *Network) cutBetween(from, to string) bool {
	return n.cut[from+">"+to] || n.cut["*>"+to] || n.cut[from+">*"]
}

// Deliver runs call as a message from -> to, applying the faults.
func (n *Network) Deliver(from, to, method string, call func() error) error {
	n.mu.Lock()
	if n.cutBetween(from, to) {
		n.Dropped++
		n.mu.Unlock()
		return fmt.Errorf("%s -> %s %s: %w (partitioned)", from, to, method, ErrUnavailable)
	}
	var r *Rule
	for _, x := range n.rules {
		if (x.From == "" || x.From == from) && (x.To == "" || x.To == to) && (x.Method == "" || x.Method == method) &&
			(x.Prob == 0 || n.rnd.Float64() < x.Prob) {
			if x.Count < 0 {
				continue
			}
			if x.Count > 0 {
				x.Count--
				if x.Count == 0 {
					x.Count = -1
				}
			}
			r = x
			break
		}
	}
	n.Delivered++
	n.mu.Unlock()
	if r == nil {
		return call()
	}
	if r.Delay > 0 {
		time.Sleep(r.Delay)
	}
	if r.DropRequest {
		return fmt.Errorf("%s -> %s %s: %w (request lost)", from, to, method, ErrUnavailable)
	}
	err := call()
	if r.Duplicate {
		if r.Late > 0 {
			n.delayed.Add(1)
			go func() {
				defer n.delayed.Done()
				time.Sleep(r.Late)
				_ = call()
			}()
		} else {
			_ = call()
		}
	}
	if r.DropResponse {
		return fmt.Errorf("%s -> %s %s: %w (response lost)", from, to, method, ErrUnavailable)
	}
	return err
}

// FaultyCoord is a participant's view of the coordinator through a Network.
type FaultyCoord struct {
	Net  *Network
	From string // participant name
	C    CoordAPI
}

func (f *FaultyCoord) Enlist(ctx context.Context, gid, token, db string) (out *EnlistInfo, err error) {
	err = f.Net.Deliver(f.From, "coord", "enlist", func() error {
		r, e := f.C.Enlist(ctx, gid, token, db)
		if e == nil {
			out = r
		}
		return e
	})
	return
}

func (f *FaultyCoord) Decision(ctx context.Context, gid string) (out *Decision, err error) {
	err = f.Net.Deliver(f.From, "coord", "decision", func() error {
		r, e := f.C.Decision(ctx, gid)
		if e == nil {
			out = r
		}
		return e
	})
	return
}

func (f *FaultyCoord) Snapshot(ctx context.Context) (out *Snapshot, err error) {
	err = f.Net.Deliver(f.From, "coord", "snapshot", func() error {
		r, e := f.C.Snapshot(ctx)
		if e == nil {
			out = r
		}
		return e
	})
	return
}

func (f *FaultyCoord) RequestAbort(ctx context.Context, gid, reason string) (out *Decision, err error) {
	err = f.Net.Deliver(f.From, "coord", "abort", func() error {
		r, e := f.C.RequestAbort(ctx, gid, reason)
		if e == nil {
			out = r
		}
		return e
	})
	return
}

// FaultyPart is the coordinator's view of a participant through a Network.
type FaultyPart struct {
	Net  *Network
	From string // coordinator name
	To   string // participant name
	P    PartAPI
}

func (f *FaultyPart) Prepare(ctx context.Context, gid string) (vote string, err error) {
	err = f.Net.Deliver(f.From, f.To, "prepare", func() error {
		v, e := f.P.Prepare(ctx, gid)
		if e == nil {
			vote = v
		}
		return e
	})
	return
}

func (f *FaultyPart) Resolve(ctx context.Context, gid string) (st string, err error) {
	err = f.Net.Deliver(f.From, f.To, "resolve", func() error {
		v, e := f.P.Resolve(ctx, gid)
		if e == nil {
			st = v
		}
		return e
	})
	return
}

func (f *FaultyPart) Cleanup(ctx context.Context, gid string) error {
	return f.Net.Deliver(f.From, f.To, "cleanup", func() error { return f.P.Cleanup(ctx, gid) })
}

func (f *FaultyPart) CreateBranch(ctx context.Context, name, parent string, s int64) error {
	return f.Net.Deliver(f.From, f.To, "branch", func() error { return f.P.CreateBranch(ctx, name, parent, s) })
}
