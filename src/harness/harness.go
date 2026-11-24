// Package harness starts a 2PC cluster (one coordinator, N participants) on
// a seeded simnet, and lets tests Kill and Restart any node. Owner: Su.
//
// Each node keeps three things across a restart: its Log, its crash Hooks,
// and (for participants) its Handler, which stands in for an external booking
// service. Everything else is rebuilt by calling New again, which is what
// exercises recovery.
//
// With Options.Dir set, logs are real wal files: Kill closes the file and
// Restart reopens it, so recovery reads from disk. Without it, logs are
// memlogs that the restarted node reuses.
//
// Network faults come from simnet: set Options.Faults, or use c.Net directly
// for Partition, Heal, DropIf, and Stats. Under a test, a zero Seed means a
// random one that is printed on failure; rerun it with SEED=<n> go test ...,
// and set SIMNET_TRACE=1 to log every message.
package harness

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"p3/coord"
	"p3/crash"
	"p3/lockmanager"
	"p3/memlog"
	"p3/mockbook"
	"p3/participant"
	"p3/proto"
	"p3/simnet"
	"p3/wal"
)

// CoordID is the coordinator's NodeID.
const CoordID proto.NodeID = "coord"

// DefaultConfig is the test timing from design.md. TermTimeout is zero, so
// cooperative termination is off unless a test turns it on.
var DefaultConfig = proto.Config{
	PrepareTimeout: 100 * time.Millisecond,
	Tp:             100 * time.Millisecond,
	ResendInterval: 20 * time.Millisecond,
}

type Options struct {
	// Seed for the network. Zero under a test picks one with simnet.Seed
	// (honoring $SEED); zero without a test means seed 0.
	Seed int64
	// Participants defaults to p1..pN with N = NumParticipants (default 3).
	Participants    []proto.NodeID
	NumParticipants int
	// Handlers per participant. Missing ones get a mockbook.Service built
	// from Capacity.
	Handlers map[proto.NodeID]proto.Handler
	Capacity map[proto.ResourceID]int
	Config   proto.Config // zero means DefaultConfig; see Start for a partly filled one
	Faults   simnet.Faults
	// Dir, if set, puts each node's wal file there. Otherwise logs are
	// in-memory.
	Dir string
	// RecordLocks keeps every participant's lock history, across restarts,
	// for LockHistory. Off by default, so benchmarks don't pay for it.
	RecordLocks bool
}

type node struct {
	id      proto.NodeID
	path    string // wal file; "" for memlog
	log     proto.Log
	hooks   *crash.Hooks
	handler proto.Handler
	locks   *lockmanager.Recorder // participants with RecordLocks only; survives restarts

	coord *coord.Coordinator
	part  *participant.Participant
}

func (n *node) up() bool { return n.coord != nil || n.part != nil }

type Cluster struct {
	Net   *simnet.Network
	Cfg   proto.Config
	Parts []proto.NodeID

	mu    sync.Mutex
	nodes map[proto.NodeID]*node
}

// Start builds and starts a cluster. When t is non-nil, the cluster is closed
// at the end of the test and the seed is logged if the test failed, so the
// run can be replayed with the same Seed.
func Start(t testing.TB, o Options) (*Cluster, error) {
	if o.Config == (proto.Config{}) {
		o.Config = DefaultConfig
	}
	// A partly filled Config takes DefaultConfig's value for each zero
	// timeout, so a test can set only the field it cares about. TermTimeout
	// is the exception: 0 there means cooperative termination is off.
	if o.Config.PrepareTimeout == 0 {
		o.Config.PrepareTimeout = DefaultConfig.PrepareTimeout
	}
	if o.Config.Tp == 0 {
		o.Config.Tp = DefaultConfig.Tp
	}
	if o.Config.ResendInterval == 0 {
		o.Config.ResendInterval = DefaultConfig.ResendInterval
	}
	ps := o.Participants
	if len(ps) == 0 {
		n := o.NumParticipants
		if n == 0 {
			n = 3
		}
		for i := 1; i <= n; i++ {
			ps = append(ps, proto.NodeID(fmt.Sprintf("p%d", i)))
		}
	}

	var net *simnet.Network
	switch {
	case t != nil && o.Seed == 0:
		// Random seed, printed with a rerun command on failure; closes the
		// network when the test ends; SIMNET_TRACE=1 logs every message.
		net = simnet.NewTest(t, o.Faults)
	default:
		net = simnet.New(o.Seed)
		net.SetFaults(o.Faults)
		if t != nil {
			seed := o.Seed
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("harness: failed with Seed %d", seed)
				}
			})
			if os.Getenv("SIMNET_TRACE") != "" {
				net.SetTrace(t.Logf)
			}
		}
	}
	c := &Cluster{
		Net:   net,
		Cfg:   o.Config,
		Parts: ps,
		nodes: make(map[proto.NodeID]*node),
	}
	if t != nil {
		// Registered after NewTest's cleanup, so it runs first: nodes stop
		// before the network closes under them.
		t.Cleanup(c.Close)
	}

	for _, id := range append([]proto.NodeID{CoordID}, ps...) {
		n := &node{id: id, hooks: &crash.Hooks{}}
		if o.Dir != "" {
			n.path = filepath.Join(o.Dir, string(id)+".wal")
		} else {
			n.log = memlog.New()
		}
		if id != CoordID {
			n.handler = o.Handlers[id]
			if n.handler == nil {
				n.handler = mockbook.New(o.Capacity)
			}
			if o.RecordLocks {
				n.locks = &lockmanager.Recorder{}
			}
		}
		c.nodes[id] = n
	}
	// Participants first so the coordinator's recovery traffic has somewhere
	// to go (it doesn't matter for a fresh cluster, but keeps Restart order
	// consistent).
	for _, id := range ps {
		if err := c.Restart(id); err != nil {
			c.Close()
			return nil, err
		}
	}
	if err := c.Restart(CoordID); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Seed returns the network seed, for replaying a failed run.
func (c *Cluster) Seed() int64 { return c.Net.Seed() }

func (c *Cluster) node(id proto.NodeID) *node {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[id]
	if n == nil {
		panic(fmt.Sprintf("harness: unknown node %q", id))
	}
	return n
}

// Coord returns the current coordinator (nil while it is killed).
func (c *Cluster) Coord() *coord.Coordinator {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[CoordID].coord
}

// Client returns the application API of the current coordinator. Fetch it
// again after restarting the coordinator.
func (c *Cluster) Client() proto.Client { return c.Coord() }

// Part returns the current participant id (nil while it is killed).
func (c *Cluster) Part(id proto.NodeID) *participant.Participant {
	n := c.node(id)
	c.mu.Lock()
	defer c.mu.Unlock()
	return n.part
}

// Handler returns participant id's Handler, which survives restarts.
func (c *Cluster) Handler(id proto.NodeID) proto.Handler { return c.node(id).handler }

// Book returns participant id's Handler as a *mockbook.Service, or nil if it
// is something else. That includes a Handler that wraps a mockbook, such as
// a scripted agent or a test's counting wrapper: keep your own reference to
// those, as the agents' tests and the status page do.
func (c *Cluster) Book(id proto.NodeID) *mockbook.Service {
	s, _ := c.Handler(id).(*mockbook.Service)
	return s
}

// Hooks returns node id's crash hooks, which survive restarts.
func (c *Cluster) Hooks(id proto.NodeID) *crash.Hooks { return c.node(id).hooks }

// LockHistory returns every lock and unlock participant id's lock manager
// made, across restarts. Each restart starts with an OpReset: the locks held
// before it are gone. It is nil unless the cluster started with RecordLocks.
func (c *Cluster) LockHistory(id proto.NodeID) []lockmanager.Event { return c.node(id).locks.Events() }

// Log returns node id's log while it is up (nil for a killed wal node).
func (c *Cluster) Log(id proto.NodeID) proto.Log {
	n := c.node(id)
	c.mu.Lock()
	defer c.mu.Unlock()
	return n.log
}

// Up reports whether node id is running (not killed and not crashed).
func (c *Cluster) Up(id proto.NodeID) bool {
	n := c.node(id)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !n.up() {
		return false
	}
	_, dead := c.deadLocked(n)
	return !dead
}

func (c *Cluster) deadLocked(n *node) (crash.Point, bool) {
	switch {
	case n.coord != nil:
		return n.coord.Dead()
	case n.part != nil:
		return n.part.Dead()
	}
	return "", false
}

// Dead reports whether node id stopped at a crash point, and which one.
func (c *Cluster) Dead(id proto.NodeID) (crash.Point, bool) {
	n := c.node(id)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deadLocked(n)
}

// WaitDead waits for node id to stop at a crash point and returns it.
func (c *Cluster) WaitDead(id proto.NodeID, within time.Duration) (crash.Point, error) {
	deadline := time.Now().Add(within)
	for {
		if p, ok := c.Dead(id); ok {
			return p, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("harness: %s did not crash within %v", id, within)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Kill stops node id, losing all its in-memory state. It is a no-op for a
// node that is already down. A node that hit a crash point still needs Kill
// (or Restart, which kills first) to release its resources.
func (c *Cluster) Kill(id proto.NodeID) error {
	n := c.node(id)
	c.mu.Lock()
	co, p := n.coord, n.part
	n.coord, n.part = nil, nil
	c.mu.Unlock()

	if co != nil {
		co.Stop()
	}
	if p != nil {
		p.Stop()
	}
	if n.path != "" && n.log != nil {
		err := n.log.Close()
		c.mu.Lock()
		n.log = nil
		c.mu.Unlock()
		return err
	}
	return nil
}

// Restart kills node id if it is up, then starts it again with the same
// Log, Hooks, and Handler. New runs recovery before returning.
func (c *Cluster) Restart(id proto.NodeID) error {
	if err := c.Kill(id); err != nil {
		return err
	}
	n := c.node(id)
	if n.path != "" {
		w, err := wal.Open(n.path)
		if err != nil {
			return err
		}
		c.mu.Lock()
		n.log = w
		c.mu.Unlock()
	}
	tr := c.Net.Endpoint(id)

	if id == CoordID {
		co, err := coord.New(coord.Options{
			ID: id, Participants: c.Parts, Transport: tr,
			Log: n.log, Config: c.Cfg, Hooks: n.hooks,
		})
		if err != nil {
			return fmt.Errorf("harness: restart %s: %w", id, err)
		}
		c.mu.Lock()
		n.coord = co
		c.mu.Unlock()
		return nil
	}

	p, err := participant.New(participant.Options{
		ID: id, Coordinator: CoordID, Transport: tr,
		Log: n.log, Handler: n.handler, Config: c.Cfg, Hooks: n.hooks, Locks: n.locks,
	})
	if err != nil {
		return fmt.Errorf("harness: restart %s: %w", id, err)
	}
	c.mu.Lock()
	n.part = p
	c.mu.Unlock()
	return nil
}

// Isolate partitions node id from every other node until Heal.
func (c *Cluster) Isolate(id proto.NodeID) {
	var others []proto.NodeID
	for _, o := range append([]proto.NodeID{CoordID}, c.Parts...) {
		if o != id {
			others = append(others, o)
		}
	}
	c.Net.Partition([]proto.NodeID{id}, others)
}

// Heal removes every partition.
func (c *Cluster) Heal() { c.Net.Heal() }

// Close stops every node, then the network. It is safe to call twice.
func (c *Cluster) Close() {
	c.mu.Lock()
	ids := make([]proto.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.Kill(id)
	}
	c.Net.Close()
}

// Outcomes returns each running participant's decision for tx, if it has one.
func (c *Cluster) Outcomes(tx proto.TxID) map[proto.NodeID]proto.Decision {
	out := make(map[proto.NodeID]proto.Decision)
	for _, id := range c.Parts {
		if p := c.Part(id); p != nil {
			if d, ok := p.Outcome(tx); ok {
				out[id] = d
			}
		}
	}
	return out
}

// ErrDisagree means two participants reached different outcomes.
var ErrDisagree = errors.New("harness: participants disagree")

// CheckAgree checks Atomicity for tx across running participants: every one
// that has an outcome has the same one. It returns that outcome, if any.
func (c *Cluster) CheckAgree(tx proto.TxID) (proto.Decision, bool, error) {
	outs := c.Outcomes(tx)
	ids := make([]proto.NodeID, 0, len(outs))
	for id := range outs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if len(ids) == 0 {
		return 0, false, nil
	}
	first := outs[ids[0]]
	for _, id := range ids[1:] {
		if outs[id] != first {
			return 0, false, fmt.Errorf("%w on tx %d: %v", ErrDisagree, tx, outs)
		}
	}
	return first, true, nil
}

// WaitOutcome waits until every participant in ps has an outcome for tx,
// checking agreement along the way, and returns the common outcome.
func (c *Cluster) WaitOutcome(tx proto.TxID, ps []proto.NodeID, within time.Duration) (proto.Decision, error) {
	deadline := time.Now().Add(within)
	for {
		if _, _, err := c.CheckAgree(tx); err != nil {
			return 0, err
		}
		outs := c.Outcomes(tx)
		all := true
		for _, id := range ps {
			if _, ok := outs[id]; !ok {
				all = false
				break
			}
		}
		if all && len(ps) > 0 {
			return outs[ps[0]], nil
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("harness: tx %d: only %v reached an outcome within %v (want %v)", tx, outs, within, ps)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
