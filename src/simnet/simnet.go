// Package simnet is the in-memory, fault-injecting network. Every random
// choice comes from one seeded RNG; tests print Seed() on failure. When
// duplicating a message, deep-copy Ops. Owner: Tiffany.
package simnet

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"p3/proto"
)

// Faults are applied to every message independently.
type Faults struct {
	Drop     float64       // probability a message is dropped
	Dup      float64       // probability a message is delivered twice
	MaxDelay time.Duration // each delivery waits a random [0, MaxDelay); this also reorders
}

func (f Faults) validate() {
	if f.Drop < 0 || f.Drop > 1 || f.Dup < 0 || f.Dup > 1 || f.MaxDelay < 0 {
		panic(fmt.Sprintf("simnet: bad faults %+v: Drop and Dup must be in [0, 1], MaxDelay >= 0", f))
	}
}

type Stats struct {
	Sent          int
	Duplicated    int
	Delivered     int
	Dropped       int
	Blocked       int
	Undeliverable int
	InFlight      int
}

type link struct{ from, to proto.NodeID }

type rule struct {
	id    int
	match func(m proto.Message) bool
}

type endpoint struct {
	net *Network
	id  proto.NodeID

	mu     sync.Mutex
	closed bool
	queue  []proto.Message

	wake    chan struct{} // nudges pump when the queue grows
	out     chan proto.Message
	done    chan struct{} // closed by shutdown
	stopped chan struct{} // closed when pump exits
	once    sync.Once
}

type Network struct {
	seed int64

	mu        sync.Mutex
	closed    bool
	faults    Faults
	endpoints map[proto.NodeID]*endpoint
	links     map[link]*rand.Rand
	cut       map[link]bool // partitioned pairs, stored in both directions
	rules     []rule
	nextRule  int
	stats     Stats
	trace     func(format string, args ...any)
}

// New returns a fault-free network whose random choices all derive from seed.
// Call SetFaults to turn faults on.
func New(seed int64) *Network {
	return &Network{
		seed:      seed,
		endpoints: make(map[proto.NodeID]*endpoint),
		links:     make(map[link]*rand.Rand),
		cut:       make(map[link]bool),
	}
}

// Seed returns the seed this network was built with.
func (n *Network) Seed() int64 { return n.seed }

// SetFaults changes fault rates for all future messages. Messages already in
// flight keep the delay they were given.
func (n *Network) SetFaults(f Faults) {
	f.validate()
	n.mu.Lock()
	n.faults = f
	n.mu.Unlock()
}

// Endpoint opens id's endpoint. Opening the same id again (a restart)
// replaces the old endpoint; messages to id go to the new one.
func (n *Network) Endpoint(id proto.NodeID) proto.Transport { panic("TODO(tiffany)") }

// Partition drops all traffic between group a and group b until Heal.
func (n *Network) Partition(a, b []proto.NodeID) { panic("TODO(tiffany)") }

// Heal removes every partition.
func (n *Network) Heal() { panic("TODO(tiffany)") }
