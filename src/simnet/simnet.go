// Package simnet is the in-memory, fault-injecting network. Every random
// choice comes from one seeded RNG; tests print Seed() on failure. When
// duplicating a message, deep-copy Ops. Owner: Tiffany.
package simnet

import (
	"time"

	"p3/proto"
)

// Faults are applied to every message independently.
type Faults struct {
	Drop     float64       // probability a message is dropped
	Dup      float64       // probability a message is delivered twice
	MaxDelay time.Duration // each delivery waits a random [0, MaxDelay); this also reorders
}

type Network struct {
	// TODO(tiffany)
}

func New(seed int64) *Network { panic("TODO(tiffany)") }

// Seed returns the seed this network was built with.
func (n *Network) Seed() int64 { panic("TODO(tiffany)") }

// SetFaults changes fault rates for all future messages.
func (n *Network) SetFaults(f Faults) { panic("TODO(tiffany)") }

// Endpoint opens id's endpoint. Opening the same id again (a restart)
// replaces the old endpoint; messages to id go to the new one.
func (n *Network) Endpoint(id proto.NodeID) proto.Transport { panic("TODO(tiffany)") }

// Partition drops all traffic between group a and group b until Heal.
func (n *Network) Partition(a, b []proto.NodeID) { panic("TODO(tiffany)") }

// Heal removes every partition.
func (n *Network) Heal() { panic("TODO(tiffany)") }
