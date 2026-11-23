// Package agents is the demo's scripted booking agents: a flight agent, a
// hotel agent and a calendar agent, each a proto.Handler that a participant
// runs. Owner: Tiffany.
//
// A traveler's request names what they want ("hotel in SF, Dec 4-6"), not a
// specific booking. The agent picks one of a fixed list of options for it and
// books that option in its own mockbook. Per the TA's feedback there is no
// LLM: the pick comes from a generator seeded with the run's seed, the
// agent's name and the transaction ID. So a replay with the same seed picks
// the same options, and Resources and Prepare, which the participant calls
// separately, always agree on the pick, even when a Prepare is retried after
// a crash.
//
// The pick happens in Resources, before the participant takes its locks, so
// the lock is on the option that gets booked. An option with no units left
// makes Prepare vote no, which aborts the whole trip: the demo's sold-out
// hotel.
package agents

import (
	"fmt"

	"p3/mockbook"
	"p3/proto"
)

// Catalog is what an agent can book.
type Catalog struct {
	// Stock is how many units of each option there are.
	Stock map[proto.ResourceID]int
	// Requests lists, for each request the agent understands, the options it
	// picks from.
	Requests map[string][]proto.ResourceID
}

// Agent is a scripted booking agent. Its holds and bookings are per option,
// in the embedded mockbook.Service, which also gives it Commit, Abort,
// Bookings and Held.
type Agent struct {
	*mockbook.Service
	name     string
	seed     int64
	requests map[string][]proto.ResourceID
}

// New returns an agent that books from c. seed is the run's seed.
func New(name string, seed int64, c Catalog) (*Agent, error) {
	if len(c.Requests) == 0 {
		return nil, fmt.Errorf("agents: %s understands no requests", name)
	}
	requests := make(map[string][]proto.ResourceID, len(c.Requests))
	for req, opts := range c.Requests {
		if len(opts) == 0 {
			return nil, fmt.Errorf("agents: %s: request %q has no options", name, req)
		}
		for _, o := range opts {
			if _, ok := c.Stock[o]; !ok {
				return nil, fmt.Errorf("agents: %s: option %q for request %q has no stock", name, o, req)
			}
		}
		requests[req] = append([]proto.ResourceID(nil), opts...)
	}
	return &Agent{Service: mockbook.New(c.Stock), name: name, seed: seed, requests: requests}, nil
}

// Name is the agent's name, such as "hotel".
func (a *Agent) Name() string { return a.name }
