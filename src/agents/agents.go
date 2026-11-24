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
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand"
	"sort"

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
	stock    map[proto.ResourceID]int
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
	stock := make(map[proto.ResourceID]int, len(c.Stock))
	for o, n := range c.Stock {
		stock[o] = n
	}
	return &Agent{Service: mockbook.New(c.Stock), name: name, seed: seed, requests: requests, stock: stock}, nil
}

// Options lists everything the agent can book, sorted, for the status page.
func (a *Agent) Options() []proto.ResourceID {
	out := make([]proto.ResourceID, 0, len(a.stock))
	for o := range a.stock {
		out = append(out, o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Stock is how many units of option o there are in all, booked or not.
func (a *Agent) Stock(o proto.ResourceID) int { return a.stock[o] }

// Name is the agent's name, such as "hotel".
func (a *Agent) Name() string { return a.name }

// Choose returns the option the agent picks for each of tx's ops, in order.
// The same seed, agent name, tx and ops always give the same picks.
func (a *Agent) Choose(tx proto.TxID, ops [][]byte) ([]proto.ResourceID, error) {
	rng := a.rng(tx)
	picks := make([]proto.ResourceID, len(ops))
	for i, op := range ops {
		opts, ok := a.requests[string(op)]
		if !ok {
			return nil, fmt.Errorf("agents: %s has no request %q", a.name, op)
		}
		picks[i] = opts[rng.Intn(len(opts))]
	}
	return picks, nil
}

// rng is the generator for tx's picks. The agent's name is in the seed too,
// so the agents in one trip don't all pick their first option together.
func (a *Agent) rng(tx proto.TxID) *rand.Rand {
	h := fnv.New64a()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(a.seed))
	h.Write(b[:])
	h.Write([]byte(a.name))
	binary.LittleEndian.PutUint64(b[:], uint64(tx))
	h.Write(b[:])
	return rand.New(rand.NewSource(int64(h.Sum64())))
}

// Resources returns the options Choose picks, distinct and sorted, so the
// participant locks exactly what Prepare will hold.
func (a *Agent) Resources(tx proto.TxID, ops [][]byte) ([]proto.ResourceID, error) {
	picks, err := a.picked(tx, ops)
	if err != nil {
		return nil, err
	}
	return a.Service.Resources(tx, picks)
}

// Prepare holds the options Choose picks, or votes no if any of them has no
// units left. An unknown request votes no too.
func (a *Agent) Prepare(tx proto.TxID, ops [][]byte) proto.Vote {
	picks, err := a.picked(tx, ops)
	if err != nil {
		return proto.VoteNo
	}
	return a.Service.Prepare(tx, picks)
}

// picked is Choose, as the ops the mockbook books.
func (a *Agent) picked(tx proto.TxID, ops [][]byte) ([][]byte, error) {
	ids, err := a.Choose(tx, ops)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(ids))
	for i, id := range ids {
		out[i] = []byte(id)
	}
	return out, nil
}
