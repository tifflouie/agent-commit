// Package simnet is the in-memory, fault-injecting network. Every random
// choice comes from one seeded RNG; tests print Seed() on failure. When
// duplicating a message, deep-copy Ops and Participants. Owner: Tiffany.
package simnet

import (
	"fmt"
	"hash/fnv"
	"math/rand"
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

// Stats counts what happened to messages. Every Send and every duplicate
// copy ends up in exactly one of the other counters, so
// Sent + Duplicated == Delivered + Dropped + Blocked + Undeliverable + InFlight.
type Stats struct {
	Sent          int // Sends from open endpoints
	Duplicated    int // extra copies created by Faults.Dup
	Delivered     int // copies in the receiver's inbox, or already read from it
	Dropped       int // messages lost to Faults.Drop or a DropIf rule
	Blocked       int // copies lost to a partition, at send time or on arrival
	Undeliverable int // copies lost because the receiver was down, closed before reading them, or the network closed
	InFlight      int // copies still waiting out their delay
}

type link struct{ from, to proto.NodeID }

// pending is one delayed copy waiting on its timer.
type pending struct{ timer *time.Timer }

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
	pending   map[*pending]struct{} // delayed copies whose timers haven't fired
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
		pending:   make(map[*pending]struct{}),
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
// replaces the old endpoint; messages to id go to the new one. The old
// endpoint is closed, so a leftover goroutine from the old node can no longer
// send or receive.
func (n *Network) Endpoint(id proto.NodeID) proto.Transport {
	ep := newEndpoint(n, id)
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		ep.shutdown()
		return ep
	}
	old := n.endpoints[id]
	n.endpoints[id] = ep
	if old != nil {
		n.tracef("%s restarted", id)
	} else {
		n.tracef("%s opened", id)
	}
	n.mu.Unlock()
	if old != nil {
		old.shutdown()
	}
	return ep
}

// Partition drops all traffic between group a and group b until Heal.
// Partitions add up: after Partition(a, b) and Partition(b, c), both cuts
// hold. Traffic within a group, or to nodes in neither group, is unaffected.
// Messages already in flight across a new cut are lost when they arrive.
func (n *Network) Partition(a, b []proto.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, x := range a {
		for _, y := range b {
			if x == y {
				panic(fmt.Sprintf("simnet: %s is on both sides of the partition", x))
			}
			n.cut[link{x, y}] = true
			n.cut[link{y, x}] = true
		}
	}
	n.tracef("partition %v | %v", a, b)
}

// Heal removes every partition.
func (n *Network) Heal() {
	n.mu.Lock()
	n.cut = make(map[link]bool)
	n.tracef("healed")
	n.mu.Unlock()
}

// DropIf drops every message for which match returns true, before any random
// fault, e.g. every Prepare to p2:
//
//	net.DropIf(func(m proto.Message) bool { return m.Type == proto.MsgPrepare && m.To == "p2" })
//
// It returns a function that removes the rule. match runs with the network
// locked, so it must not call back into the network.
func (n *Network) DropIf(match func(m proto.Message) bool) (remove func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nextRule++
	id := n.nextRule
	n.rules = append(n.rules, rule{id: id, match: match})
	return func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		kept := n.rules[:0]
		for _, r := range n.rules {
			if r.id != id {
				kept = append(kept, r)
			}
		}
		n.rules = kept
	}
}

// Stats returns a snapshot of the message counters.
func (n *Network) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats
}

// SetTrace logs the fate of every message through logf (e.g. t.Logf); nil
// turns it off. Tracing stops when the network is closed.
func (n *Network) SetTrace(logf func(format string, args ...any)) {
	n.mu.Lock()
	n.trace = logf
	n.mu.Unlock()
}

// Close shuts the network down: every endpoint is closed, and messages in
// flight or unread are discarded and counted as Undeliverable. Pending
// delivery timers are stopped, so Stats is final when Close returns.
func (n *Network) Close() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.closed = true
	n.trace = nil
	// Stop every delayed copy still waiting and count it as lost now, so the
	// counters are final when Close returns. A timer that already fired is
	// blocked on n.mu; fire sees it's no longer pending and does nothing.
	for p := range n.pending {
		p.timer.Stop()
		n.stats.InFlight--
		n.stats.Undeliverable++
	}
	n.pending = make(map[*pending]struct{})
	eps := make([]*endpoint, 0, len(n.endpoints))
	for _, ep := range n.endpoints {
		eps = append(eps, ep)
	}
	n.endpoints = make(map[proto.NodeID]*endpoint)
	n.mu.Unlock()
	for _, ep := range eps {
		ep.shutdown()
	}
}

func newEndpoint(n *Network, id proto.NodeID) *endpoint {
	e := &endpoint{
		net:     n,
		id:      id,
		wake:    make(chan struct{}, 1),
		out:     make(chan proto.Message),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go e.pump()
	return e
}

func (e *endpoint) shutdown() {
	e.once.Do(func() {
		e.mu.Lock()
		e.closed = true // enqueue turns away anything new
		e.mu.Unlock()
		close(e.done)
		<-e.stopped // pump is gone, so nothing more reaches Recv

		// Whatever is still queued was counted as Delivered when it arrived,
		// but the node never read it: move it to Undeliverable.
		e.mu.Lock()
		lost := len(e.queue)
		e.queue = nil
		e.mu.Unlock()
		if lost > 0 {
			n := e.net
			n.mu.Lock()
			n.stats.Delivered -= lost
			n.stats.Undeliverable += lost
			n.tracef("%s closed with %d unread messages", e.id, lost)
			n.mu.Unlock()
		}
	})
	<-e.stopped
}

func (e *endpoint) isClosed() bool {
	select {
	case <-e.done:
		return true
	default:
		return false
	}
}

// tracef logs through the trace function, if any. Callers hold n.mu, which
// keeps a late timer from logging after Close (and after the test ends).
// Its arguments are evaluated even when tracing is off, so on the per-message
// path use traceMsg instead.
func (n *Network) tracef(format string, args ...any) {
	if n.trace != nil {
		n.trace("simnet: "+format, args...)
	}
}

// traceMsg logs what happened to m. It formats nothing unless tracing is on,
// so Send and delivery pay nothing for tracing in tests and benchmarks.
// Callers hold n.mu.
func (n *Network) traceMsg(m proto.Message, event string) {
	if n.trace != nil {
		n.trace("simnet: %s %s", describe(m), event)
	}
}

func (n *Network) send(from *endpoint, m proto.Message) {
	m.From = from.id // a node can't send as someone else
	n.mu.Lock()
	if n.closed || from.isClosed() {
		n.mu.Unlock()
		return
	}
	n.stats.Sent++

	// Always take the same four draws, so the k-th message on a link gets the
	// same rolls whether or not a rule or partition stops it first.
	r := n.linkRand(m.From, m.To)
	dropRoll, dupRoll, d1, d2 := r.Float64(), r.Float64(), r.Float64(), r.Float64()

	switch {
	case n.matchRule(m):
		n.stats.Dropped++
		n.traceMsg(m, "dropped by rule")
		n.mu.Unlock()
		return
	case n.cut[link{m.From, m.To}]:
		n.stats.Blocked++
		n.traceMsg(m, "blocked by partition")
		n.mu.Unlock()
		return
	case dropRoll < n.faults.Drop:
		n.stats.Dropped++
		n.traceMsg(m, "dropped")
		n.mu.Unlock()
		return
	}

	copies := []proto.Message{m}
	delays := []time.Duration{n.delay(d1)}
	if dupRoll < n.faults.Dup {
		dup := m
		dup.Ops = cloneOps(m.Ops)
		if m.Participants != nil {
			dup.Participants = append([]proto.NodeID(nil), m.Participants...)
		}
		copies = append(copies, dup)
		delays = append(delays, n.delay(d2))
		n.stats.Duplicated++
	}
	if n.trace != nil { // guard so the delays aren't formatted when tracing is off
		n.tracef("%s sent, delays %v", describe(m), delays)
	}

	for i := range copies {
		c := copies[i]
		n.stats.InFlight++
		if delays[i] <= 0 {
			// Arrives before Send returns, so a fault-free network is FIFO
			// per sender. Done under n.mu, so a racing Close can't miss it.
			n.deliverLocked(c)
			continue
		}
		// fire takes n.mu first, so it can't run before p.timer is set.
		p := &pending{}
		p.timer = time.AfterFunc(delays[i], func() { n.fire(p, c) })
		n.pending[p] = struct{}{}
	}
	n.mu.Unlock()
}

func (n *Network) delay(u float64) time.Duration {
	return time.Duration(u * float64(n.faults.MaxDelay))
}

// linkRand returns the random stream for one directed link. Callers hold n.mu.
func (n *Network) linkRand(from, to proto.NodeID) *rand.Rand {
	k := link{from, to}
	r := n.links[k]
	if r == nil {
		h := fnv.New64a()
		h.Write([]byte(from))
		h.Write([]byte{0})
		h.Write([]byte(to))
		r = rand.New(rand.NewSource(n.seed ^ int64(h.Sum64())))
		n.links[k] = r
	}
	return r
}

// matchRule reports whether a DropIf rule drops m. Callers hold n.mu.
func (n *Network) matchRule(m proto.Message) bool {
	for _, r := range n.rules {
		if r.match(m) {
			return true
		}
	}
	return false
}

// fire runs when a delayed copy's timer goes off.
func (n *Network) fire(p *pending, m proto.Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.pending[p]; !ok {
		return // Close already stopped this copy and counted it
	}
	delete(n.pending, p)
	n.deliverLocked(m)
}

// deliverLocked hands a copy to its receiver's inbox, or counts why it
// couldn't. It never blocks. Callers hold n.mu.
func (n *Network) deliverLocked(m proto.Message) {
	n.stats.InFlight--
	switch ep := n.endpoints[m.To]; {
	case n.closed:
		n.stats.Undeliverable++
	case n.cut[link{m.From, m.To}]:
		n.stats.Blocked++
		n.traceMsg(m, "blocked by partition in flight")
	case ep == nil || !ep.enqueue(m):
		n.stats.Undeliverable++
		n.traceMsg(m, "undeliverable, receiver is down")
	default:
		n.stats.Delivered++
		n.traceMsg(m, "delivered")
	}
}

func cloneOps(ops [][]byte) [][]byte {
	if ops == nil {
		return nil
	}
	c := make([][]byte, len(ops))
	for i, op := range ops {
		c[i] = append([]byte(nil), op...)
	}
	return c
}

func describe(m proto.Message) string {
	var what string
	switch m.Type {
	case proto.MsgPrepare:
		what = fmt.Sprintf("Prepare(%d ops)", len(m.Ops))
	case proto.MsgVote:
		what = "Vote(no)"
		if m.Vote == proto.VoteYes {
			what = "Vote(yes)"
		}
	case proto.MsgDecision:
		what = "Decision(abort)"
		if m.Decision == proto.DecisionCommit {
			what = "Decision(commit)"
		}
	case proto.MsgAck:
		what = "Ack"
	case proto.MsgQuery:
		what = "Query"
	case proto.MsgPeerQuery:
		what = "PeerQuery"
	case proto.MsgPeerAnswer:
		what = "PeerAnswer(abort)"
		if m.Decision == proto.DecisionCommit {
			what = "PeerAnswer(commit)"
		}
	default:
		what = fmt.Sprintf("type %d", m.Type)
	}
	return fmt.Sprintf("%s->%s tx %d %s", m.From, m.To, m.Tx, what)
}

// Send hands m to the network addressed to m.To, with m.From set to this
// node. It never blocks; m may be dropped, duplicated, or delayed. After
// Close it does nothing.
func (e *endpoint) Send(m proto.Message) { e.net.send(e, m) }

// Recv returns the inbox. It is closed when the endpoint is closed.
func (e *endpoint) Recv() <-chan proto.Message { return e.out }

// Close takes the node off the network, as if it crashed: messages waiting in
// its inbox are discarded and later messages to it are undeliverable. By the
// time Close returns, the Recv channel is closed. Reopen with Network.Endpoint.
func (e *endpoint) Close() {
	n := e.net
	n.mu.Lock()
	if n.endpoints[e.id] == e {
		delete(n.endpoints, e.id)
		n.tracef("%s closed", e.id)
	}
	n.mu.Unlock()
	e.shutdown()
}

// enqueue adds m to the inbox without blocking. It reports false if the
// endpoint is closed.
func (e *endpoint) enqueue(m proto.Message) bool {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return false
	}
	e.queue = append(e.queue, m)
	e.mu.Unlock()
	select {
	case e.wake <- struct{}{}:
	default:
	}
	return true
}

// pump moves messages from the queue to Recv, in order.
func (e *endpoint) pump() {
	defer close(e.stopped)
	defer close(e.out)
	for {
		e.mu.Lock()
		if len(e.queue) == 0 {
			e.mu.Unlock()
			select {
			case <-e.wake: // a message was added: go check the queue
				continue
			case <-e.done: // shut down: exit
				return
			}
		}
		m := e.queue[0]
		e.mu.Unlock()
		select {
		case e.out <- m:
			// Remove m only after the node has it, so a message still being
			// handed over when the endpoint closes is counted as lost.
			e.mu.Lock()
			e.queue[0] = proto.Message{}
			e.queue = e.queue[1:]
			e.mu.Unlock()
		case <-e.done:
			return
		}
	}
}
