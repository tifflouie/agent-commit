// Package participant is the 2PC participant library a service runs its
// Handler inside. Owner: Tiffany.
package participant

import (
	"p3/crash"
	"p3/proto"
	"sync"
)

// Options is everything the harness passes in. Restart = New with the same
// ID, Log, Handler, and Hooks after the old Participant stopped. The Handler
// survives restarts, like an external booking service.
type Options struct {
	ID          proto.NodeID
	Coordinator proto.NodeID
	Transport   proto.Transport
	Log         proto.Log
	Handler     proto.Handler
	Config      proto.Config
	Hooks       *crash.Hooks // nil outside tests
}

type Participant struct {
	o Options

	mu       sync.Mutex // guards outcomes, dead, deadAt
	outcomes map[proto.TxID]proto.Decision
	dead     bool
	deadAt   crash.Point

	quit     chan struct{}
	exited   chan struct{}
	stopOnce sync.Once
}

// New starts the participant's event loop.
func New(o Options) (*Participant, error) {
	p := &Participant{
		o:        o,
		outcomes: make(map[proto.TxID]proto.Decision),
		quit:     make(chan struct{}),
		exited:   make(chan struct{}),
	}
	go p.run()
	return p, nil
}

// Stop ends the event loop and closes the Transport. Used by harness Kill.
// It returns once the loop has exited, so the old node can no longer write
// to the log when the harness restarts it.
func (p *Participant) Stop() {
	p.stopOnce.Do(func() { close(p.quit) })
	<-p.exited
}

// Dead reports whether the node stopped at a crash point, and which one.
func (p *Participant) Dead() (crash.Point, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.deadAt, p.dead
}

// Outcome reports tx's final decision at this participant, if it has one.
// Tests use it to check that every participant reached the same outcome.
func (p *Participant) Outcome(tx proto.TxID) (proto.Decision, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	d, ok := p.outcomes[tx]
	return d, ok
}

type RecordKind string

const (
	RecPrepared RecordKind = "PREPARED" // fsynced before the vote is sent
	RecDecision RecordKind = "DECISION" // logged before calling Commit/Abort
	RecDone     RecordKind = "DONE"     // Commit/Abort applied
)

// Record is one participant log entry, JSON-encoded, one per Append.
type Record struct {
	Kind      RecordKind         `json:"k"`
	Tx        proto.TxID         `json:"tx"`
	Resources []proto.ResourceID `json:"rs,omitempty"` // PREPARED
	Vote      proto.Vote         `json:"v,omitempty"`  // PREPARED
	Decision  proto.Decision     `json:"d,omitempty"`  // DECISION
}

func (p *Participant) run() {
	defer close(p.exited)
	defer p.o.Transport.Close()
	defer func() {
		if r := recover(); r != nil {
			pt, ok := crash.IsCrash(r)
			if !ok {
				panic(r)
			}
			p.mu.Lock()
			p.dead, p.deadAt = true, pt
			p.mu.Unlock()
		}
	}()

	for {
		select {
		case <-p.quit:
			return
		case _, ok := <-p.o.Transport.Recv():
			if !ok {
				return
			}
		}
	}
}
