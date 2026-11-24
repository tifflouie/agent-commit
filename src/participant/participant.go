// Package participant is the 2PC participant library a service runs its
// Handler inside. Owner: Tiffany.
//
// Everything runs in one event-loop goroutine, so the protocol state needs no
// locks and crash points (crash.Hooks.Hit) panic on that goroutine, where the
// loop recovers them.
//
// On Prepare: Handler.Resources, take the locks (no-wait: if another
// transaction holds one, vote no), Handler.Prepare, log PREPARED, send the
// vote. A no vote decides the transaction here: release the locks and call
// Handler.Abort. If the yes vote would go out more than Tp after the Prepare
// arrived, the participant votes no and aborts on its own instead.
//
// On Decision: log DECISION, apply it through the Handler, log DONE, release
// the locks, ack. A repeated Decision is acked again without being reapplied.
//
// A participant still waiting for its decision after Config.TermTimeout asks
// the transaction's other participants (cooperative termination); see
// termination.go.
package participant

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"p3/crash"
	"p3/lockmanager"
	"p3/proto"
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
	// Locks records every lock and unlock, across restarts, for the
	// Isolation test. nil outside tests.
	Locks *lockmanager.Recorder
}

type phase int

const (
	voted   phase = iota + 1 // PREPARED logged with a yes vote; waiting for the decision
	decided                  // outcome known (DECISION logged, or we voted no)
)

// txn is what the participant knows about one transaction.
type txn struct {
	phase        phase
	vote         proto.Vote
	resources    []proto.ResourceID
	participants []proto.NodeID // everyone in the transaction, from Prepare
	decision     proto.Decision
	logged       bool      // DECISION record written
	done         bool      // decision applied through the Handler
	inDoubt      bool      // voted yes before a restart; resolved with MsgQuery
	since        time.Time // when the wait for the decision began: the yes vote, or the restart
}

type Participant struct {
	o      Options
	resend time.Duration

	// Owned by the event loop, and by New before the loop starts.
	txs   map[proto.TxID]*txn
	locks *lockmanager.Manager

	mu       sync.Mutex // guards outcomes, dead, deadAt
	outcomes map[proto.TxID]proto.Decision
	dead     bool
	deadAt   crash.Point

	quit     chan struct{}
	exited   chan struct{}
	stopOnce sync.Once
}

// New replays the log, restores prepared transactions and re-takes their
// locks from the logged resource IDs, and only then starts accepting
// messages. In-doubt transactions are resolved by sending MsgQuery.
func New(o Options) (*Participant, error) {
	if c := o.Config; c.TermTimeout != 0 && c.TermTimeout <= c.PrepareTimeout {
		o.Transport.Close()
		return nil, fmt.Errorf("participant %s: TermTimeout %v must be 0 or longer than PrepareTimeout %v",
			o.ID, c.TermTimeout, c.PrepareTimeout)
	}
	p := &Participant{
		o:        o,
		resend:   o.Config.ResendInterval,
		txs:      make(map[proto.TxID]*txn),
		locks:    lockmanager.New(o.Locks),
		outcomes: make(map[proto.TxID]proto.Decision),
		quit:     make(chan struct{}),
		exited:   make(chan struct{}),
	}
	if p.resend <= 0 {
		p.resend = 50 * time.Millisecond
	}
	if err := o.Log.Replay(p.replay); err != nil {
		o.Transport.Close() // the node never starts, so take it off the network
		return nil, fmt.Errorf("participant %s: replay: %w", o.ID, err)
	}
	// Re-take the locks of every transaction still waiting for its decision
	// before handling any message (TA 1). This can't conflict: a resource
	// changes hands only after its holder's DECISION is logged, so no two
	// transactions replay as voted on one resource. If they do, the log isn't
	// one we wrote, so refuse to start rather than run a prepared transaction
	// without its locks.
	for tx, t := range p.txs {
		if t.phase == voted {
			t.inDoubt = true
			t.since = time.Now()
			if ok, holder := p.locks.TryLock(tx, t.resources); !ok {
				o.Transport.Close()
				return nil, fmt.Errorf("participant %s: replay: tx %d is prepared on a resource tx %d also holds", o.ID, tx, holder)
			}
		}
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
// A node also stops if its log or Handler fails, with a point starting
// "part/" that names the failure.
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
	Kind         RecordKind         `json:"k"`
	Tx           proto.TxID         `json:"tx"`
	Resources    []proto.ResourceID `json:"rs,omitempty"` // PREPARED
	Participants []proto.NodeID     `json:"ps,omitempty"` // PREPARED: everyone in Tx, so recovery knows whom to ask
	Vote         proto.Vote         `json:"v,omitempty"`  // PREPARED
	Decision     proto.Decision     `json:"d,omitempty"`  // DECISION
}

// replay rebuilds one transaction's state from a log record.
func (p *Participant) replay(b []byte) error {
	var rec Record
	if err := json.Unmarshal(b, &rec); err != nil {
		return fmt.Errorf("bad record %q: %w", b, err)
	}
	t := p.txs[rec.Tx]
	if t == nil {
		t = &txn{}
		p.txs[rec.Tx] = t
	}
	switch rec.Kind {
	case RecPrepared:
		t.vote, t.resources, t.participants = rec.Vote, rec.Resources, rec.Participants
		if rec.Vote == proto.VoteYes {
			t.phase = voted
		} else {
			t.phase, t.decision = decided, proto.DecisionAbort
		}
	case RecDecision:
		t.phase, t.decision, t.logged = decided, rec.Decision, true
	case RecDone:
		t.done = true
		p.setOutcome(rec.Tx, t.decision)
	default:
		return fmt.Errorf("unknown record kind %q", rec.Kind)
	}
	return nil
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

	p.finishRecovery()
	tick := time.NewTicker(p.resend)
	defer tick.Stop()
	for {
		select {
		case <-p.quit:
			return
		case m, ok := <-p.o.Transport.Recv():
			if !ok {
				return
			}
			switch m.Type {
			case proto.MsgPrepare:
				p.onPrepare(m)
			case proto.MsgDecision:
				p.onDecision(m)
			case proto.MsgPeerQuery:
				p.onPeerQuery(m)
			case proto.MsgPeerAnswer:
				p.onPeerAnswer(m)
			}
		case <-tick.C:
			p.sendQueries()
			p.sendPeerQueries()
		}
	}
}

// finishRecovery completes work a crash interrupted, before any message is
// handled: a logged decision not yet applied is applied (Commit and Abort are
// safe to repeat), and a no vote's Abort is repeated in case it never ran.
func (p *Participant) finishRecovery() {
	for tx, t := range p.txs {
		if t.phase != decided || t.done {
			continue
		}
		if t.logged {
			p.apply(tx, t, p.o.Coordinator)
		} else {
			p.handlerAbort(tx)
			t.done = true
			p.setOutcome(tx, proto.DecisionAbort)
		}
	}
	p.sendQueries()
}

func (p *Participant) onPrepare(m proto.Message) {
	if t, ok := p.txs[m.Tx]; ok {
		// A repeat: give the same answer as the first time.
		p.send(proto.Message{Type: proto.MsgVote, To: m.From, Tx: m.Tx, Vote: t.vote})
		return
	}

	start := time.Now()
	vote := proto.VoteNo
	rs, err := p.o.Handler.Resources(m.Tx, m.Ops)
	if err == nil {
		if locked, _ := p.locks.TryLock(m.Tx, rs); locked {
			vote = p.o.Handler.Prepare(m.Tx, m.Ops)
			if vote == proto.VoteYes && p.o.Config.Tp > 0 && time.Since(start) > p.o.Config.Tp {
				vote = proto.VoteNo // too late to vote yes: abort on our own (Tp)
			}
		}
	}
	ps := append([]proto.NodeID(nil), m.Participants...) // our own copy: messages are shared
	t := &txn{vote: vote, resources: rs, participants: ps}
	p.txs[m.Tx] = t

	p.o.Hooks.Hit(crash.PartBeforeVoteLog)
	p.append(Record{Kind: RecPrepared, Tx: m.Tx, Resources: rs, Participants: ps, Vote: vote})
	p.o.Hooks.Hit(crash.PartAfterVoteLog)

	if vote == proto.VoteYes {
		t.phase, t.since = voted, time.Now()
	} else {
		// A no vote decides the transaction here. Abort releases anything
		// Prepare held (it voted yes but too late, for instance).
		p.locks.Unlock(m.Tx)
		p.handlerAbort(m.Tx)
		t.phase, t.decision, t.done = decided, proto.DecisionAbort, true
		p.setOutcome(m.Tx, proto.DecisionAbort)
	}
	p.send(proto.Message{Type: proto.MsgVote, To: m.From, Tx: m.Tx, Vote: vote})
}

func (p *Participant) onDecision(m proto.Message) {
	t, ok := p.txs[m.Tx]
	switch {
	case !ok:
		// No vote was ever logged for this tx (the Prepare was lost, or we
		// crashed before logging it), so we never voted yes and the decision
		// must be abort. A commit here would be a coordinator bug: don't ack it.
		if m.Decision != proto.DecisionAbort {
			return
		}
		// Log the abort and apply it like any other decision. Abort releases
		// a hold Prepare placed before a crash, and the log record means a
		// late Prepare for this tx is refused, even after a restart.
		t = &txn{vote: proto.VoteNo}
		p.txs[m.Tx] = t
		p.append(Record{Kind: RecDecision, Tx: m.Tx, Decision: proto.DecisionAbort})
		t.phase, t.decision, t.logged = decided, proto.DecisionAbort, true
		p.apply(m.Tx, t, m.From)
	case t.phase == voted:
		p.append(Record{Kind: RecDecision, Tx: m.Tx, Decision: m.Decision})
		t.phase, t.decision, t.logged = decided, m.Decision, true
		p.apply(m.Tx, t, m.From)
	case t.decision == m.Decision:
		// A resend or duplicate of a decision we already have: ack again.
		p.send(proto.Message{Type: proto.MsgAck, To: m.From, Tx: m.Tx})
	default:
		// Commit for a tx we voted no on: a coordinator bug. Don't ack.
	}
}

// apply carries out a logged decision, logs DONE, releases the locks, and
// acks.
func (p *Participant) apply(tx proto.TxID, t *txn, ackTo proto.NodeID) {
	p.finish(tx, t)
	p.send(proto.Message{Type: proto.MsgAck, To: ackTo, Tx: tx})
}

// finish is apply without the ack, for a decision that didn't come from the
// coordinator (cooperative termination).
func (p *Participant) finish(tx proto.TxID, t *txn) {
	if t.decision == proto.DecisionCommit {
		if err := p.o.Handler.Commit(tx); err != nil {
			p.fail("handler-commit", err) // VoteYes promised Commit would succeed
		}
		p.o.Hooks.Hit(crash.PartAfterCommitApply)
	} else {
		p.handlerAbort(tx)
	}
	p.append(Record{Kind: RecDone, Tx: tx})
	t.done = true
	p.locks.Unlock(tx)
	p.setOutcome(tx, t.decision)
}

// sendQueries asks the coordinator about every transaction that was waiting
// for its decision when this node restarted.
func (p *Participant) sendQueries() {
	for tx, t := range p.txs {
		if t.inDoubt && t.phase == voted {
			p.send(proto.Message{Type: proto.MsgQuery, To: p.o.Coordinator, Tx: tx})
		}
	}
}

func (p *Participant) handlerAbort(tx proto.TxID) {
	if err := p.o.Handler.Abort(tx); err != nil {
		p.fail("handler-abort", err)
	}
}

func (p *Participant) append(rec Record) {
	b, err := json.Marshal(rec)
	if err != nil {
		p.fail("encode-record", err)
	}
	if err := p.o.Log.Append(b); err != nil {
		p.fail("log-append", err)
	}
}

func (p *Participant) send(m proto.Message) { p.o.Transport.Send(m) }

func (p *Participant) setOutcome(tx proto.TxID, d proto.Decision) {
	p.mu.Lock()
	p.outcomes[tx] = d
	p.mu.Unlock()
}

// fail stops the node when its log or Handler fails: going on without a
// durable log, or after a broken promise, could break atomicity. It reuses
// the crash path, so Dead reports what failed.
func (p *Participant) fail(what string, err error) {
	panic(crash.Crashed{Point: crash.Point(fmt.Sprintf("part/%s: %v", what, err))})
}
