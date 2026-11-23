// Package coord is the 2PC coordinator. For Sprint 1 it also implements
// proto.Client in-process. Owner: Su.
//
// All coordinator state is owned by one event-loop goroutine. Client calls,
// incoming messages, timer firings, and the resend ticker are all events run
// on that loop, so nothing here needs a lock except the dead/stopped flags
// that other goroutines read.
package coord

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"p3/crash"
	"p3/proto"
)

// ErrStopped is returned by client calls when the coordinator stopped
// (Stop or a crash point) before answering.
var ErrStopped = errors.New("coord: stopped")

var (
	ErrUnknownTx          = errors.New("coord: unknown transaction")
	ErrNotStaging         = errors.New("coord: transaction already committing or finished")
	ErrUnknownParticipant = errors.New("coord: unknown participant")
)

// Defaults used when a Config field is zero.
const (
	DefaultPrepareTimeout = time.Second
	DefaultResendInterval = 100 * time.Millisecond
)

// Options is everything the harness passes in. Restart = New with the same
// ID, Log, and Hooks after the old Coordinator stopped.
type Options struct {
	ID           proto.NodeID
	Participants []proto.NodeID
	Transport    proto.Transport
	Log          proto.Log
	Config       proto.Config
	Hooks        *crash.Hooks // nil outside tests
}

type txState int

const (
	stStaging   txState = iota // Begin called, ops being staged, nothing logged
	stPreparing                // BEGIN logged, Prepares sent, collecting votes
	stDecided                  // DECISION logged, waiting for acks
)

type txn struct {
	id       proto.TxID
	state    txState
	parts    []proto.NodeID // participants with staged ops, sorted
	ops      map[proto.NodeID][][]byte
	votes    map[proto.NodeID]bool
	acks     map[proto.NodeID]bool
	decision proto.Decision
	reason   string
	waiter   chan proto.Outcome // the blocked Commit call, if any
	timer    *time.Timer        // prepare timeout
}

func (t *txn) has(p proto.NodeID) bool {
	_, ok := t.ops[p]
	return ok
}

type Coordinator struct {
	o      Options
	isPart map[proto.NodeID]bool

	events    chan func()
	stop      chan struct{}
	stopOnce  sync.Once
	recovered chan struct{} // closed when recovery has finished
	done      chan struct{} // closed when the loop has exited

	mu     sync.Mutex
	dead   crash.Point
	isDead bool
	err    error // log failure that stopped the node

	// Owned by the event loop.
	nextTx proto.TxID
	active map[proto.TxID]*txn
	ended  map[proto.TxID]proto.Decision // END logged; kept to answer late Queries
}

var _ proto.Client = (*Coordinator)(nil)

// logFailure is the panic value used when the Log returns an error. The loop
// treats it like a crash: without a working log the coordinator cannot make
// progress safely.
type logFailure struct{ err error }

// New replays the log (recovery), then starts the event loop. It returns only
// after recovery finishes, so no new transaction starts before that.
func New(o Options) (*Coordinator, error) {
	if o.Transport == nil || o.Log == nil {
		return nil, errors.New("coord: Transport and Log are required")
	}
	if o.Config.PrepareTimeout <= 0 {
		o.Config.PrepareTimeout = DefaultPrepareTimeout
	}
	if o.Config.ResendInterval <= 0 {
		o.Config.ResendInterval = DefaultResendInterval
	}
	c := &Coordinator{
		o:         o,
		isPart:    make(map[proto.NodeID]bool),
		events:    make(chan func()),
		stop:      make(chan struct{}),
		recovered: make(chan struct{}),
		done:      make(chan struct{}),
		active:    make(map[proto.TxID]*txn),
		ended:     make(map[proto.TxID]proto.Decision),
	}
	for _, p := range o.Participants {
		c.isPart[p] = true
	}

	logged, err := c.replay()
	if err != nil {
		o.Transport.Close()
		return nil, err
	}
	go c.run(logged)
	// The loop runs recovery before it reads any message or client call, so a
	// Query already waiting in the inbox can't get presumed abort for a
	// transaction whose logged decision hasn't been rebuilt yet. If a crash
	// point hits during recovery, New still returns the node; callers see
	// that through Dead.
	select {
	case <-c.recovered:
	case <-c.done:
	}
	return c, nil
}

// Stop ends the event loop and closes the Transport. Used by harness Kill.
// It does not close the Log: the harness hands the same Log to the restarted
// node.
func (c *Coordinator) Stop() {
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.done
}

// Dead reports whether the node stopped at a crash point, and which one.
func (c *Coordinator) Dead() (crash.Point, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dead, c.isDead
}

// Err returns the log error that stopped the coordinator, if any.
func (c *Coordinator) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *Coordinator) Begin() (proto.TxID, error) {
	var id proto.TxID
	err := c.do(func() {
		c.nextTx++
		id = c.nextTx
		c.active[id] = &txn{id: id, state: stStaging, ops: make(map[proto.NodeID][][]byte)}
	})
	return id, err
}

func (c *Coordinator) Stage(tx proto.TxID, p proto.NodeID, op []byte) error {
	if !c.isPart[p] {
		return fmt.Errorf("%w: %s", ErrUnknownParticipant, p)
	}
	op = append([]byte(nil), op...)
	var err error
	if derr := c.do(func() {
		t, e := c.staging(tx)
		if e != nil {
			err = e
			return
		}
		t.ops[p] = append(t.ops[p], op)
	}); derr != nil {
		return derr
	}
	return err
}

// Commit runs two-phase commit for tx and blocks until the decision is logged
// and sent. It returns ErrStopped if the coordinator stops first; the outcome
// is then whatever recovery decides.
func (c *Coordinator) Commit(tx proto.TxID) (proto.Outcome, error) {
	var (
		w   chan proto.Outcome
		out proto.Outcome
		err error
	)
	if derr := c.do(func() { w, out, err = c.startCommit(tx) }); derr != nil {
		return proto.Outcome{}, derr
	}
	if err != nil || w == nil {
		return out, err
	}
	select {
	case out := <-w:
		return out, nil
	case <-c.done:
		// The decision may have been delivered just as the loop stopped.
		select {
		case out := <-w:
			return out, nil
		default:
			return proto.Outcome{}, ErrStopped
		}
	}
}

func (c *Coordinator) Abort(tx proto.TxID) error {
	var err error
	if derr := c.do(func() {
		if _, err = c.staging(tx); err == nil {
			delete(c.active, tx)
		}
	}); derr != nil {
		return derr
	}
	return err
}

type RecordKind string

const (
	RecBegin    RecordKind = "BEGIN"    // logged before any Prepare is sent
	RecDecision RecordKind = "DECISION" // fsynced before any Decision is sent
	RecEnd      RecordKind = "END"      // every participant acked
)

// Record is one coordinator log entry, JSON-encoded, one per Append.
type Record struct {
	Kind         RecordKind     `json:"k"`
	Tx           proto.TxID     `json:"tx"`
	Participants []proto.NodeID `json:"ps,omitempty"` // BEGIN
	Decision     proto.Decision `json:"d,omitempty"`  // DECISION
}

// ---- event loop ----

func (c *Coordinator) run(logged map[proto.TxID]*loggedTx) {
	defer close(c.done)
	defer c.o.Transport.Close()
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		if p, ok := crash.IsCrash(r); ok {
			c.mu.Lock()
			c.dead, c.isDead = p, true
			c.mu.Unlock()
			return
		}
		if lf, ok := r.(logFailure); ok {
			c.mu.Lock()
			c.err = lf.err
			c.mu.Unlock()
			return
		}
		panic(r)
	}()

	// Recovery first, on this goroutine: a crash point hit here is recovered
	// like any other, and nothing below reads a message until it is done.
	c.recoverTxs(logged)
	close(c.recovered)

	ticker := time.NewTicker(c.o.Config.ResendInterval)
	defer ticker.Stop()
	recv := c.o.Transport.Recv()
	for {
		select {
		case <-c.stop:
			return
		case f := <-c.events:
			f()
		case m, ok := <-recv:
			if !ok {
				return
			}
			c.handle(m)
		case <-ticker.C:
			c.resend()
		}
	}
}

// post queues f to run on the loop. It drops f if the loop has stopped.
func (c *Coordinator) post(f func()) {
	select {
	case c.events <- f:
	case <-c.done:
	}
}

// do runs f on the loop and waits for it to finish. It returns ErrStopped if
// the loop stops before or while running f.
func (c *Coordinator) do(f func()) error {
	finished := make(chan struct{})
	select {
	case c.events <- func() { f(); close(finished) }:
	case <-c.done:
		return ErrStopped
	}
	select {
	case <-finished:
		return nil
	case <-c.done:
		select {
		case <-finished:
			return nil
		default:
			return ErrStopped
		}
	}
}

func (c *Coordinator) staging(tx proto.TxID) (*txn, error) {
	t := c.active[tx]
	if t == nil {
		if _, ok := c.ended[tx]; ok {
			return nil, ErrNotStaging
		}
		return nil, ErrUnknownTx
	}
	if t.state != stStaging {
		return nil, ErrNotStaging
	}
	return t, nil
}

func (c *Coordinator) startCommit(tx proto.TxID) (chan proto.Outcome, proto.Outcome, error) {
	t, err := c.staging(tx)
	if err != nil {
		return nil, proto.Outcome{}, err
	}
	if len(t.ops) == 0 {
		// Nothing staged: nothing to make atomic.
		delete(c.active, tx)
		c.ended[tx] = proto.DecisionCommit
		return nil, proto.Outcome{Decision: proto.DecisionCommit}, nil
	}
	for p := range t.ops {
		t.parts = append(t.parts, p)
	}
	sort.Slice(t.parts, func(i, j int) bool { return t.parts[i] < t.parts[j] })

	c.append(Record{Kind: RecBegin, Tx: tx, Participants: t.parts})
	t.state = stPreparing
	t.votes = make(map[proto.NodeID]bool)
	t.waiter = make(chan proto.Outcome, 1)
	for _, p := range t.parts {
		c.sendPrepare(t, p)
	}
	t.timer = time.AfterFunc(c.o.Config.PrepareTimeout, func() {
		c.post(func() {
			if t.state == stPreparing {
				c.decide(t, proto.DecisionAbort, "prepare timeout")
			}
		})
	})
	return t.waiter, proto.Outcome{}, nil
}

// decide logs the decision, then sends it. The order is the whole point: once
// any participant can see a decision, it must already be durable here.
func (c *Coordinator) decide(t *txn, d proto.Decision, reason string) {
	c.o.Hooks.Hit(crash.CoordBeforeDecisionLog)
	c.append(Record{Kind: RecDecision, Tx: t.id, Decision: d})
	c.o.Hooks.Hit(crash.CoordAfterDecisionLog)

	if t.timer != nil {
		t.timer.Stop()
	}
	t.state = stDecided
	t.decision = d
	t.reason = reason
	t.acks = make(map[proto.NodeID]bool)
	for _, p := range t.parts {
		c.sendDecision(t, p)
		c.o.Hooks.Hit(crash.CoordAfterPartialSend)
	}
	if t.waiter != nil {
		t.waiter <- proto.Outcome{Decision: d, Reason: reason}
		t.waiter = nil
	}
}

func (c *Coordinator) handle(m proto.Message) {
	t := c.active[m.Tx]
	switch m.Type {
	case proto.MsgVote:
		// Repeats, votes from outsiders, and late votes are ignored. A
		// participant that missed the decision gets it from resend.
		if t == nil || t.state != stPreparing || !t.has(m.From) || t.votes[m.From] {
			return
		}
		t.votes[m.From] = true
		if m.Vote != proto.VoteYes {
			c.decide(t, proto.DecisionAbort, fmt.Sprintf("%s voted no", m.From))
			return
		}
		if len(t.votes) == len(t.parts) {
			c.decide(t, proto.DecisionCommit, "")
		}

	case proto.MsgAck:
		if t == nil || t.state != stDecided || !t.has(m.From) || t.acks[m.From] {
			return
		}
		t.acks[m.From] = true
		if len(t.acks) == len(t.parts) {
			c.append(Record{Kind: RecEnd, Tx: t.id})
			delete(c.active, t.id)
			c.ended[t.id] = t.decision
		}

	case proto.MsgQuery:
		switch {
		case t != nil && t.state == stDecided:
			c.reply(m.From, t.id, t.decision)
		case t != nil:
			// Still collecting votes (or never prepared). Answering abort
			// here without logging it could contradict a later commit, so
			// stay quiet; the participant asks again.
		default:
			d, ok := c.ended[m.Tx]
			if !ok {
				d = proto.DecisionAbort // presumed abort: no logged decision
			}
			c.reply(m.From, m.Tx, d)
		}
	}
}

// resend repeats Prepares nobody has voted on and Decisions nobody has acked.
// Both are exact copies, which receivers treat as repeats.
func (c *Coordinator) resend() {
	for _, t := range c.active {
		switch t.state {
		case stPreparing:
			for _, p := range t.parts {
				if !t.votes[p] {
					c.sendPrepare(t, p)
				}
			}
		case stDecided:
			for _, p := range t.parts {
				if !t.acks[p] {
					c.sendDecision(t, p)
				}
			}
		}
	}
}

// sendPrepare carries the transaction's whole participant list, so a
// participant left in doubt knows which peers to ask (cooperative
// termination). Every Prepare shares t.parts; receivers must not mutate it.
func (c *Coordinator) sendPrepare(t *txn, p proto.NodeID) {
	c.o.Transport.Send(proto.Message{
		Type: proto.MsgPrepare, From: c.o.ID, To: p, Tx: t.id,
		Ops: t.ops[p], Participants: t.parts,
	})
}

func (c *Coordinator) sendDecision(t *txn, p proto.NodeID) {
	c.reply(p, t.id, t.decision)
}

func (c *Coordinator) reply(to proto.NodeID, tx proto.TxID, d proto.Decision) {
	c.o.Transport.Send(proto.Message{Type: proto.MsgDecision, From: c.o.ID, To: to, Tx: tx, Decision: d})
}

func (c *Coordinator) append(r Record) {
	b, err := json.Marshal(r)
	if err != nil {
		panic(logFailure{err})
	}
	if err := c.o.Log.Append(b); err != nil {
		panic(logFailure{err})
	}
}

// ---- recovery ----

type loggedTx struct {
	parts    []proto.NodeID
	decided  bool
	decision proto.Decision
	ended    bool
}

// replay reads the log into a per-transaction summary and sets nextTx past
// every logged ID.
func (c *Coordinator) replay() (map[proto.TxID]*loggedTx, error) {
	txs := make(map[proto.TxID]*loggedTx)
	err := c.o.Log.Replay(func(b []byte) error {
		var r Record
		if err := json.Unmarshal(b, &r); err != nil {
			return fmt.Errorf("coord: bad log record %q: %w", b, err)
		}
		if r.Tx > c.nextTx {
			c.nextTx = r.Tx
		}
		lt := txs[r.Tx]
		if lt == nil {
			lt = &loggedTx{}
			txs[r.Tx] = lt
		}
		switch r.Kind {
		case RecBegin:
			lt.parts = r.Participants
		case RecDecision:
			lt.decided, lt.decision = true, r.Decision
		case RecEnd:
			lt.ended = true
		default:
			return fmt.Errorf("coord: unknown log record kind %q", r.Kind)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("coord: replay: %w", err)
	}
	return txs, nil
}

// recoverTxs finishes what the log says was in flight:
//   - END logged: done; remember the decision for late Queries.
//   - DECISION without END: resend the decision until everyone acks.
//   - BEGIN without DECISION: votes were lost with memory, so abort.
func (c *Coordinator) recoverTxs(logged map[proto.TxID]*loggedTx) {
	ids := make([]proto.TxID, 0, len(logged))
	for id := range logged {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	for _, id := range ids {
		lt := logged[id]
		if lt.ended {
			c.ended[id] = lt.decision
			continue
		}
		t := &txn{id: id, parts: lt.parts, ops: make(map[proto.NodeID][][]byte)}
		for _, p := range lt.parts {
			t.ops[p] = nil
		}
		c.active[id] = t
		if lt.decided {
			t.state = stDecided
			t.decision = lt.decision
			t.acks = make(map[proto.NodeID]bool)
			for _, p := range t.parts {
				c.sendDecision(t, p)
			}
			continue
		}
		t.state = stPreparing
		t.votes = make(map[proto.NodeID]bool)
		c.decide(t, proto.DecisionAbort, "coordinator restarted")
	}
}
