package coord

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"p3/crash"
	"p3/memlog"
	"p3/proto"
)

// These tests drive the coordinator against scripted participants over an
// in-memory fake network, so they don't depend on package participant or
// simnet. End-to-end tests with real participants live in package harness.

var testCfg = proto.Config{
	PrepareTimeout: 100 * time.Millisecond,
	Tp:             100 * time.Millisecond,
	ResendInterval: 20 * time.Millisecond,
}

const slack = 3 // timeout assertions allow 3x (design.md)

// ---- fake network and scripted participants ----

type fakeTransport struct {
	net    *fakeNet
	in     chan proto.Message
	closed chan struct{}
	once   sync.Once
}

func (t *fakeTransport) Send(m proto.Message) {
	select {
	case <-t.closed:
		return
	default:
	}
	t.net.fromCoord(m)
}
func (t *fakeTransport) Recv() <-chan proto.Message { return t.in }
func (t *fakeTransport) Close()                     { t.once.Do(func() { close(t.closed) }) }

func (t *fakeTransport) deliver(m proto.Message) {
	go func() {
		select {
		case t.in <- m:
		case <-t.closed:
		}
	}()
}

type behavior struct {
	vote   proto.Vote
	silent bool // never vote
	noAck  bool // never ack decisions
}

type fakeNet struct {
	t  *testing.T
	mu sync.Mutex

	cur      *fakeTransport
	behave   map[proto.NodeID]behavior
	dup      bool                            // deliver every reply twice
	dropDec  map[proto.NodeID]int            // drop this many Decisions to a node
	prepares map[proto.NodeID][]proto.TxID   // Prepares received, in order
	lists    map[proto.NodeID][]proto.NodeID // Participants on the last Prepare to a node
	decided  map[proto.NodeID]map[proto.TxID]proto.Decision
	decCount map[proto.NodeID]int // Decisions received (including repeats)
	other    []proto.Message      // replies to Queries etc.
}

func newFakeNet(t *testing.T) *fakeNet {
	return &fakeNet{
		t:        t,
		behave:   make(map[proto.NodeID]behavior),
		dropDec:  make(map[proto.NodeID]int),
		prepares: make(map[proto.NodeID][]proto.TxID),
		lists:    make(map[proto.NodeID][]proto.NodeID),
		decided:  make(map[proto.NodeID]map[proto.TxID]proto.Decision),
		decCount: make(map[proto.NodeID]int),
	}
}

// endpoint opens the coordinator's endpoint; a second call is a restart.
func (n *fakeNet) endpoint() *fakeTransport {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cur != nil {
		n.cur.Close()
	}
	n.cur = &fakeTransport{net: n, in: make(chan proto.Message), closed: make(chan struct{})}
	return n.cur
}

// toCoord sends m to whichever coordinator endpoint is current.
func (n *fakeNet) toCoord(m proto.Message) {
	n.mu.Lock()
	cur := n.cur
	dup := n.dup
	n.mu.Unlock()
	cur.deliver(m)
	if dup {
		cur.deliver(m)
	}
}

// fromCoord plays every participant's side of the protocol.
func (n *fakeNet) fromCoord(m proto.Message) {
	n.mu.Lock()
	b := n.behave[m.To]
	var reply *proto.Message
	switch m.Type {
	case proto.MsgPrepare:
		n.prepares[m.To] = append(n.prepares[m.To], m.Tx)
		n.lists[m.To] = append([]proto.NodeID(nil), m.Participants...)
		if !b.silent {
			reply = &proto.Message{Type: proto.MsgVote, From: m.To, To: m.From, Tx: m.Tx, Vote: b.vote}
		}
	case proto.MsgDecision:
		if n.dropDec[m.To] > 0 {
			n.dropDec[m.To]--
			break
		}
		n.decCount[m.To]++
		if n.decided[m.To] == nil {
			n.decided[m.To] = make(map[proto.TxID]proto.Decision)
		}
		if prev, ok := n.decided[m.To][m.Tx]; ok && prev != m.Decision {
			n.t.Errorf("%s got decision %v for tx %d after %v", m.To, m.Decision, m.Tx, prev)
		}
		n.decided[m.To][m.Tx] = m.Decision
		if !b.noAck {
			reply = &proto.Message{Type: proto.MsgAck, From: m.To, To: m.From, Tx: m.Tx}
		}
	default:
		n.other = append(n.other, m)
	}
	n.mu.Unlock()
	if reply != nil {
		n.toCoord(*reply)
	}
}

func (n *fakeNet) set(f func(n *fakeNet)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	f(n)
}

func (n *fakeNet) decision(p proto.NodeID, tx proto.TxID) (proto.Decision, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	d, ok := n.decided[p][tx]
	return d, ok
}

func (n *fakeNet) prepared(p proto.NodeID) []proto.TxID {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]proto.TxID(nil), n.prepares[p]...)
}

// ---- helpers ----

var parts = []proto.NodeID{"p1", "p2", "p3"}

type rig struct {
	t     *testing.T
	net   *fakeNet
	log   *memlog.Log
	hooks *crash.Hooks
	c     *Coordinator
}

func newRig(t *testing.T) *rig {
	r := &rig{t: t, net: newFakeNet(t), log: memlog.New(), hooks: &crash.Hooks{}}
	r.start()
	t.Cleanup(func() { r.c.Stop() })
	return r
}

// start creates (or restarts) the coordinator with the same Log and Hooks.
func (r *rig) start() {
	r.t.Helper()
	c, err := New(Options{
		ID: "coord", Participants: parts, Transport: r.net.endpoint(),
		Log: r.log, Config: testCfg, Hooks: r.hooks,
	})
	if err != nil {
		r.t.Fatalf("New: %v", err)
	}
	r.c = c
}

func (r *rig) restart() {
	r.t.Helper()
	r.c.Stop()
	r.start()
}

// stageAll begins a transaction with one op on each given participant.
func (r *rig) stageAll(ps ...proto.NodeID) proto.TxID {
	r.t.Helper()
	tx, err := r.c.Begin()
	if err != nil {
		r.t.Fatalf("Begin: %v", err)
	}
	for _, p := range ps {
		if err := r.c.Stage(tx, p, []byte("seat-"+string(p))); err != nil {
			r.t.Fatalf("Stage: %v", err)
		}
	}
	return tx
}

func (r *rig) records() []Record {
	var recs []Record
	r.log.Replay(func(b []byte) error {
		var rec Record
		if err := json.Unmarshal(b, &rec); err != nil {
			r.t.Fatalf("bad record %q: %v", b, err)
		}
		recs = append(recs, rec)
		return nil
	})
	return recs
}

func (r *rig) count(kind RecordKind, tx proto.TxID) int {
	n := 0
	for _, rec := range r.records() {
		if rec.Kind == kind && rec.Tx == tx {
			n++
		}
	}
	return n
}

func eventually(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// allDecide waits for every participant in ps to receive decision d for tx.
func (r *rig) allDecide(tx proto.TxID, d proto.Decision, ps ...proto.NodeID) {
	r.t.Helper()
	for _, p := range ps {
		eventually(r.t, string(p)+" to learn the decision", time.Second, func() bool {
			got, ok := r.net.decision(p, tx)
			if ok && got != d {
				r.t.Fatalf("%s decided %v, want %v", p, got, d)
			}
			return ok
		})
	}
}

func (r *rig) waitEnd(tx proto.TxID) {
	r.t.Helper()
	eventually(r.t, "END to be logged", time.Second, func() bool { return r.count(RecEnd, tx) == 1 })
}

// ---- normal case ----

func TestCommitAllYes(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		for _, p := range parts {
			n.behave[p] = behavior{vote: proto.VoteYes}
		}
	})
	tx := r.stageAll(parts...)
	out, err := r.c.Commit(tx)
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v; want commit", out, err)
	}
	r.allDecide(tx, proto.DecisionCommit, parts...)
	r.waitEnd(tx)

	recs := r.records()
	if len(recs) != 3 || recs[0].Kind != RecBegin || recs[1].Kind != RecDecision || recs[2].Kind != RecEnd {
		t.Fatalf("log = %+v, want BEGIN, DECISION, END", recs)
	}
	if got := recs[0].Participants; len(got) != 3 {
		t.Fatalf("BEGIN participants = %v", got)
	}
}

func TestVoteNoAbortsEveryone(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		n.behave["p1"] = behavior{vote: proto.VoteYes}
		n.behave["p2"] = behavior{vote: proto.VoteNo}
		n.behave["p3"] = behavior{vote: proto.VoteYes}
	})
	tx := r.stageAll(parts...)
	out, err := r.c.Commit(tx)
	if err != nil || out.Decision != proto.DecisionAbort || !strings.Contains(out.Reason, "p2 voted no") {
		t.Fatalf("Commit = %+v, %v; want abort because p2 voted no", out, err)
	}
	r.allDecide(tx, proto.DecisionAbort, parts...)
	r.waitEnd(tx)
}

func TestPrepareTimeout(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		n.behave["p1"] = behavior{vote: proto.VoteYes}
		n.behave["p2"] = behavior{silent: true}
	})
	tx := r.stageAll("p1", "p2")
	start := time.Now()
	out, err := r.c.Commit(tx)
	took := time.Since(start)
	if err != nil || out.Decision != proto.DecisionAbort || out.Reason != "prepare timeout" {
		t.Fatalf("Commit = %+v, %v; want abort on prepare timeout", out, err)
	}
	if took < testCfg.PrepareTimeout || took > slack*testCfg.PrepareTimeout {
		t.Fatalf("timed out after %v, want about %v", took, testCfg.PrepareTimeout)
	}
	// The silent participant still learns the outcome (it acks decisions).
	r.allDecide(tx, proto.DecisionAbort, "p1", "p2")
}

func TestPreparesOnlyStagedParticipants(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p2"] = behavior{vote: proto.VoteYes} })
	tx := r.stageAll("p2")
	if out, err := r.c.Commit(tx); err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
	if got := r.net.prepared("p1"); len(got) != 0 {
		t.Fatalf("p1 got Prepares %v but had no ops", got)
	}
}

// Every Prepare names all of the transaction's participants (and nobody
// else), so one left in doubt knows whom to ask. A resent Prepare is an exact
// copy, list included.
func TestPrepareCarriesParticipants(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		n.behave["p1"] = behavior{vote: proto.VoteYes}
		n.behave["p3"] = behavior{silent: true}
	})
	// Commit collects the participants from a map, so they reach the sort in
	// any order; the list comes out sorted whatever that order was.
	tx := r.stageAll("p3", "p1")
	done := make(chan proto.Outcome)
	go func() { out, _ := r.c.Commit(tx); done <- out }()
	eventually(t, "a resent Prepare", time.Second, func() bool { return len(r.net.prepared("p3")) >= 2 })
	<-done // p3 never votes, so this aborts at PrepareTimeout; its last Prepare was a resend
	want := []proto.NodeID{"p1", "p3"}
	for _, p := range want {
		var got []proto.NodeID
		r.net.set(func(n *fakeNet) { got = n.lists[p] })
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Prepare to %s listed participants %v, want %v", p, got, want)
		}
	}
}

func TestClientAbort(t *testing.T) {
	r := newRig(t)
	tx := r.stageAll("p1", "p2")
	if err := r.c.Abort(tx); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := r.c.Commit(tx); !errors.Is(err, ErrUnknownTx) {
		t.Fatalf("Commit after Abort = %v, want ErrUnknownTx", err)
	}
	if len(r.net.prepared("p1")) != 0 || len(r.records()) != 0 {
		t.Fatalf("Abort before Commit should send and log nothing")
	}
}

func TestClientErrors(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{vote: proto.VoteYes} })
	tx, _ := r.c.Begin()
	if err := r.c.Stage(tx, "nobody", []byte("x")); !errors.Is(err, ErrUnknownParticipant) {
		t.Fatalf("Stage to unknown participant = %v", err)
	}
	if err := r.c.Stage(999, "p1", []byte("x")); !errors.Is(err, ErrUnknownTx) {
		t.Fatalf("Stage to unknown tx = %v", err)
	}
	r.c.Stage(tx, "p1", []byte("x"))
	if _, err := r.c.Commit(tx); err != nil {
		t.Fatal(err)
	}
	if err := r.c.Stage(tx, "p1", []byte("y")); !errors.Is(err, ErrNotStaging) {
		t.Fatalf("Stage after Commit = %v, want ErrNotStaging", err)
	}
	if err := r.c.Abort(tx); !errors.Is(err, ErrNotStaging) {
		t.Fatalf("Abort after Commit = %v, want ErrNotStaging", err)
	}
	if _, err := r.c.Commit(tx); !errors.Is(err, ErrNotStaging) {
		t.Fatalf("second Commit = %v, want ErrNotStaging", err)
	}
}

func TestEmptyTransactionCommits(t *testing.T) {
	r := newRig(t)
	tx, _ := r.c.Begin()
	if out, err := r.c.Commit(tx); err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
}

func TestConcurrentTransactions(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		for _, p := range parts {
			n.behave[p] = behavior{vote: proto.VoteYes}
		}
	})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := r.c.Begin()
			if err != nil {
				t.Error(err)
				return
			}
			for _, p := range parts {
				r.c.Stage(tx, p, []byte("x"))
			}
			if out, err := r.c.Commit(tx); err != nil || out.Decision != proto.DecisionCommit {
				t.Errorf("Commit(%d) = %+v, %v", tx, out, err)
			}
		}()
	}
	wg.Wait()
}

// ---- lost and repeated messages ----

func TestDecisionResentUntilAcked(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		n.behave["p1"] = behavior{vote: proto.VoteYes}
		n.behave["p2"] = behavior{vote: proto.VoteYes}
		n.dropDec["p2"] = 3
	})
	tx := r.stageAll("p1", "p2")
	if out, _ := r.c.Commit(tx); out.Decision != proto.DecisionCommit {
		t.Fatalf("outcome %+v", out)
	}
	r.allDecide(tx, proto.DecisionCommit, "p1", "p2")
	r.waitEnd(tx)
}

func TestPrepareResentUntilVote(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{silent: true} })
	tx := r.stageAll("p1")
	done := make(chan proto.Outcome)
	go func() { out, _ := r.c.Commit(tx); done <- out }()
	eventually(t, "a resent Prepare", time.Second, func() bool { return len(r.net.prepared("p1")) >= 2 })
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{vote: proto.VoteYes} })
	if out := <-done; out.Decision != proto.DecisionCommit {
		t.Fatalf("outcome %+v; a resent Prepare should have collected the vote", out)
	}
}

func TestDuplicateVotesAndAcks(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		n.dup = true
		for _, p := range parts {
			n.behave[p] = behavior{vote: proto.VoteYes}
		}
	})
	tx := r.stageAll(parts...)
	if out, _ := r.c.Commit(tx); out.Decision != proto.DecisionCommit {
		t.Fatalf("outcome %+v", out)
	}
	r.waitEnd(tx)
	time.Sleep(5 * testCfg.ResendInterval)
	if n := r.count(RecDecision, tx); n != 1 {
		t.Fatalf("DECISION logged %d times, want 1", n)
	}
	if n := r.count(RecEnd, tx); n != 1 {
		t.Fatalf("END logged %d times, want 1", n)
	}
}

func TestVoteFromNonParticipantIgnored(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{silent: true} })
	tx := r.stageAll("p1")
	go r.net.toCoord(proto.Message{Type: proto.MsgVote, From: "p2", To: "coord", Tx: tx, Vote: proto.VoteYes})
	if out, _ := r.c.Commit(tx); out.Decision != proto.DecisionAbort {
		t.Fatalf("outcome %+v; p2 is not in tx and must not count", out)
	}
}

// ---- Query ----

func (r *rig) query(from proto.NodeID, tx proto.TxID) proto.Decision {
	r.t.Helper()
	r.net.set(func(n *fakeNet) { delete(n.decided[from], tx) })
	r.net.toCoord(proto.Message{Type: proto.MsgQuery, From: from, To: "coord", Tx: tx})
	var d proto.Decision
	eventually(r.t, "an answer to Query", time.Second, func() bool {
		var ok bool
		d, ok = r.net.decision(from, tx)
		return ok
	})
	return d
}

func TestQuery(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{vote: proto.VoteYes} })

	if d := r.query("p1", 42); d != proto.DecisionAbort {
		t.Fatalf("Query for unknown tx = %v, want presumed abort", d)
	}

	tx := r.stageAll("p1")
	r.c.Commit(tx)
	r.waitEnd(tx)
	if d := r.query("p1", tx); d != proto.DecisionCommit {
		t.Fatalf("Query after END = %v, want commit", d)
	}
}

func TestQueryWhilePreparingIsNotAnswered(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{silent: true} })
	tx := r.stageAll("p1")
	go r.c.Commit(tx)
	eventually(t, "Prepare", time.Second, func() bool { return len(r.net.prepared("p1")) > 0 })
	r.net.toCoord(proto.Message{Type: proto.MsgQuery, From: "p1", To: "coord", Tx: tx})
	time.Sleep(testCfg.PrepareTimeout / 2)
	if d, ok := r.net.decision("p1", tx); ok {
		t.Fatalf("coordinator answered %v before deciding", d)
	}
}

// ---- crashes and recovery ----

func TestCrashAfterDecisionLog(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		for _, p := range parts {
			n.behave[p] = behavior{vote: proto.VoteYes}
		}
	})
	r.hooks.Arm(crash.CoordAfterDecisionLog)
	tx := r.stageAll(parts...)
	if _, err := r.c.Commit(tx); !errors.Is(err, ErrStopped) {
		t.Fatalf("Commit = %v, want ErrStopped", err)
	}
	if p, dead := r.c.Dead(); !dead || p != crash.CoordAfterDecisionLog {
		t.Fatalf("Dead = %q, %v", p, dead)
	}
	for _, p := range parts {
		if _, ok := r.net.decision(p, tx); ok {
			t.Fatalf("%s got a decision before the crash", p)
		}
	}
	if _, err := r.c.Begin(); !errors.Is(err, ErrStopped) {
		t.Fatalf("Begin on dead coordinator = %v", err)
	}

	r.restart()
	r.allDecide(tx, proto.DecisionCommit, parts...)
	r.waitEnd(tx)
	if n := r.count(RecDecision, tx); n != 1 {
		t.Fatalf("DECISION logged %d times; recovery must reuse the logged one", n)
	}
}

func TestCrashBeforeDecisionLog(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		for _, p := range parts {
			n.behave[p] = behavior{vote: proto.VoteYes}
		}
	})
	r.hooks.Arm(crash.CoordBeforeDecisionLog)
	tx := r.stageAll(parts...)
	if _, err := r.c.Commit(tx); !errors.Is(err, ErrStopped) {
		t.Fatalf("Commit = %v, want ErrStopped", err)
	}
	r.restart()
	r.allDecide(tx, proto.DecisionAbort, parts...)
	r.waitEnd(tx)
}

func TestCrashAfterPartialDecisionSend(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) {
		for _, p := range parts {
			n.behave[p] = behavior{vote: proto.VoteYes, noAck: p == "p1"}
		}
	})
	r.hooks.ArmAfter(crash.CoordAfterPartialSend, 0)
	tx := r.stageAll(parts...)
	if _, err := r.c.Commit(tx); !errors.Is(err, ErrStopped) {
		t.Fatalf("Commit = %v, want ErrStopped", err)
	}
	if _, ok := r.net.decision("p1", tx); !ok {
		t.Fatalf("p1 should have the decision from before the crash")
	}
	if _, ok := r.net.decision("p2", tx); ok {
		t.Fatalf("p2 should not have the decision yet")
	}
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{vote: proto.VoteYes} })
	r.restart()
	r.allDecide(tx, proto.DecisionCommit, parts...)
	r.waitEnd(tx)
}

func TestRecoveryAfterEndIsQuiet(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{vote: proto.VoteYes} })
	tx := r.stageAll("p1")
	r.c.Commit(tx)
	r.waitEnd(tx)
	decs := func() (n int) { r.net.set(func(f *fakeNet) { n = f.decCount["p1"] }); return }
	before := decs()
	r.restart()
	time.Sleep(5 * testCfg.ResendInterval)
	after := decs()
	if after != before {
		t.Fatalf("restart resent a decision for a finished tx")
	}
}

func TestTxIDsResumeAfterRestart(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{vote: proto.VoteYes} })
	var last proto.TxID
	for i := 0; i < 3; i++ {
		last = r.stageAll("p1")
		r.c.Commit(last)
	}
	r.restart()
	tx, err := r.c.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if tx <= last {
		t.Fatalf("Begin after restart = %d, want > %d", tx, last)
	}
}

func TestStopUnblocksCommit(t *testing.T) {
	r := newRig(t)
	r.net.set(func(n *fakeNet) { n.behave["p1"] = behavior{silent: true} })
	tx := r.stageAll("p1")
	errc := make(chan error)
	go func() { _, err := r.c.Commit(tx); errc <- err }()
	eventually(t, "Prepare", time.Second, func() bool { return len(r.net.prepared("p1")) > 0 })
	r.c.Stop()
	if err := <-errc; !errors.Is(err, ErrStopped) {
		t.Fatalf("Commit after Stop = %v, want ErrStopped", err)
	}
	if _, dead := r.c.Dead(); dead {
		t.Fatalf("Stop is not a crash point")
	}
}

type failingLog struct{ memlog.Log }

func (*failingLog) Append([]byte) error { return errors.New("disk full") }

func TestLogFailureStopsCoordinator(t *testing.T) {
	net := newFakeNet(t)
	net.behave["p1"] = behavior{vote: proto.VoteYes}
	c, err := New(Options{ID: "coord", Participants: parts, Transport: net.endpoint(), Log: &failingLog{}, Config: testCfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	tx, _ := c.Begin()
	c.Stage(tx, "p1", []byte("x"))
	if _, err := c.Commit(tx); !errors.Is(err, ErrStopped) {
		t.Fatalf("Commit with failing log = %v, want ErrStopped", err)
	}
	if c.Err() == nil {
		t.Fatalf("Err() should report the log failure")
	}
	if len(net.prepared("p1")) != 0 {
		t.Fatalf("Prepare sent although BEGIN was not logged")
	}
}

// queueTransport is a Transport whose inbox can hold messages before the
// coordinator starts, like a restarted node's endpoint that queued messages
// while its log was being replayed.
type queueTransport struct {
	in   chan proto.Message
	mu   sync.Mutex
	sent []proto.Message
}

func newQueueTransport(queued ...proto.Message) *queueTransport {
	tr := &queueTransport{in: make(chan proto.Message, len(queued))}
	for _, m := range queued {
		tr.in <- m
	}
	return tr
}

func (t *queueTransport) Send(m proto.Message) {
	t.mu.Lock()
	t.sent = append(t.sent, m)
	t.mu.Unlock()
}
func (t *queueTransport) Recv() <-chan proto.Message { return t.in }
func (t *queueTransport) Close()                     {}

func (t *queueTransport) decisionsTo(p proto.NodeID) []proto.Decision {
	t.mu.Lock()
	defer t.mu.Unlock()
	var ds []proto.Decision
	for _, m := range t.sent {
		if m.Type == proto.MsgDecision && m.To == p {
			ds = append(ds, m.Decision)
		}
	}
	return ds
}

// A Query that is already waiting when the coordinator restarts must get the
// logged decision. If it were handled before recovery rebuilt the in-flight
// transactions, it would get presumed abort while recovery tells everyone
// else to commit. The loop picks between ready events at random, so this runs
// many restarts to make the bad order show up.
func TestQueryQueuedBeforeRecoveryGetsLoggedDecision(t *testing.T) {
	ps := []proto.NodeID{"p1", "p2"}
	for i := 0; i < 200; i++ {
		log := memlog.New()
		for _, r := range []Record{
			{Kind: RecBegin, Tx: 1, Participants: ps},
			{Kind: RecDecision, Tx: 1, Decision: proto.DecisionCommit},
		} {
			b, _ := json.Marshal(r)
			log.Append(b)
		}
		tr := newQueueTransport(proto.Message{Type: proto.MsgQuery, From: "p1", To: "coord", Tx: 1})
		c, err := New(Options{ID: "coord", Participants: ps, Transport: tr, Log: log, Config: testCfg})
		if err != nil {
			t.Fatal(err)
		}
		// One Decision from recovery and one answering the Query.
		eventually(t, "two Decisions to p1", time.Second, func() bool { return len(tr.decisionsTo("p1")) >= 2 })
		c.Stop()
		for _, d := range tr.decisionsTo("p1") {
			if d != proto.DecisionCommit {
				t.Fatalf("restart %d: p1 was sent %v for a logged commit (decisions %v)", i, d, tr.decisionsTo("p1"))
			}
		}
	}
}
