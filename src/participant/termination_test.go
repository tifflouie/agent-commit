package participant

import (
	"testing"
	"time"

	"p3/crash"
	"p3/memlog"
	"p3/mockbook"
	"p3/proto"
	"p3/simnet"
)

// Cooperative termination, one participant at a time: p1 is the real node,
// and the test plays the coordinator and the peers p2 and p3 by hand. The
// coordinator-down cases on a full cluster live in package harness.

// termConfig turns cooperative termination on. TermTimeout has to be longer
// than PrepareTimeout, or New refuses it.
var termConfig = proto.Config{
	PrepareTimeout: testConfig.PrepareTimeout,
	Tp:             testConfig.Tp,
	ResendInterval: testConfig.ResendInterval,
	TermTimeout:    2 * testConfig.PrepareTimeout,
}

var trio = []proto.NodeID{"p1", "p2", "p3"}

// termRig is a rig whose transactions also have the peers p2 and p3.
type termRig struct {
	*rig
	p2, p3 proto.Transport
}

func newTermRig(t *testing.T, capacity map[proto.ResourceID]int, cfg proto.Config) *termRig {
	r := &rig{t: t, net: simnet.NewTest(t, simnet.Faults{}), log: memlog.New(),
		book: mockbook.New(capacity), hooks: &crash.Hooks{}, cfg: cfg}
	r.handler = r.book
	r.coord = r.net.Endpoint("coord")
	tr := &termRig{rig: r, p2: r.net.Endpoint("p2"), p3: r.net.Endpoint("p3")}
	r.start()
	t.Cleanup(func() { r.p.Stop() })
	return tr
}

// prepare sends a Prepare that names all three participants.
func (r *termRig) prepare(tx proto.TxID, resources ...string) {
	m := proto.Message{Type: proto.MsgPrepare, To: "p1", Tx: tx, Participants: trio}
	for _, res := range resources {
		m.Ops = append(m.Ops, []byte(res))
	}
	r.coord.Send(m)
}

// vote prepares tx on p1 and waits for its yes vote, leaving p1 in doubt.
func (r *termRig) vote(tx proto.TxID, resources ...string) {
	r.t.Helper()
	r.prepare(tx, resources...)
	r.expectVote(tx, proto.VoteYes)
}

func (r *termRig) ask(from proto.Transport, tx proto.TxID) {
	from.Send(proto.Message{Type: proto.MsgPeerQuery, To: "p1", Tx: tx})
}

func (r *termRig) answer(from proto.Transport, tx proto.TxID, d proto.Decision) {
	from.Send(proto.Message{Type: proto.MsgPeerAnswer, To: "p1", Tx: tx, Decision: d})
}

// expectAt waits for a message of type typ about tx from p1 at endpoint ep.
func (r *termRig) expectAt(ep proto.Transport, typ proto.MsgType, tx proto.TxID) proto.Message {
	r.t.Helper()
	timeout := time.After(time.Second)
	for {
		select {
		case m := <-ep.Recv():
			if m.Type == typ && m.Tx == tx {
				return m
			}
		case <-timeout:
			r.t.Fatalf("no message of type %d for tx %d", typ, tx)
		}
	}
}

// expectNoneAt fails if a message of type typ about tx arrives at ep within d.
func (r *termRig) expectNoneAt(ep proto.Transport, typ proto.MsgType, tx proto.TxID, d time.Duration) {
	r.t.Helper()
	timeout := time.After(d)
	for {
		select {
		case m := <-ep.Recv():
			if m.Type == typ && m.Tx == tx {
				r.t.Fatalf("unexpected message of type %d for tx %d", typ, tx)
			}
		case <-timeout:
			return
		}
	}
}

// waitOutcome waits for p1 to reach outcome want for tx.
func (r *termRig) waitOutcome(tx proto.TxID, want proto.Decision) {
	r.t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		if got, ok := r.p.Outcome(tx); ok {
			if got != want {
				r.t.Fatalf("Outcome(%d) = %v, want %v", tx, got, want)
			}
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("tx %d never reached an outcome", tx)
		}
		time.Sleep(time.Millisecond)
	}
}

// drain throws away what is already waiting at ep, such as questions p1
// asked before it got its answer.
func drain(ep proto.Transport) {
	for {
		select {
		case <-ep.Recv():
		case <-time.After(10 * time.Millisecond):
			return
		}
	}
}

func (r *termRig) expectAnswer(ep proto.Transport, tx proto.TxID, want proto.Decision) {
	r.t.Helper()
	if got := r.expectAt(ep, proto.MsgPeerAnswer, tx).Decision; got != want {
		r.t.Fatalf("tx %d: peer answer = %v, want %v", tx, got, want)
	}
}

// ---- asking ----

// In doubt with the coordinator silent: p1 waits TermTimeout, then asks both
// peers and keeps asking. A commit answer is logged and applied like a
// decision, but isn't acked until the coordinator itself resends.
func TestInDoubtAsksPeersAndCommits(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	sent := time.Now()
	r.vote(1, "seat")

	r.expectAt(r.p2, proto.MsgPeerQuery, 1)
	waited := time.Since(sent)
	if waited < termConfig.TermTimeout || waited > 3*termConfig.TermTimeout {
		t.Fatalf("asked its peers after %v, want about TermTimeout (%v)", waited, termConfig.TermTimeout)
	}
	r.expectAt(r.p3, proto.MsgPeerQuery, 1)
	r.expectAt(r.p2, proto.MsgPeerQuery, 1) // nobody answered, so it asks again
	if _, ok := r.p.Outcome(1); ok {
		t.Fatal("decided while every peer was silent")
	}

	r.answer(r.p2, 1, proto.DecisionCommit)
	r.waitOutcome(1, proto.DecisionCommit)
	r.expectNone(proto.MsgAck, 1) // a peer's answer is not acked to anyone
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d, want 1", got)
	}
	r.checkRecords("PREPARED 1", "DECISION 1", "DONE 1")
	drain(r.p3)
	r.expectNoneAt(r.p3, proto.MsgPeerQuery, 1, 3*termConfig.ResendInterval) // no more questions

	r.decide(1, proto.DecisionCommit) // the coordinator is back and resends
	r.expect(proto.MsgAck, 1)
	r.answer(r.p3, 1, proto.DecisionCommit) // a late second answer changes nothing
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d after repeats, want 1", got)
	}
	r.checkRecords("PREPARED 1", "DECISION 1", "DONE 1")
}

// An abort answer releases the hold and the lock.
func TestPeerAbortAnswerAborts(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	r.vote(1, "seat")
	r.expectAt(r.p3, proto.MsgPeerQuery, 1)
	r.answer(r.p3, 1, proto.DecisionAbort)
	r.waitOutcome(1, proto.DecisionAbort)
	r.prepare(2, "seat")
	r.expectVote(2, proto.VoteYes) // hold and lock both released
	if got := r.book.Bookings("seat"); got != 0 {
		t.Fatalf("Bookings = %d after abort, want 0", got)
	}
}

// TermTimeout = 0 turns cooperative termination off: p1 never asks, however
// long it waits. Metric 7's "without" runs depend on this.
func TestZeroTermTimeoutNeverAsks(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, testConfig)
	r.vote(1, "seat")
	r.expectNoneAt(r.p2, proto.MsgPeerQuery, 1, 2*termConfig.TermTimeout)
	if _, ok := r.p.Outcome(1); ok {
		t.Fatal("decided without a decision")
	}
}

// The decision arrives before TermTimeout: p1 never bothers its peers.
func TestDecisionBeforeTermTimeoutAsksNobody(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	r.vote(1, "seat")
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	r.expectNoneAt(r.p2, proto.MsgPeerQuery, 1, 2*termConfig.TermTimeout)
}

// The participant list is in the PREPARED record, so a node that restarts in
// doubt still knows whom to ask. It asks the coordinator as before, and its
// peers once it has been back for TermTimeout.
func TestRestartedInDoubtStillAsksPeers(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	r.hooks.Arm(crash.PartAfterVoteLog)
	r.prepare(1, "seat")
	r.waitDead(crash.PartAfterVoteLog)

	back := time.Now()
	r.restart()
	r.expect(proto.MsgQuery, 1)
	r.expectAt(r.p2, proto.MsgPeerQuery, 1)
	// The wait starts over at the restart. Asking sooner could reach a peer
	// whose Prepare is still in flight, the case New's TermTimeout rule is
	// there to prevent.
	if waited := time.Since(back); waited < termConfig.TermTimeout {
		t.Fatalf("asked its peers %v after restarting, want at least TermTimeout (%v)", waited, termConfig.TermTimeout)
	}
	r.expectAt(r.p3, proto.MsgPeerQuery, 1)
	r.answer(r.p3, 1, proto.DecisionCommit)
	r.waitOutcome(1, proto.DecisionCommit)
	drain(r.coord)
	r.expectNone(proto.MsgQuery, 1) // resolved: no more questions for anyone
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d, want 1", got)
	}
}

// An answer nobody is waiting for is dropped: for a transaction p1 never saw
// (it must not commit something it never prepared), and for one it already
// decided the other way.
func TestUnexpectedPeerAnswerIsIgnored(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1, "room": 0}, termConfig)
	r.answer(r.p2, 7, proto.DecisionCommit)
	r.prepare(1, "room")
	r.expectVote(1, proto.VoteNo)
	r.answer(r.p2, 1, proto.DecisionCommit)
	r.prepare(2, "seat")
	r.expectVote(2, proto.VoteYes) // the answers above were handled by now

	if d, ok := r.p.Outcome(7); ok {
		t.Fatalf("Outcome(7) = %v for a transaction it never prepared", d)
	}
	r.checkOutcome(1, proto.DecisionAbort)
	r.checkRecords("PREPARED 1", "PREPARED 2")
}

// ---- answering ----

// A peer that knows the outcome says so, and a repeated query gets the same
// answer without anything new in the log.
func TestAnswersPeerQueryWithItsDecision(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 2, "room": 0}, termConfig)
	r.vote(1, "seat")
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	r.vote(2, "seat")
	r.decide(2, proto.DecisionAbort)
	r.expect(proto.MsgAck, 2)
	r.prepare(3, "room") // sold out
	r.expectVote(3, proto.VoteNo)
	logged := r.records()

	for _, ep := range []proto.Transport{r.p2, r.p3, r.p2} {
		r.ask(ep, 1)
		r.expectAnswer(ep, 1, proto.DecisionCommit)
		r.ask(ep, 2)
		r.expectAnswer(ep, 2, proto.DecisionAbort)
		r.ask(ep, 3)
		r.expectAnswer(ep, 3, proto.DecisionAbort) // its own no vote decided it
	}
	r.checkRecords(logged...)

	r.restart() // the answers come from the log, not from memory
	r.ask(r.p3, 1)
	r.expectAnswer(r.p3, 1, proto.DecisionCommit)
	r.ask(r.p3, 3)
	r.expectAnswer(r.p3, 3, proto.DecisionAbort)
}

// A peer that voted yes and is waiting too says nothing: guessing either way
// could contradict the coordinator.
func TestInDoubtPeerStaysSilent(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	r.vote(1, "seat")
	r.ask(r.p2, 1)
	r.expectNoneAt(r.p2, proto.MsgPeerAnswer, 1, 50*time.Millisecond)
	if _, ok := r.p.Outcome(1); ok {
		t.Fatal("decided because a peer asked")
	}
	r.checkRecords("PREPARED 1")
}

// A peer that never got the Prepare aborts on its own: it logs the abort,
// answers abort, and refuses the Prepare when it finally arrives. A hold left
// behind by a crash before the vote was logged is released too.
func TestNeverPreparedPeerAbortsOnItsOwn(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	r.book.Prepare(7, [][]byte{[]byte("seat")}) // hold left behind by a crash
	r.ask(r.p2, 7)
	r.expectAnswer(r.p2, 7, proto.DecisionAbort)
	r.checkOutcome(7, proto.DecisionAbort)
	r.checkRecords("DECISION 7", "DONE 7")
	r.expectNone(proto.MsgAck, 7) // the coordinator never sent this decision

	r.ask(r.p3, 7) // a second asker gets the same answer; nothing more is logged
	r.expectAnswer(r.p3, 7, proto.DecisionAbort)
	r.prepare(7, "seat") // the Prepare, delayed in the network
	r.expectVote(7, proto.VoteNo)
	r.checkRecords("DECISION 7", "DONE 7")
	r.prepare(8, "seat")
	r.expectVote(8, proto.VoteYes) // the seat is free again
}

// Crash point part/after-peer-abort-log: killed after logging its own abort
// for a peer's query, before answering. After restart it finishes the abort,
// still answers abort, and still refuses the late Prepare.
func TestCrashAfterPeerAbortLog(t *testing.T) {
	r := newTermRig(t, map[proto.ResourceID]int{"seat": 1}, termConfig)
	r.book.Prepare(7, [][]byte{[]byte("seat")}) // hold left behind by an earlier crash
	r.hooks.Arm(crash.PartAfterPeerAbortLog)
	r.ask(r.p2, 7)
	r.waitDead(crash.PartAfterPeerAbortLog)
	r.expectNoneAt(r.p2, proto.MsgPeerAnswer, 7, 50*time.Millisecond)
	r.checkRecords("DECISION 7")

	r.restart()
	r.ask(r.p2, 7) // the asker never stopped asking
	r.expectAnswer(r.p2, 7, proto.DecisionAbort)
	r.checkOutcome(7, proto.DecisionAbort)
	r.checkRecords("DECISION 7", "DONE 7")
	r.prepare(7, "seat")
	r.expectVote(7, proto.VoteNo)
	r.prepare(8, "seat")
	r.expectVote(8, proto.VoteYes) // recovery released the hold
}
