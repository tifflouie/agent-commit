package participant

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"p3/crash"
	"p3/memlog"
	"p3/mockbook"
	"p3/proto"
	"p3/simnet"
)

var testConfig = proto.Config{
	PrepareTimeout: 100 * time.Millisecond,
	Tp:             100 * time.Millisecond,
	ResendInterval: 20 * time.Millisecond,
}

// rig runs one participant "p1" against a fake coordinator "coord" that the
// test drives by hand. The log, booking service, and hooks outlive restarts.
type rig struct {
	t       *testing.T
	net     *simnet.Network
	coord   proto.Transport
	log     *memlog.Log
	book    *mockbook.Service
	handler proto.Handler
	hooks   *crash.Hooks
	p       *Participant
}

func newRig(t *testing.T, capacity map[proto.ResourceID]int) *rig {
	r := &rig{
		t:     t,
		net:   simnet.NewTest(t, simnet.Faults{}),
		log:   memlog.New(),
		book:  mockbook.New(capacity),
		hooks: &crash.Hooks{},
	}
	r.handler = r.book
	r.coord = r.net.Endpoint("coord")
	r.start()
	t.Cleanup(func() { r.p.Stop() })
	return r
}

func (r *rig) start() {
	r.t.Helper()
	p, err := New(Options{
		ID:          "p1",
		Coordinator: "coord",
		Transport:   r.net.Endpoint("p1"),
		Log:         r.log,
		Handler:     r.handler,
		Config:      testConfig,
		Hooks:       r.hooks,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	r.p = p
}

// restart is the harness's Kill + Restart: stop the node, then build a new
// one from the same log and Handler.
func (r *rig) restart() {
	r.t.Helper()
	r.p.Stop()
	r.start()
}

func (r *rig) prepare(tx proto.TxID, resources ...string) {
	m := proto.Message{Type: proto.MsgPrepare, To: "p1", Tx: tx}
	for _, res := range resources {
		m.Ops = append(m.Ops, []byte(res))
	}
	r.coord.Send(m)
}

func (r *rig) decide(tx proto.TxID, d proto.Decision) {
	r.coord.Send(proto.Message{Type: proto.MsgDecision, To: "p1", Tx: tx, Decision: d})
}

// expect waits for a message of type typ about tx from p1, skipping others
// (such as repeated Queries).
func (r *rig) expect(typ proto.MsgType, tx proto.TxID) proto.Message {
	r.t.Helper()
	timeout := time.After(time.Second)
	for {
		select {
		case m := <-r.coord.Recv():
			if m.Type == typ && m.Tx == tx {
				return m
			}
		case <-timeout:
			r.t.Fatalf("no message of type %d for tx %d", typ, tx)
		}
	}
}

func (r *rig) expectVote(tx proto.TxID, want proto.Vote) {
	r.t.Helper()
	if got := r.expect(proto.MsgVote, tx).Vote; got != want {
		r.t.Fatalf("tx %d: vote = %v, want %v", tx, got, want)
	}
}

// expectNone fails if a message of type typ about tx arrives within 50ms.
func (r *rig) expectNone(typ proto.MsgType, tx proto.TxID) {
	r.t.Helper()
	timeout := time.After(50 * time.Millisecond)
	for {
		select {
		case m := <-r.coord.Recv():
			if m.Type == typ && m.Tx == tx {
				r.t.Fatalf("unexpected message of type %d for tx %d", typ, tx)
			}
		case <-timeout:
			return
		}
	}
}

func (r *rig) waitDead(want crash.Point) {
	r.t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		if pt, ok := r.p.Dead(); ok {
			if pt != want {
				r.t.Fatalf("died at %q, want %q", pt, want)
			}
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("node never died at %q", want)
		}
		time.Sleep(time.Millisecond)
	}
}

func (r *rig) checkOutcome(tx proto.TxID, want proto.Decision) {
	r.t.Helper()
	if got, ok := r.p.Outcome(tx); !ok || got != want {
		r.t.Fatalf("Outcome(%d) = %v, %v; want %v", tx, got, ok, want)
	}
}

// records returns the log as "KIND tx" strings.
func (r *rig) records() []string {
	var out []string
	r.log.Replay(func(b []byte) error {
		var rec Record
		if err := json.Unmarshal(b, &rec); err != nil {
			r.t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%s %d", rec.Kind, rec.Tx))
		return nil
	})
	return out
}

func (r *rig) checkRecords(want ...string) {
	r.t.Helper()
	if got := r.records(); !reflect.DeepEqual(got, want) {
		r.t.Fatalf("log = %q, want %q", got, want)
	}
}

func TestCommit(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteYes)
	if r.book.Bookings("seat") != 0 {
		t.Fatal("booked before the decision")
	}
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	r.checkOutcome(1, proto.DecisionCommit)
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d, want 1", got)
	}
	r.checkRecords("PREPARED 1", "DECISION 1", "DONE 1")
}

func TestNoVoteAborts(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 0})
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteNo)
	r.checkOutcome(1, proto.DecisionAbort) // decided by the no vote itself
	r.decide(1, proto.DecisionAbort)
	r.expect(proto.MsgAck, 1)
	r.checkRecords("PREPARED 1")
}

func TestUnknownResourceVotesNo(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.prepare(1, "spaceship")
	r.expectVote(1, proto.VoteNo)
}

func TestRepeatsGetTheSameAnswer(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.prepare(1, "seat")
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteYes)
	r.expectVote(1, proto.VoteYes)
	r.decide(1, proto.DecisionCommit)
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	r.expect(proto.MsgAck, 1)
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d after repeats, want 1", got)
	}
	r.checkRecords("PREPARED 1", "DECISION 1", "DONE 1")
}

// An abort for a tx the participant never logged (its Prepare was lost, or
// it crashed before logging the vote) is acked and releases any hold.
func TestAbortForUnknownTxReleasesHold(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.book.Prepare(7, [][]byte{[]byte("seat")}) // hold left behind by a crash
	r.decide(7, proto.DecisionAbort)
	r.expect(proto.MsgAck, 7)
	r.checkOutcome(7, proto.DecisionAbort)
	r.prepare(8, "seat")
	r.expectVote(8, proto.VoteYes) // the seat is free again
}

func TestCommitForUnknownTxIsNotAcked(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.decide(7, proto.DecisionCommit)
	r.expectNone(proto.MsgAck, 7)
}

type slowHandler struct {
	proto.Handler
	delay time.Duration
}

func (h slowHandler) Prepare(tx proto.TxID, ops [][]byte) proto.Vote {
	time.Sleep(h.delay)
	return h.Handler.Prepare(tx, ops)
}

// Tp: if the yes vote can't go out within Tp of the Prepare, the participant
// votes no and aborts on its own, releasing the hold.
func TestSlowPrepareAbortsAfterTp(t *testing.T) {
	r := &rig{t: t, net: simnet.NewTest(t, simnet.Faults{}), log: memlog.New(),
		book: mockbook.New(map[proto.ResourceID]int{"seat": 1}), hooks: &crash.Hooks{}}
	r.handler = slowHandler{r.book, 2 * testConfig.Tp}
	r.coord = r.net.Endpoint("coord")
	r.start()
	t.Cleanup(r.p.Stop)

	sent := time.Now()
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteNo)
	if waited := time.Since(sent); waited > 3*testConfig.Tp {
		t.Fatalf("aborted after %v, want within 3×Tp", waited)
	}
	r.checkOutcome(1, proto.DecisionAbort)
	if v := r.book.Prepare(99, [][]byte{[]byte("seat")}); v != proto.VoteYes {
		t.Fatal("the late hold was not released")
	}
}

// No-wait locking: while tx 1 holds the seat's lock, tx 2 votes no even
// though a second unit is free.
func TestLockConflictVotesNo(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 2})
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteYes)
	r.prepare(2, "seat")
	r.expectVote(2, proto.VoteNo)
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	r.prepare(3, "seat")
	r.expectVote(3, proto.VoteYes) // lock released after the decision
}

// Durability: killed after logging a yes vote but before sending it. After
// restart it is still prepared, holds its locks, asks the coordinator, and
// finishes with the coordinator's decision.
func TestCrashAfterVoteLogStaysPrepared(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 2})
	r.hooks.Arm(crash.PartAfterVoteLog)
	r.prepare(1, "seat")
	r.waitDead(crash.PartAfterVoteLog)
	r.expectNone(proto.MsgVote, 1)

	r.restart()
	r.expect(proto.MsgQuery, 1) // recovery asks what happened
	r.prepare(2, "seat")
	r.expectVote(2, proto.VoteNo) // tx 1's lock was re-taken before any message
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)
	r.checkOutcome(1, proto.DecisionCommit)
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d, want 1", got)
	}
}

// Durability (TA 1's double-booking case): killed after Commit is applied
// but before DONE is logged. After restart it books exactly once.
func TestCrashAfterCommitApplyBooksOnce(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.hooks.Arm(crash.PartAfterCommitApply)
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteYes)
	r.decide(1, proto.DecisionCommit)
	r.waitDead(crash.PartAfterCommitApply)
	r.expectNone(proto.MsgAck, 1)
	r.checkRecords("PREPARED 1", "DECISION 1")

	r.restart()
	r.expect(proto.MsgAck, 1) // recovery finishes the commit and acks
	r.checkOutcome(1, proto.DecisionCommit)
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d after restart, want exactly 1", got)
	}
	r.checkRecords("PREPARED 1", "DECISION 1", "DONE 1")
}

func TestCrashBeforeVoteLogThenAbort(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.hooks.Arm(crash.PartBeforeVoteLog)
	r.prepare(1, "seat")
	r.waitDead(crash.PartBeforeVoteLog)
	r.restart()
	r.decide(1, proto.DecisionAbort) // the coordinator timed out
	r.expect(proto.MsgAck, 1)
	r.prepare(2, "seat")
	r.expectVote(2, proto.VoteYes) // the hold Prepare placed before the crash was released
}

func TestOutcomesSurviveRestart(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.prepare(1, "seat")
	r.expectVote(1, proto.VoteYes)
	r.decide(1, proto.DecisionCommit)
	r.expect(proto.MsgAck, 1)

	r.restart()
	r.checkOutcome(1, proto.DecisionCommit)
	r.decide(1, proto.DecisionCommit) // a late resend
	r.expect(proto.MsgAck, 1)
	r.expectNone(proto.MsgQuery, 1) // nothing in doubt
	if got := r.book.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d, want 1", got)
	}
}

func TestStop(t *testing.T) {
	r := newRig(t, map[proto.ResourceID]int{"seat": 1})
	r.p.Stop()
	r.p.Stop() // twice is fine
	if _, dead := r.p.Dead(); dead {
		t.Fatal("Stop is not a crash")
	}
	r.prepare(1, "seat")
	r.expectNone(proto.MsgVote, 1)
}
