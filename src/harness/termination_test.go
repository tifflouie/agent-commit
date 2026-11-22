package harness

import (
	"testing"
	"time"

	"p3/crash"
	"p3/proto"
)

// Cooperative termination (property 8) on a full cluster: the coordinator
// crashes and stays down, and every prepared participant still learns the
// outcome whenever one of its peers knows it. The four cases are the ones in
// the Sprint 2 plan; each also restarts the coordinator at the end to check
// that what the participants worked out among themselves is what the
// coordinator's log says.

// termConfig is DefaultConfig with cooperative termination on. TermTimeout
// has to be longer than PrepareTimeout (participant.New refuses anything
// else), so a participant asks its peers only once a live coordinator would
// already have decided.
func termConfig() proto.Config {
	cfg := DefaultConfig
	cfg.TermTimeout = 2 * cfg.PrepareTimeout
	return cfg
}

// checkCoordDown fails if the coordinator came back while the participants
// were sorting things out without it.
func checkCoordDown(t *testing.T, cl *Cluster) {
	t.Helper()
	if cl.Up(CoordID) {
		t.Fatal("the coordinator is up; this outcome was supposed to come from a peer")
	}
}

// restartCoord brings the coordinator back and waits until it has heard an
// ack from everyone, then checks nobody changed their mind.
func restartCoord(t *testing.T, cl *Cluster, tx proto.TxID, want proto.Decision) {
	t.Helper()
	if err := cl.Restart(CoordID); err != nil {
		t.Fatal(err)
	}
	waitEnd(t, cl, tx)
	if d := waitOutcome(t, cl, tx); d != want {
		t.Fatalf("after the coordinator restarted participants decided %v, want %v", d, want)
	}
}

// Case 1, the decision reached some participants: the coordinator logs commit,
// sends it to p1, and crashes. p2 and p3 learn commit from p1.
func TestTerminationDecisionReachedOne(t *testing.T) {
	cl := start(t, Options{Capacity: capacity, Config: termConfig()})
	tx := bookUntilCrash(t, cl, crash.CoordAfterPartialSend)

	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v, want the commit p1 received", d)
	}
	checkCoordDown(t, cl)
	checkBooked(t, cl, cl.Parts, "seat", 1)

	// The coordinator resends its logged commit to everyone. It is a repeat
	// for all three: each acks, and nobody books again.
	restartCoord(t, cl, tx, proto.DecisionCommit)
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// Case 2, a participant never got Prepare: p3's Prepare is lost, so the
// coordinator times out and crashes before logging its abort. p1 and p2 voted
// yes and can't decide; p3 never voted, so when they ask, it aborts on its own
// and tells them.
func TestTerminationPeerNeverPrepared(t *testing.T) {
	cl := start(t, Options{Capacity: capacity, Config: termConfig()})
	heal := cl.Net.DropIf(func(m proto.Message) bool {
		return m.Type == proto.MsgPrepare && m.To == "p3"
	})
	tx := bookUntilCrash(t, cl, crash.CoordBeforeDecisionLog)

	if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
		t.Fatalf("participants decided %v, want abort (p3 never voted)", d)
	}
	checkCoordDown(t, cl)
	checkBooked(t, cl, cl.Parts, "seat", 0)

	// The restarted coordinator finds no logged decision and aborts too.
	heal()
	restartCoord(t, cl, tx, proto.DecisionAbort)

	// Nobody is left holding a lock for the aborted transaction.
	tx2, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("next Commit = %+v, %v; want commit", out, err)
	}
	if d := waitOutcome(t, cl, tx2); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v on the next transaction", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// Case 3, everyone is in doubt: all three voted yes and the coordinator
// crashes before logging a decision. Nobody knows the outcome, so nobody may
// decide, however long they ask each other. After the coordinator restarts,
// all abort (presumed abort).
func TestTerminationEveryoneInDoubt(t *testing.T) {
	cl := start(t, Options{Capacity: capacity, Config: termConfig()})
	tx := bookUntilCrash(t, cl, crash.CoordBeforeDecisionLog)

	time.Sleep(3 * cl.Cfg.TermTimeout)
	checkUndecided(t, cl, tx, cl.Parts, "with every peer in doubt; only the coordinator knows")

	restartCoord(t, cl, tx, proto.DecisionAbort)
	checkBooked(t, cl, cl.Parts, "seat", 0)
}

// Case 4, turned off: case 1 with TermTimeout = 0. p2 and p3 don't ask p1, so
// they block until the coordinator restarts. This is the "without" side of
// metric 7.
func TestTerminationOffBlocksUntilRestart(t *testing.T) {
	cl := start(t, Options{Capacity: capacity}) // DefaultConfig: TermTimeout 0
	tx := bookUntilCrash(t, cl, crash.CoordAfterPartialSend)
	if d, err := cl.WaitOutcome(tx, []proto.NodeID{"p1"}, wait); err != nil || d != proto.DecisionCommit {
		t.Fatalf("p1 decided %v, %v; want the commit sent before the crash", d, err)
	}

	time.Sleep(3 * termConfig().TermTimeout)
	checkUndecided(t, cl, tx, []proto.NodeID{"p2", "p3"}, "with cooperative termination off and the coordinator down")

	restartCoord(t, cl, tx, proto.DecisionCommit)
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// Case 1 again, but p2 also crashes and restarts while the coordinator is
// down. Its memory is gone; the participant list in its PREPARED record is
// what tells it to ask p1. Logs are wal files, so the list is read from disk.
//
// On disk PrepareTimeout is the longer one from diskConfig, and TermTimeout
// has to be longer still, so this test waits over a second for p2 and p3 to
// start asking.
func TestTerminationAfterParticipantRestart(t *testing.T) {
	cfg := diskConfig()
	cfg.TermTimeout = cfg.PrepareTimeout + 2*DefaultConfig.PrepareTimeout
	cl := start(t, Options{Capacity: capacity, Config: cfg, Dir: t.TempDir()})
	tx := bookUntilCrash(t, cl, crash.CoordAfterPartialSend)
	if err := cl.Restart("p2"); err != nil {
		t.Fatal(err)
	}

	d, err := cl.WaitOutcome(tx, cl.Parts, 3*cfg.TermTimeout)
	if err != nil {
		t.Fatal(err)
	}
	if d != proto.DecisionCommit {
		t.Fatalf("participants decided %v, want the commit p1 received", d)
	}
	checkCoordDown(t, cl)
	restartCoord(t, cl, tx, proto.DecisionCommit)
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// The coordinator is alive but p2 can't hear it: every Decision to p2 is lost.
// Without cooperative termination p2 waits for the link to heal
// (TestInDoubtParticipantWaitsForDecision); with it, p2 learns commit from its
// peers. When the link heals, the coordinator's resend is a repeat and p2's
// ack lets it log END.
func TestTerminationCoordinatorUnreachable(t *testing.T) {
	cl := start(t, Options{Capacity: capacity, Config: termConfig()})
	heal := cl.Net.DropIf(func(m proto.Message) bool {
		return m.Type == proto.MsgDecision && m.To == "p2"
	})
	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v, want commit", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)

	heal()
	waitEnd(t, cl, tx)
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// Crash point part/after-peer-abort-log. p3's Prepare is held up in the
// network, so the coordinator times out and crashes before logging its abort.
// p1 and p2 ask p3, which has never heard of the transaction: it logs its own
// abort and crashes before answering. After a restart p3 still answers abort,
// and when its Prepare finally arrives, with the coordinator long gone, it
// votes no instead of preparing a transaction it already aborted.
func TestCrashAfterPeerAbortLog(t *testing.T) {
	cl := start(t, Options{Capacity: capacity, Config: termConfig()})
	heal := cl.Net.DropIf(func(m proto.Message) bool {
		return m.Type == proto.MsgPrepare && m.To == "p3"
	})
	cl.Hooks("p3").Arm(crash.PartAfterPeerAbortLog)
	tx := bookUntilCrash(t, cl, crash.CoordBeforeDecisionLog)

	if pt, err := cl.WaitDead("p3", wait); err != nil || pt != crash.PartAfterPeerAbortLog {
		t.Fatalf("p3 crash = %q, %v; want %q", pt, err, crash.PartAfterPeerAbortLog)
	}
	checkUndecided(t, cl, tx, cl.Parts, "before p3 answered anyone")

	if err := cl.Restart("p3"); err != nil {
		t.Fatal(err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
		t.Fatalf("participants decided %v, want p3's abort", d)
	}
	checkCoordDown(t, cl)

	// The delayed Prepare arrives. The coordinator is down, so the test
	// stands in for the network and delivers it from the coordinator's
	// address.
	heal()
	late := cl.Net.Endpoint(CoordID)
	late.Send(proto.Message{
		Type: proto.MsgPrepare, To: "p3", Tx: tx,
		Ops: [][]byte{[]byte("seat")}, Participants: cl.Parts,
	})
	timeout := time.After(wait)
	for voted := false; !voted; {
		select {
		case m := <-late.Recv():
			if m.Type != proto.MsgVote || m.Tx != tx {
				continue
			}
			if m.From != "p3" || m.Vote != proto.VoteNo {
				t.Fatalf("late Prepare got vote %v from %s, want no from p3", m.Vote, m.From)
			}
			voted = true
		case <-timeout:
			t.Fatal("p3 never answered the late Prepare")
		}
	}

	// The restarted coordinator finds no logged decision and aborts too.
	restartCoord(t, cl, tx, proto.DecisionAbort)
	checkBooked(t, cl, cl.Parts, "seat", 0)
}
