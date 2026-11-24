package harness

import (
	"testing"
	"time"

	"p3/crash"
	"p3/proto"
)

// Full-cluster crash tests for the participant side. Owner: Tiffany.
// part/after-vote-log and part/after-commit-apply have theirs from Sprint 1
// (TestPartCrashAfterVoteLog, TestNoDoubleBookAfterCommitApply). Here:
// part/before-vote-log, and the coordinator and a participant crashing
// together.

// checkNothingHeld fails if any participant still holds a unit of r.
func checkNothingHeld(t *testing.T, cl *Cluster, r proto.ResourceID) {
	t.Helper()
	for _, p := range cl.Parts {
		if h := cl.Book(p).Held(r); h != 0 {
			t.Errorf("%s still holds %d of %q", p, h, r)
		}
	}
}

// part/before-vote-log: p2's booking service has placed the hold, and p2
// crashes before logging its vote. Its log has nothing about the
// transaction, so it can't have voted yes, and the coordinator, waiting for
// that vote, times out and aborts. While p2 is down its hold stays: a seat
// nobody can book. Once p2 restarts, the coordinator's resent abort reaches
// it; p2 aborts a transaction it has no record of, which releases the hold.
func TestPartCrashBeforeVoteLog(t *testing.T) {
	withAndWithoutWAL(t, func(t *testing.T, o Options) {
		o.Capacity = map[proto.ResourceID]int{"seat": 1}
		cl := start(t, o)
		cl.Hooks("p2").Arm(crash.PartBeforeVoteLog)
		tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
		if err != nil || out.Decision != proto.DecisionAbort || out.Reason != "prepare timeout" {
			t.Fatalf("Commit = %+v, %v; want abort on prepare timeout (p2 crashed before voting)", out, err)
		}
		if pt, err := cl.WaitDead("p2", wait); err != nil || pt != crash.PartBeforeVoteLog {
			t.Fatalf("p2 crash = %q, %v", pt, err)
		}
		if h := cl.Book("p2").Held("seat"); h != 1 {
			t.Fatalf("p2 holds %d seats while it is down, want the 1 its Prepare placed", h)
		}
		if err := cl.Restart("p2"); err != nil {
			t.Fatal(err)
		}
		if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
			t.Fatalf("participants decided %v, want abort", d)
		}
		waitEnd(t, cl, tx)
		checkBooked(t, cl, cl.Parts, "seat", 0)
		checkNothingHeld(t, cl, "seat")
		// The only seat is free again: the next transaction commits.
		tx2, out, err := book(t, cl, onEach(cl.Parts, "seat"))
		if err != nil || out.Decision != proto.DecisionCommit {
			t.Fatalf("next Commit = %+v, %v; want commit (p2's hold should be gone)", out, err)
		}
		if d := waitOutcome(t, cl, tx2); d != proto.DecisionCommit {
			t.Fatalf("participants decided %v on the next transaction", d)
		}
		checkBooked(t, cl, cl.Parts, "seat", 1)
	})
}

// The coordinator and an in-doubt participant crash together, then both
// restart. Every participant voted yes. While the coordinator is down nobody
// may decide: not p1 and p3, which wait, and not p2, which restarts first,
// remembering only its vote, and asks a coordinator that isn't there. Once
// the coordinator restarts, every participant must reach the outcome its log
// implies: commit if it logged commit, abort (presumed) if it logged nothing.
//
// This doesn't set up the PR #9 ordering, a Query already waiting when the
// coordinator starts: simnet drops a message to a node that is down, so p2's
// Queries are dropped until the coordinator is back. That ordering is
// covered in coord, by TestQueryQueuedBeforeRecoveryGetsLoggedDecision.
func TestCoordAndPartCrashTogether(t *testing.T) {
	for _, c := range []struct {
		name   string
		pt     crash.Point
		want   proto.Decision
		booked int
	}{
		{"decision logged", crash.CoordAfterDecisionLog, proto.DecisionCommit, 1},
		{"no decision logged", crash.CoordBeforeDecisionLog, proto.DecisionAbort, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			withAndWithoutWAL(t, func(t *testing.T, o Options) {
				cl := start(t, o)
				tx := bookUntilCrash(t, cl, c.pt)
				if err := cl.Kill("p2"); err != nil { // in doubt: its memory goes, its log stays
					t.Fatal(err)
				}
				time.Sleep(3 * cl.Cfg.Tp)
				checkUndecided(t, cl, tx, []proto.NodeID{"p1", "p3"}, "with the coordinator down; they voted yes and must wait")
				if err := cl.Restart("p2"); err != nil {
					t.Fatal(err)
				}
				time.Sleep(3 * cl.Cfg.ResendInterval) // p2 asks a coordinator that isn't there
				checkUndecided(t, cl, tx, []proto.NodeID{"p2"}, "after restarting in doubt with the coordinator down")
				if err := cl.Restart(CoordID); err != nil {
					t.Fatal(err)
				}
				if d := waitOutcome(t, cl, tx); d != c.want {
					t.Fatalf("participants decided %v, want %v", d, c.want)
				}
				waitEnd(t, cl, tx)
				checkBooked(t, cl, cl.Parts, "seat", c.booked)
				checkNothingHeld(t, cl, "seat")
			})
		})
	}
}
