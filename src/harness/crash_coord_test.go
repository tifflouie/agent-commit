package harness

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"p3/coord"
	"p3/crash"
	"p3/mockbook"
	"p3/proto"
)

// Full-cluster crash tests for the coordinator's crash points. The third
// point, coord/after-decision-log, is TestCoordCrashAfterDecisionLog in
// harness_test.go. Cooperative termination is off here (DefaultConfig), so
// what these check is recovery alone: after the restart, every participant
// reaches the outcome the coordinator's log implies.

// bookUntilCrash books "seat" on every participant with the coordinator armed
// to crash at pt. It returns the transaction once the coordinator is down.
func bookUntilCrash(t *testing.T, cl *Cluster, pt crash.Point) proto.TxID {
	t.Helper()
	cl.Hooks(CoordID).Arm(pt)
	tx, _, err := book(t, cl, onEach(cl.Parts, "seat"))
	if !errors.Is(err, coord.ErrStopped) {
		t.Fatalf("Commit = %v, want ErrStopped", err)
	}
	if got, err := cl.WaitDead(CoordID, wait); err != nil || got != pt {
		t.Fatalf("coordinator crash = %q, %v; want %q", got, err, pt)
	}
	return tx
}

// checkUndecided fails if any participant in ps has an outcome for tx.
func checkUndecided(t *testing.T, cl *Cluster, tx proto.TxID, ps []proto.NodeID, when string) {
	t.Helper()
	for _, p := range ps {
		if d, ok := cl.Part(p).Outcome(tx); ok {
			t.Fatalf("%s decided %v %s", p, d, when)
		}
	}
}

// waitEnd waits for the coordinator to log END for tx: every participant has
// acked, so nothing about tx is still being resent.
func waitEnd(t *testing.T, cl *Cluster, tx proto.TxID) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		ended := false
		err := cl.Log(CoordID).Replay(func(b []byte) error {
			var rec coord.Record
			if err := json.Unmarshal(b, &rec); err != nil {
				return err
			}
			if rec.Kind == coord.RecEnd && rec.Tx == tx {
				ended = true
			}
			return nil
		})
		if err != nil {
			t.Fatalf("reading the coordinator's log: %v", err)
		}
		if ended {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("coordinator never logged END for tx %d", tx)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// withAndWithoutWAL runs f with in-memory logs and again with wal files, so
// recovery is also checked reading from disk.
func withAndWithoutWAL(t *testing.T, f func(t *testing.T, o Options)) {
	for _, onDisk := range []bool{false, true} {
		t.Run(fmt.Sprintf("wal=%v", onDisk), func(t *testing.T) {
			o := Options{Capacity: capacity}
			if onDisk {
				o.Dir, o.Config = t.TempDir(), diskConfig()
			}
			f(t, o)
		})
	}
}

// coord/before-decision-log: every participant voted yes, and the coordinator
// crashes before logging a decision. Its log has only BEGIN, so the restarted
// coordinator aborts (the votes were lost with its memory) and every
// participant, in doubt until then, aborts and releases its seat.
func TestCoordCrashBeforeDecisionLog(t *testing.T) {
	withAndWithoutWAL(t, func(t *testing.T, o Options) {
		cl := start(t, o)
		tx := bookUntilCrash(t, cl, crash.CoordBeforeDecisionLog)
		time.Sleep(3 * cl.Cfg.Tp)
		checkUndecided(t, cl, tx, cl.Parts, "while the coordinator was down; it voted yes and must wait")

		if err := cl.Restart(CoordID); err != nil {
			t.Fatal(err)
		}
		if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
			t.Fatalf("after restart participants decided %v, want abort (no decision was logged)", d)
		}
		waitEnd(t, cl, tx)
		checkBooked(t, cl, cl.Parts, "seat", 0)
		// Bookings can't show a seat still on hold, and with 5 in stock the
		// next transaction wouldn't notice one either.
		for _, p := range cl.Parts {
			if h := cl.Book(p).Held("seat"); h != 0 {
				t.Errorf("%s still holds %d seat(s) after the abort", p, h)
			}
		}

		// The aborted transaction left no lock behind: the next one commits.
		tx2, out, err := book(t, cl, onEach(cl.Parts, "seat"))
		if err != nil || out.Decision != proto.DecisionCommit {
			t.Fatalf("next Commit = %+v, %v; want commit", out, err)
		}
		if d := waitOutcome(t, cl, tx2); d != proto.DecisionCommit {
			t.Fatalf("participants decided %v on the next transaction", d)
		}
		checkBooked(t, cl, cl.Parts, "seat", 1)
	})
}

// coord/after-partial-decision-send: the coordinator logs commit, sends it to
// p1 only, and crashes. p1 commits; p2 and p3 are in doubt until the restarted
// coordinator resends the logged decision. Nobody books twice, p1 included,
// which gets the decision a second time.
func TestCoordCrashAfterPartialDecisionSend(t *testing.T) {
	withAndWithoutWAL(t, func(t *testing.T, o Options) {
		// Count how often each participant applies an outcome. mockbook's
		// Commit does nothing the second time, so bookings alone can't show
		// p1 applying its commit twice.
		counters := make(map[proto.NodeID]*counting)
		o.Handlers = make(map[proto.NodeID]proto.Handler)
		for _, p := range []proto.NodeID{"p1", "p2", "p3"} {
			counters[p] = newCounting(mockbook.New(o.Capacity))
			o.Handlers[p] = counters[p]
		}
		cl := start(t, o)
		tx := bookUntilCrash(t, cl, crash.CoordAfterPartialSend)
		if d, err := cl.WaitOutcome(tx, []proto.NodeID{"p1"}, wait); err != nil || d != proto.DecisionCommit {
			t.Fatalf("p1 decided %v, %v; want the commit sent before the crash", d, err)
		}
		time.Sleep(3 * cl.Cfg.Tp)
		checkUndecided(t, cl, tx, []proto.NodeID{"p2", "p3"}, "while the coordinator was down; it voted yes and must wait")

		if err := cl.Restart(CoordID); err != nil {
			t.Fatal(err)
		}
		if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
			t.Fatalf("after restart participants decided %v, want the logged commit", d)
		}
		waitEnd(t, cl, tx)
		for p, c := range counters {
			c.check(t, p) // p1 got the commit twice but applied it once
			if got := c.Bookings("seat"); got != 1 {
				t.Errorf("%s booked %d seats, want 1", p, got)
			}
		}
	})
}
