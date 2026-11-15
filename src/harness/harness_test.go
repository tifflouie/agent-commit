package harness

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"p3/coord"
	"p3/crash"
	"p3/proto"
	"p3/simnet"
)

// Sprint 1 end-to-end tests: Atomicity, Durability, and Completion for single
// transactions with real participants on simnet. They skip until simnet,
// participant, and mockbook stop panicking with TODO.

const wait = 2 * time.Second

func start(t *testing.T, o Options) *Cluster {
	t.Helper()
	var (
		c   *Cluster
		err error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				if s := fmt.Sprint(r); strings.Contains(s, "TODO(") {
					t.Skipf("dependency not implemented yet: %s", s)
				}
				panic(r)
			}
		}()
		c, err = Start(t, o)
	}()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return c
}

// book stages one op per participant (the resource name) and commits.
func book(t *testing.T, cl *Cluster, ops map[proto.NodeID]string) (proto.TxID, proto.Outcome, error) {
	t.Helper()
	c := cl.Client()
	tx, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	for p, r := range ops {
		if err := c.Stage(tx, p, []byte(r)); err != nil {
			t.Fatalf("Stage: %v", err)
		}
	}
	out, err := c.Commit(tx)
	return tx, out, err
}

func onEach(ps []proto.NodeID, r string) map[proto.NodeID]string {
	m := make(map[proto.NodeID]string)
	for _, p := range ps {
		m[p] = r
	}
	return m
}

// checkBooked checks that each participant in ps booked resource r exactly
// want times (Consistency/Idempotency: never twice).
func checkBooked(t *testing.T, cl *Cluster, ps []proto.NodeID, r string, want int) {
	t.Helper()
	for _, p := range ps {
		if got := cl.Book(p).Bookings(proto.ResourceID(r)); got != want {
			t.Errorf("%s booked %q %d times, want %d", p, r, got, want)
		}
	}
}

func waitOutcome(t *testing.T, cl *Cluster, tx proto.TxID) proto.Decision {
	t.Helper()
	d, err := cl.WaitOutcome(tx, cl.Parts, wait)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

var capacity = map[proto.ResourceID]int{"seat": 5, "soldout": 0}

func TestCommitEndToEnd(t *testing.T) {
	cl := start(t, Options{Seed: 1, Capacity: capacity})
	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

func TestVoteNoAbortsEverywhere(t *testing.T) {
	cl := start(t, Options{Seed: 2, Capacity: capacity})
	ops := onEach(cl.Parts, "seat")
	ops["p2"] = "soldout"
	tx, out, err := book(t, cl, ops)
	if err != nil || out.Decision != proto.DecisionAbort {
		t.Fatalf("Commit = %+v, %v; want abort", out, err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
		t.Fatalf("participants decided %v", d)
	}
	checkBooked(t, cl, []proto.NodeID{"p1", "p3"}, "seat", 0)
}

// Durability: the coordinator crashes right after logging commit, before
// telling anyone. After restart every participant still commits.
func TestCoordCrashAfterDecisionLog(t *testing.T) {
	for _, onDisk := range []bool{false, true} {
		t.Run(fmt.Sprintf("wal=%v", onDisk), func(t *testing.T) {
			o := Options{Seed: 3, Capacity: capacity}
			if onDisk {
				o.Dir = t.TempDir()
			}
			cl := start(t, o)
			cl.Hooks(CoordID).Arm(crash.CoordAfterDecisionLog)
			tx, _, err := book(t, cl, onEach(cl.Parts, "seat"))
			if !errors.Is(err, coord.ErrStopped) {
				t.Fatalf("Commit = %v, want ErrStopped", err)
			}
			if err := cl.Restart(CoordID); err != nil {
				t.Fatal(err)
			}
			if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
				t.Fatalf("after restart participants decided %v, want the logged commit", d)
			}
			checkBooked(t, cl, cl.Parts, "seat", 1)
		})
	}
}

// Durability on the participant side: p2 logs its yes vote and crashes before
// sending it. After restart it must still honor that vote; whatever the
// coordinator decided, everyone agrees and nothing is half-booked.
func TestPartCrashAfterVoteLog(t *testing.T) {
	cl := start(t, Options{Seed: 4, Capacity: capacity})
	cl.Hooks("p2").Arm(crash.PartAfterVoteLog)
	restarted := make(chan error, 1)
	go func() {
		if _, err := cl.WaitDead("p2", wait); err != nil {
			restarted <- err
			return
		}
		restarted <- cl.Restart("p2")
	}()
	tx, _, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := <-restarted; err != nil {
		t.Fatal(err)
	}
	d := waitOutcome(t, cl, tx)
	want := 0
	if d == proto.DecisionCommit {
		want = 1
	}
	checkBooked(t, cl, cl.Parts, "seat", want)
}

// The double-booking case from TA feedback: p1 applies the commit and crashes
// before logging DONE. Recovery must not book it again.
func TestNoDoubleBookAfterCommitApply(t *testing.T) {
	cl := start(t, Options{Seed: 5, Capacity: capacity, Dir: t.TempDir()})
	cl.Hooks("p1").Arm(crash.PartAfterCommitApply)
	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
	if p, err := cl.WaitDead("p1", wait); err != nil || p != crash.PartAfterCommitApply {
		t.Fatalf("p1 crash = %q, %v", p, err)
	}
	if err := cl.Restart("p1"); err != nil {
		t.Fatal(err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("decided %v", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// Completion: with lossy, duplicating, reordering links, every transaction
// still reaches one outcome everywhere, and bookings match the commits.
func TestCompletionUnderMessageFaults(t *testing.T) {
	cl := start(t, Options{
		Seed:     6,
		Capacity: map[proto.ResourceID]int{"seat": 100},
		Faults:   simnet.Faults{Drop: 0.2, Dup: 0.2, MaxDelay: 5 * time.Millisecond},
	})
	commits := 0
	for i := 0; i < 10; i++ {
		tx, _, err := book(t, cl, onEach(cl.Parts, "seat"))
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if waitOutcome(t, cl, tx) == proto.DecisionCommit {
			commits++
		}
	}
	checkBooked(t, cl, cl.Parts, "seat", commits)
}

// A Cluster is usable without simnet faults or a testing.T, e.g. from
// benchmarks or the demo.
func TestStartWithoutT(t *testing.T) {
	func() {
		defer func() {
			if r := recover(); r != nil && strings.Contains(fmt.Sprint(r), "TODO(") {
				t.Skipf("dependency not implemented yet: %v", r)
			}
		}()
		cl, err := Start(nil, Options{Seed: 7, Capacity: capacity})
		if err != nil {
			t.Fatal(err)
		}
		cl.Close()
	}()
}
