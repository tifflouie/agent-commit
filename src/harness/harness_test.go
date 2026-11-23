package harness

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"p3/coord"
	"p3/crash"
	"p3/lockmanager"
	"p3/mockbook"
	"p3/proto"
	"p3/simnet"
)

// End-to-end tests with real participants on simnet: Atomicity, Durability,
// and Completion for single transactions, plus network partitions. They skip
// until participant and mockbook stop panicking with TODO.
//
// Each run uses a random seed; a failure prints it with a rerun command
// (SEED=<n> go test ...). SIMNET_TRACE=1 logs every message.

const wait = 2 * time.Second

// diskConfig is DefaultConfig for a cluster on real wal files (Options.Dir).
// There every vote waits for an fsync. On macOS that is about 8ms, but now
// and then one takes well over 100ms, and a vote that late turns a commit
// into a "prepare timeout" abort. PrepareTimeout is raised clear of that. The
// other timeouts don't wait on the disk, so they stay as they are.
//
// start applies it to any cluster with Dir set and no Config of its own, so
// a test only needs it by name to change another timeout on top.
func diskConfig() proto.Config {
	cfg := DefaultConfig
	cfg.PrepareTimeout = 10 * cfg.PrepareTimeout
	return cfg
}

func start(t *testing.T, o Options) *Cluster {
	t.Helper()
	if o.Dir != "" && o.Config == (proto.Config{}) {
		o.Config = diskConfig() // every vote on a wal waits for an fsync
	}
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
	cl := start(t, Options{Capacity: capacity})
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
	cl := start(t, Options{Capacity: capacity})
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
			o := Options{Capacity: capacity}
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
	cl := start(t, Options{Capacity: capacity})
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
	cl := start(t, Options{Capacity: capacity, Dir: t.TempDir()})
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

// TA 2's network-split test. p2 is cut off from everyone while votes are
// collected, so the coordinator times out and aborts. After Heal, nobody has
// booked anything and nobody disagrees.
func TestPartitionDuringPrepareAborts(t *testing.T) {
	cl := start(t, Options{Capacity: capacity})
	cl.Isolate("p2")
	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionAbort || out.Reason != "prepare timeout" {
		t.Fatalf("Commit = %+v, %v; want abort on prepare timeout", out, err)
	}
	if _, err := cl.WaitOutcome(tx, []proto.NodeID{"p1", "p3"}, wait); err != nil {
		t.Fatal(err)
	}
	cl.Heal()
	time.Sleep(10 * cl.Cfg.ResendInterval) // let resent decisions reach p2
	if _, _, err := cl.CheckAgree(tx); err != nil {
		t.Fatal(err)
	}
	checkBooked(t, cl, cl.Parts, "seat", 0)
}

// Once p2 votes yes it must wait for the decision, however long the link is
// down: aborting on its own after Tp could contradict a commit. Here every
// Decision to p2 is lost until the link heals.
func TestInDoubtParticipantWaitsForDecision(t *testing.T) {
	cl := start(t, Options{Capacity: capacity})
	heal := cl.Net.DropIf(func(m proto.Message) bool {
		return m.Type == proto.MsgDecision && m.To == "p2"
	})
	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
	if _, err := cl.WaitOutcome(tx, []proto.NodeID{"p1", "p3"}, wait); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * cl.Cfg.Tp)
	if d, ok := cl.Part("p2").Outcome(tx); ok {
		t.Fatalf("p2 decided %v while cut off after voting yes; it must wait", d)
	}
	heal()
	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("decided %v", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// The coordinator is cut off from everyone right after logging commit, then
// crashes. The restarted coordinator still can't reach anyone until Heal, and
// after Heal everyone commits.
func TestCoordPartitionedThenRestarted(t *testing.T) {
	cl := start(t, Options{Capacity: capacity, Dir: t.TempDir()})
	cl.Hooks(CoordID).Arm(crash.CoordAfterDecisionLog)
	tx, _, err := book(t, cl, onEach(cl.Parts, "seat"))
	if !errors.Is(err, coord.ErrStopped) {
		t.Fatalf("Commit = %v, want ErrStopped", err)
	}
	cl.Isolate(CoordID)
	if err := cl.Restart(CoordID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * cl.Cfg.Tp)
	for _, p := range cl.Parts {
		if d, ok := cl.Part(p).Outcome(tx); ok {
			t.Fatalf("%s decided %v while the coordinator was unreachable", p, d)
		}
	}
	cl.Heal()
	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("decided %v, want the logged commit", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)
}

// ---- Tp ----

// tpConfig is DefaultConfig with PrepareTimeout raised well above Tp, so a Tp
// abort shows up as a no vote from the slow participant, not as the
// coordinator timing out first.
func tpConfig() proto.Config {
	cfg := DefaultConfig
	cfg.PrepareTimeout = 10 * cfg.Tp
	return cfg
}

// slowPrepare is a booking service whose Prepare takes a set delay, like one
// that has to call a slow outside system before it can hold a seat. The delay
// can be changed while the cluster runs.
type slowPrepare struct {
	*mockbook.Service
	delay atomic.Int64 // nanoseconds
}

func newSlowPrepare(s *mockbook.Service, d time.Duration) *slowPrepare {
	h := &slowPrepare{Service: s}
	h.delay.Store(int64(d))
	return h
}

func (h *slowPrepare) Prepare(tx proto.TxID, ops [][]byte) proto.Vote {
	time.Sleep(time.Duration(h.delay.Load()))
	return h.Service.Prepare(tx, ops)
}

// Tp at the system level. p2's booking service takes 2×Tp to prepare. The
// participant checks Tp when its Handler's Prepare returns (Prepare runs on
// its event loop), sees a yes vote would now be too late, and votes no and
// aborts on its own instead. Everyone aborts with p2's no vote as the reason,
// and nothing is booked. Then, with p2 fast again, a second transaction books
// p2's only seat, which shows p2 released both its hold and its own lock.
func TestTpAbortsSlowPrepare(t *testing.T) {
	cfg := tpConfig()
	p2Book := mockbook.New(map[proto.ResourceID]int{"seat": 1})
	p2 := newSlowPrepare(p2Book, 2*cfg.Tp)
	cl := start(t, Options{
		Capacity: capacity,
		Config:   cfg,
		Handlers: map[proto.NodeID]proto.Handler{"p2": p2},
	})

	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionAbort || out.Reason != "p2 voted no" {
		t.Fatalf("Commit = %+v, %v; want abort because p2 voted no after Tp", out, err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
		t.Fatalf("participants decided %v, want abort", d)
	}
	checkBooked(t, cl, []proto.NodeID{"p1", "p3"}, "seat", 0)
	if got := p2Book.Bookings("seat"); got != 0 {
		t.Fatalf("p2 booked %d seats, want 0", got)
	}

	// p2 is fast again. Its only seat has to be free, both in the booking
	// service and in p2's own lock table, for this one to commit.
	p2.delay.Store(0)
	tx2, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("second Commit = %+v, %v; want commit (p2 should have released the seat)", out, err)
	}
	if d := waitOutcome(t, cl, tx2); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v on the second transaction, want commit", d)
	}
	if got := p2Book.Bookings("seat"); got != 1 {
		t.Fatalf("p2 booked %d seats, want 1", got)
	}
}

// The other side of Tp: a booking service that's slow but finishes well within
// Tp still gets a yes vote, and the transaction commits everywhere.
func TestPrepareWithinTpCommits(t *testing.T) {
	cfg := tpConfig()
	p2Book := mockbook.New(capacity)
	cl := start(t, Options{
		Capacity: capacity,
		Config:   cfg,
		Handlers: map[proto.NodeID]proto.Handler{"p2": newSlowPrepare(p2Book, cfg.Tp/10)},
	})

	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v; want commit", out, err)
	}
	if d := waitOutcome(t, cl, tx); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v, want commit", d)
	}
	checkBooked(t, cl, []proto.NodeID{"p1", "p3"}, "seat", 1)
	if got := p2Book.Bookings("seat"); got != 1 {
		t.Fatalf("p2 booked %d seats, want 1", got)
	}
}

// ---- Sprint 2 API ----

// A Config with only some fields set takes DefaultConfig's value for the
// rest, so setting one field doesn't silently zero the others.
func TestPartialConfigGetsDefaults(t *testing.T) {
	cl, err := Start(t, Options{Config: proto.Config{TermTimeout: 3 * DefaultConfig.PrepareTimeout}})
	if err != nil {
		t.Fatal(err)
	}
	want := DefaultConfig
	want.TermTimeout = 3 * DefaultConfig.PrepareTimeout
	if cl.Cfg != want {
		t.Fatalf("Cfg = %+v, want %+v", cl.Cfg, want)
	}
}

// Each participant's lock history survives restarts, and each restart is
// marked with an OpReset, since a restarted node holds no locks.
func TestLockHistorySpansRestarts(t *testing.T) {
	cl, err := Start(t, Options{Capacity: map[proto.ResourceID]int{"seat": 1}, RecordLocks: true})
	if err != nil {
		t.Fatal(err)
	}
	c := cl.Client()
	tx, _ := c.Begin()
	c.Stage(tx, "p1", []byte("seat"))
	if out, err := c.Commit(tx); err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("Commit = %+v, %v", out, err)
	}
	if _, err := cl.WaitOutcome(tx, []proto.NodeID{"p1"}, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := cl.Kill("p1"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Restart("p1"); err != nil {
		t.Fatal(err)
	}
	want := []lockmanager.Event{
		{Op: lockmanager.OpReset},
		{Op: lockmanager.OpLock, Tx: tx, Resource: "seat"},
		{Op: lockmanager.OpUnlock, Tx: tx, Resource: "seat"},
		{Op: lockmanager.OpReset},
	}
	if got := cl.LockHistory("p1"); !reflect.DeepEqual(got, want) {
		t.Fatalf("lock history\n got %v\nwant %v", got, want)
	}
}

// Without RecordLocks, nothing is recorded, so benchmarks don't pay for it.
func TestLockHistoryOffByDefault(t *testing.T) {
	cl := start(t, Options{Capacity: map[proto.ResourceID]int{"seat": 1}})
	c := cl.Client()
	tx, _ := c.Begin()
	c.Stage(tx, "p1", []byte("seat"))
	if _, err := c.Commit(tx); err != nil {
		t.Fatal(err)
	}
	if h := cl.LockHistory("p1"); h != nil {
		t.Fatalf("LockHistory without RecordLocks = %v, want nil", h)
	}
}
