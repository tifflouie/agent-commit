package harness

// Property tests for Sprint 2, from the proposal's evaluation plan:
// Consistency, Isolation, Idempotency, and Deadlock freedom. Each runs many
// transactions at once under faults, then checks its property over
// everything that happened. Random choices come from the cluster's seed, so
// a failing run replays with SEED=<n>. Owner: Tiffany.

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"p3/lockmanager"
	"p3/mockbook"
	"p3/proto"
	"p3/simnet"
)

// booking is one op a transaction stages: one unit of res on part.
type booking struct {
	part proto.NodeID
	res  proto.ResourceID
}

// result is one finished transaction.
type result struct {
	tx       proto.TxID
	ops      []booking
	decision proto.Decision
	took     time.Duration // from Commit until every participant had the outcome
}

// randomPlans makes n transactions, each booking 1 to 3 units of resources
// from res on random participants. rng comes from the cluster's seed.
func randomPlans(rng *rand.Rand, n int, parts []proto.NodeID, res []proto.ResourceID) [][]booking {
	plans := make([][]booking, n)
	for i := range plans {
		for k := 1 + rng.Intn(3); k > 0; k-- {
			plans[i] = append(plans[i], booking{parts[rng.Intn(len(parts))], res[rng.Intn(len(res))]})
		}
	}
	return plans
}

// runAll runs every plan as one transaction, on clients goroutines at once.
// If mid isn't nil, it runs once halfway through handing out the plans,
// while transactions are still in flight. It returns every transaction with
// the outcome its participants agreed on.
func runAll(t *testing.T, cl *Cluster, plans [][]booking, clients int, mid func()) []result {
	t.Helper()
	work := make(chan []booking)
	go func() {
		for i, p := range plans {
			if mid != nil && i == len(plans)/2 {
				mid()
			}
			work <- p
		}
		close(work)
	}()
	var (
		mu  sync.Mutex
		out []result
		wg  sync.WaitGroup
	)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ops := range work {
				r, err := run(cl, ops)
				if err != nil {
					t.Error(err) // not Fatal: this isn't the test's goroutine
					continue
				}
				mu.Lock()
				out = append(out, r)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return out
}

// run stages ops as one transaction, commits it, and waits until every
// participant it touches has the outcome, which must be the one Commit
// returned.
func run(cl *Cluster, ops []booking) (result, error) {
	c := cl.Client()
	tx, err := c.Begin()
	if err != nil {
		return result{}, fmt.Errorf("Begin: %w", err)
	}
	inTx := map[proto.NodeID]bool{}
	for _, b := range ops {
		if err := c.Stage(tx, b.part, []byte(b.res)); err != nil {
			return result{}, fmt.Errorf("tx %d: Stage: %w", tx, err)
		}
		inTx[b.part] = true
	}
	start := time.Now()
	out, err := c.Commit(tx)
	if err != nil {
		return result{}, fmt.Errorf("tx %d: Commit: %w", tx, err)
	}
	var ps []proto.NodeID
	for p := range inTx {
		ps = append(ps, p)
	}
	d, err := cl.WaitOutcome(tx, ps, wait)
	if err != nil {
		return result{}, err
	}
	if d != out.Decision {
		return result{}, fmt.Errorf("tx %d: Commit returned %v but the participants reached %v", tx, out.Decision, d)
	}
	return result{tx: tx, ops: ops, decision: d, took: time.Since(start)}, nil
}

// booksOf returns each participant's booking service.
func booksOf(cl *Cluster) map[proto.NodeID]*mockbook.Service {
	m := make(map[proto.NodeID]*mockbook.Service)
	for _, p := range cl.Parts {
		m[p] = cl.Book(p)
	}
	return m
}

// counts returns how many transactions committed and how many aborted.
func counts(results []result) (commits, aborts int) {
	for _, r := range results {
		if r.decision == proto.DecisionCommit {
			commits++
		} else {
			aborts++
		}
	}
	return commits, aborts
}

// mustCommitSome fails the test if nothing committed, since then there would
// be no bookings to check.
func mustCommitSome(t *testing.T, results []result) {
	t.Helper()
	commits, aborts := counts(results)
	t.Logf("%d committed, %d aborted", commits, aborts)
	if commits == 0 {
		t.Fatal("no transaction committed, so there was nothing to check")
	}
}

// checkBookings checks each booking service once every transaction has
// finished: every resource has exactly the units its committed transactions
// asked for, never more than its stock, and no hold is left behind.
func checkBookings(t *testing.T, books map[proto.NodeID]*mockbook.Service, results []result, stock map[proto.ResourceID]int) {
	t.Helper()
	want := make(map[booking]int)
	for _, r := range results {
		if r.decision == proto.DecisionCommit {
			for _, b := range r.ops {
				want[b]++
			}
		}
	}
	for p, s := range books {
		for res, n := range stock {
			got := s.Bookings(res)
			if w := want[booking{p, res}]; got != w {
				t.Errorf("%s booked %d of %q, but committed transactions asked for %d", p, got, res, w)
			}
			if got > n {
				t.Errorf("%s overbooked %q: %d of %d", p, res, got, n)
			}
			if h := s.Held(res); h != 0 {
				t.Errorf("%s still holds %d of %q after every transaction finished", p, h, res)
			}
		}
	}
}

// Consistency: many random bookings, many of them sold out, with dropped,
// duplicated and delayed messages and a participant restarted mid-run. The
// inventory invariants hold at the end: nothing is booked past its stock,
// every booking belongs to a committed transaction, and no hold is left.
func TestConsistency(t *testing.T) {
	stock := map[proto.ResourceID]int{"seat": 3, "room": 2, "car": 1}
	cl := start(t, Options{
		Capacity: stock,
		Faults:   simnet.Faults{Drop: 0.05, Dup: 0.05, MaxDelay: 5 * time.Millisecond},
	})
	rng := rand.New(rand.NewSource(cl.Seed()))
	plans := randomPlans(rng, 40, cl.Parts, []proto.ResourceID{"seat", "room", "car"})
	results := runAll(t, cl, plans, 4, func() {
		if err := cl.Restart("p2"); err != nil {
			t.Error(err)
		}
	})
	mustCommitSome(t, results)
	checkBookings(t, booksOf(cl), results, stock)
}

// checkLockHistory replays one participant's lock history and fails if two
// transactions ever held the same resource at once. An OpReset means the
// participant restarted, so every lock it held is gone.
func checkLockHistory(t *testing.T, p proto.NodeID, events []lockmanager.Event) {
	t.Helper()
	owner := make(map[proto.ResourceID]proto.TxID)
	locks := 0
	for i, e := range events {
		switch e.Op {
		case lockmanager.OpReset:
			owner = make(map[proto.ResourceID]proto.TxID)
		case lockmanager.OpLock:
			locks++
			if h, held := owner[e.Resource]; held && h != e.Tx {
				t.Fatalf("%s, event %d: tx %d locked %q while tx %d held it", p, i, e.Tx, e.Resource, h)
			}
			owner[e.Resource] = e.Tx
		case lockmanager.OpUnlock:
			if h := owner[e.Resource]; h != e.Tx {
				t.Fatalf("%s, event %d: tx %d unlocked %q, which tx %d held", p, i, e.Tx, e.Resource, h)
			}
			delete(owner, e.Resource)
		}
	}
	if locks == 0 {
		t.Fatalf("%s took no locks, so there was nothing to check (did the cluster start with RecordLocks?)", p)
	}
	if len(owner) != 0 {
		t.Errorf("%s still holds locks after every transaction finished: %v", p, owner)
	}
}

// exclusive is a booking service that watches for two transactions inside
// one resource at once. A transaction is inside a resource from the Prepare
// that votes yes until its Commit or Abort. The lock history only shows locks
// the lock manager granted, so it can't see a participant that calls Prepare
// without the lock. This sees every Prepare the participant makes.
type exclusive struct {
	*mockbook.Service
	mu     sync.Mutex
	inside map[proto.ResourceID]proto.TxID
	bad    []string
}

func newExclusive(s *mockbook.Service) *exclusive {
	return &exclusive{Service: s, inside: make(map[proto.ResourceID]proto.TxID)}
}

func (e *exclusive) Prepare(tx proto.TxID, ops [][]byte) proto.Vote {
	rs, _ := e.Service.Resources(tx, ops)
	e.mu.Lock()
	for _, r := range rs {
		if h, in := e.inside[r]; in && h != tx {
			e.bad = append(e.bad, fmt.Sprintf("tx %d prepared %q while tx %d was inside it", tx, r, h))
		}
		e.inside[r] = tx
	}
	e.mu.Unlock()
	v := e.Service.Prepare(tx, ops)
	if v != proto.VoteYes {
		e.leave(tx)
	}
	return v
}

func (e *exclusive) Commit(tx proto.TxID) error {
	e.leave(tx)
	return e.Service.Commit(tx)
}

func (e *exclusive) Abort(tx proto.TxID) error {
	e.leave(tx)
	return e.Service.Abort(tx)
}

// leave marks tx as outside every resource.
func (e *exclusive) leave(tx proto.TxID) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for r, h := range e.inside {
		if h == tx {
			delete(e.inside, r)
		}
	}
}

// check fails for every time two transactions were inside one resource.
func (e *exclusive) check(t *testing.T, p proto.NodeID) {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, b := range e.bad {
		t.Errorf("%s: %s", p, b)
	}
}

// Isolation: many concurrent transactions over the same few resources. The
// booking service never sees a Prepare for a resource another transaction is
// inside, the lock history never shows one resource granted to two
// transactions or a lock left behind, and the bookings are what the committed
// transactions asked for, within stock. Every booking adds one unit and stock
// is the only limit, so that last check is what running the committed
// transactions one at a time, in any order, gives.
func TestIsolation(t *testing.T) {
	stock := map[proto.ResourceID]int{"seat": 2, "room": 1}
	books := make(map[proto.NodeID]*mockbook.Service)
	guards := make(map[proto.NodeID]*exclusive)
	handlers := make(map[proto.NodeID]proto.Handler)
	for _, p := range []proto.NodeID{"p1", "p2", "p3"} {
		books[p] = mockbook.New(stock)
		guards[p] = newExclusive(books[p])
		handlers[p] = guards[p]
	}
	cl := start(t, Options{
		Handlers:    handlers,
		Faults:      simnet.Faults{Dup: 0.2, MaxDelay: 5 * time.Millisecond},
		RecordLocks: true,
	})
	rng := rand.New(rand.NewSource(cl.Seed()))
	plans := randomPlans(rng, 40, cl.Parts, []proto.ResourceID{"seat", "room"})
	results := runAll(t, cl, plans, 8, nil)
	mustCommitSome(t, results)
	for p, g := range guards {
		g.check(t, p)
	}
	for _, p := range cl.Parts {
		checkLockHistory(t, p, cl.LockHistory(p))
	}
	checkBookings(t, books, results, stock)
}

// counting is a booking service that counts how many times the participant
// applies each transaction's outcome (Commit or Abort), one run of the
// participant at a time. Recovery repeats the Abort of every transaction that
// voted no, on purpose: a no vote logs no DONE, and Abort is safe to repeat.
// So repeats are counted within a run, and only Commit is counted across
// runs: a clean restart never lands between a commit and its DONE record.
type counting struct {
	*mockbook.Service
	mu      sync.Mutex
	runs    []map[proto.TxID]int // Commit and Abort calls per tx, one map per run
	commits map[proto.TxID]int   // Commit calls per tx, across every run
}

func newCounting(s *mockbook.Service) *counting {
	c := &counting{Service: s, commits: make(map[proto.TxID]int)}
	c.newRun()
	return c
}

// newRun starts counting a new run. Call it while the participant is down,
// between Kill and Restart.
func (c *counting) newRun() {
	c.mu.Lock()
	c.runs = append(c.runs, make(map[proto.TxID]int))
	c.mu.Unlock()
}

func (c *counting) Commit(tx proto.TxID) error {
	c.mu.Lock()
	c.runs[len(c.runs)-1][tx]++
	c.commits[tx]++
	c.mu.Unlock()
	return c.Service.Commit(tx)
}

func (c *counting) Abort(tx proto.TxID) error {
	c.mu.Lock()
	c.runs[len(c.runs)-1][tx]++
	c.mu.Unlock()
	return c.Service.Abort(tx)
}

// check fails for every outcome applied twice in one run, and every commit
// applied twice at all.
func (c *counting) check(t *testing.T, p proto.NodeID) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, run := range c.runs {
		for tx, n := range run {
			if n > 1 {
				t.Errorf("%s applied tx %d's outcome %d times in run %d", p, tx, n, i+1)
			}
		}
	}
	for tx, n := range c.commits {
		if n > 1 {
			t.Errorf("%s committed tx %d %d times", p, tx, n)
		}
	}
}

// Idempotency: every message is duplicated and delayed, so copies also
// arrive out of order, acks are dropped for a while so the coordinator keeps
// resending its decisions, p2 restarts halfway through, and everyone
// restarts at the end. No participant applies an outcome twice in one run or
// a commit twice at all, and bookings still equal the committed units.
func TestIdempotency(t *testing.T) {
	stock := map[proto.ResourceID]int{"seat": 3, "room": 3}
	books := make(map[proto.NodeID]*mockbook.Service)
	counters := make(map[proto.NodeID]*counting)
	handlers := make(map[proto.NodeID]proto.Handler)
	for _, p := range []proto.NodeID{"p1", "p2", "p3"} {
		books[p] = mockbook.New(stock)
		counters[p] = newCounting(books[p])
		handlers[p] = counters[p]
	}
	cl := start(t, Options{
		Handlers: handlers,
		Faults:   simnet.Faults{Dup: 1, MaxDelay: 10 * time.Millisecond},
	})
	var droppedAcks atomic.Int64
	keepAcks := cl.Net.DropIf(func(m proto.Message) bool {
		if m.Type == proto.MsgAck {
			droppedAcks.Add(1)
			return true
		}
		return false
	})

	restart := func(p proto.NodeID) {
		if err := cl.Kill(p); err != nil {
			t.Error(err)
		}
		counters[p].newRun()
		if err := cl.Restart(p); err != nil {
			t.Error(err)
		}
	}

	rng := rand.New(rand.NewSource(cl.Seed()))
	plans := randomPlans(rng, 20, cl.Parts, []proto.ResourceID{"seat", "room"})
	results := runAll(t, cl, plans, 4, func() { restart("p2") })
	// Restart everyone once every transaction is done, so recovery also runs
	// over logs full of finished transactions.
	for _, p := range cl.Parts {
		restart(p)
	}
	time.Sleep(10 * cl.Cfg.ResendInterval) // the coordinator keeps resending decisions nobody acks
	keepAcks()

	if n := droppedAcks.Load(); n <= int64(len(results)) {
		t.Fatalf("only %d acks dropped for %d transactions, so the coordinator never had to resend", n, len(results))
	}
	mustCommitSome(t, results)
	for p, c := range counters {
		c.check(t, p)
	}
	checkBookings(t, books, results, stock)
}

// Deadlock freedom: concurrent transactions each book a seat and a room on
// both participants. The coordinator sends both Prepares at once and random
// delays decide which lands first, so two transactions often reach p1 and p2
// in opposite orders. With locks that wait, tx A would hold p1's locks while
// waiting for p2's, and tx B would hold p2's while waiting for p1's, until
// the coordinator's PrepareTimeout aborted both. That timeout breaks every
// such cycle eventually, so finishing eventually proves nothing. With no-wait
// locking the loser votes no at once, so every transaction finishes well
// inside PrepareTimeout: none had to be timed out. Aborting counts as
// finishing; under this much contention most transactions do.
func TestDeadlockFreedom(t *testing.T) {
	stock := map[proto.ResourceID]int{"seat": 100, "room": 100}
	cl := start(t, Options{
		NumParticipants: 2,
		Capacity:        stock,
		Faults:          simnet.Faults{MaxDelay: 5 * time.Millisecond},
	})
	both := []booking{{"p1", "seat"}, {"p1", "room"}, {"p2", "seat"}, {"p2", "room"}}
	plans := make([][]booking, 40)
	for i := range plans {
		plans[i] = both
	}
	results := runAll(t, cl, plans, 8, nil)
	if len(results) != len(plans) {
		t.Fatalf("only %d of %d transactions finished", len(results), len(plans))
	}
	commits, aborts := counts(results)
	t.Logf("%d committed, %d aborted", commits, aborts)
	if aborts == 0 {
		t.Fatal("no two transactions collided, so there was no deadlock to avoid")
	}
	for _, r := range results {
		if r.took >= cl.Cfg.PrepareTimeout {
			t.Errorf("tx %d took %v, past PrepareTimeout (%v): it was stuck until the coordinator timed it out", r.tx, r.took, cl.Cfg.PrepareTimeout)
		}
	}

	// Most of them collided and aborted, but none left anything behind: a
	// transaction on its own now commits.
	last, err := run(cl, both)
	if err != nil {
		t.Fatal(err)
	}
	if last.decision != proto.DecisionCommit {
		t.Fatalf("tx %d, run alone after the others, aborted: something they locked or held was never released", last.tx)
	}
	checkBookings(t, booksOf(cl), append(results, last), stock)
}
