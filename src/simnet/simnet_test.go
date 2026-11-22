package simnet

import (
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"p3/proto"
)

// prep builds a Prepare to `to`, using Tx as a sequence number.
func prep(to proto.NodeID, seq int) proto.Message {
	return proto.Message{Type: proto.MsgPrepare, To: to, Tx: proto.TxID(seq)}
}

func open(n *Network, ids ...proto.NodeID) []proto.Transport {
	eps := make([]proto.Transport, len(ids))
	for i, id := range ids {
		eps[i] = n.Endpoint(id)
	}
	return eps
}

// recvN reads exactly k messages from ep.
func recvN(t *testing.T, ep proto.Transport, k int) []proto.Message {
	t.Helper()
	got := make([]proto.Message, 0, k)
	timeout := time.After(2 * time.Second)
	for len(got) < k {
		select {
		case m, ok := <-ep.Recv():
			if !ok {
				t.Fatalf("inbox closed after %d of %d messages", len(got), k)
			}
			got = append(got, m)
		case <-timeout:
			t.Fatalf("got %d of %d messages before timeout", len(got), k)
		}
	}
	return got
}

// expectNone fails if anything arrives at ep within d.
func expectNone(t *testing.T, ep proto.Transport, d time.Duration) {
	t.Helper()
	select {
	case m, ok := <-ep.Recv():
		if ok {
			t.Fatalf("unexpected message %s", describe(m))
		}
	case <-time.After(d):
	}
}

// drain reads from ep until nothing arrives for 30ms.
func drain(ep proto.Transport) []proto.Message {
	var got []proto.Message
	for {
		select {
		case m, ok := <-ep.Recv():
			if !ok {
				return got
			}
			got = append(got, m)
		case <-time.After(30 * time.Millisecond):
			return got
		}
	}
}

// waitIdle waits until nothing is in flight and returns the stats.
func waitIdle(t *testing.T, n *Network) Stats {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		s := n.Stats()
		if s.InFlight == 0 {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("still %d copies in flight: %+v", s.InFlight, s)
		}
		time.Sleep(time.Millisecond)
	}
}

func checkBalance(t *testing.T, s Stats) {
	t.Helper()
	in := s.Sent + s.Duplicated
	out := s.Delivered + s.Dropped + s.Blocked + s.Undeliverable + s.InFlight
	if in != out {
		t.Fatalf("stats don't balance: sent+duplicated=%d, accounted for=%d: %+v", in, out, s)
	}
}

func within(t *testing.T, what string, got int, want, slack float64) {
	t.Helper()
	if math.Abs(float64(got)-want) > slack {
		t.Fatalf("%s = %d, want %.0f ± %.0f", what, got, want, slack)
	}
}

func TestPerfectNetworkIsFIFOAndExactlyOnce(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	for i := 0; i < 100; i++ {
		a.Send(prep("b", i))
	}
	for i, m := range recvN(t, b, 100) {
		if int(m.Tx) != i {
			t.Fatalf("message %d arrived in position %d", m.Tx, i)
		}
	}
	expectNone(t, b, 20*time.Millisecond)

	s := waitIdle(t, n)
	checkBalance(t, s)
	if s.Sent != 100 || s.Delivered != 100 {
		t.Fatalf("stats = %+v, want 100 sent and 100 delivered", s)
	}
}

func TestSendStampsFrom(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "a", "b")
	m := prep("b", 1)
	m.From = "someone-else"
	eps[0].Send(m)
	if got := recvN(t, eps[1], 1)[0]; got.From != "a" {
		t.Fatalf("From = %q, want %q", got.From, "a")
	}
}

func TestDropAndDuplicateRates(t *testing.T) {
	const sends = 2000
	n := NewTest(t, Faults{Drop: 0.3, Dup: 0.2})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	for i := 0; i < sends; i++ {
		a.Send(prep("b", i))
	}
	s := waitIdle(t, n)
	checkBalance(t, s)

	count := make(map[proto.TxID]int)
	for _, m := range recvN(t, b, s.Delivered) {
		count[m.Tx]++
	}
	expectNone(t, b, 20*time.Millisecond)

	twice := 0
	for tx, c := range count {
		switch c {
		case 1:
		case 2:
			twice++
		default:
			t.Fatalf("message %d arrived %d times", tx, c)
		}
	}
	if lost := sends - len(count); lost != s.Dropped {
		t.Fatalf("%d messages never arrived, but Dropped = %d", lost, s.Dropped)
	}
	if twice != s.Duplicated {
		t.Fatalf("%d messages arrived twice, but Duplicated = %d", twice, s.Duplicated)
	}

	// Allow five standard deviations either way.
	within(t, "Dropped", s.Dropped, 0.3*sends, 5*math.Sqrt(sends*0.3*0.7))
	kept := float64(sends - s.Dropped)
	within(t, "Duplicated", s.Duplicated, 0.2*kept, 5*math.Sqrt(kept*0.2*0.8))
}

func TestDuplicateGetsItsOwnOps(t *testing.T) {
	n := NewTest(t, Faults{Dup: 1})
	eps := open(n, "coord", "p1")
	m := prep("p1", 1)
	m.Ops = [][]byte{[]byte("book UA123"), []byte("seat 14C")}
	m.Participants = []proto.NodeID{"p1", "p2"}
	eps[0].Send(m)

	got := recvN(t, eps[1], 2)
	for i, c := range got {
		if !reflect.DeepEqual(c.Ops, m.Ops) || !reflect.DeepEqual(c.Participants, m.Participants) {
			t.Fatalf("copy %d has Ops %q, Participants %v; want %q, %v", i, c.Ops, c.Participants, m.Ops, m.Participants)
		}
	}
	got[0].Ops[0][0] = 'X'
	got[0].Participants[0] = "pX"
	if string(got[1].Ops[0]) != "book UA123" || got[1].Participants[0] != "p1" {
		t.Fatalf("writing to one copy changed the other: Ops %q, Participants %v", got[1].Ops[0], got[1].Participants)
	}
}

func TestRandomDelayReorders(t *testing.T) {
	n := NewTest(t, Faults{MaxDelay: 20 * time.Millisecond})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	for i := 0; i < 200; i++ {
		a.Send(prep("b", i))
	}
	got := recvN(t, b, 200)
	expectNone(t, b, 40*time.Millisecond)

	seen := make(map[proto.TxID]bool)
	inversions := 0
	for i, m := range got {
		if seen[m.Tx] {
			t.Fatalf("message %d arrived twice with Dup = 0", m.Tx)
		}
		seen[m.Tx] = true
		if i > 0 && m.Tx < got[i-1].Tx {
			inversions++
		}
	}
	if inversions == 0 {
		t.Fatal("200 messages with random delays all arrived in send order")
	}
}

// The same seed gives each link the same faults, even when traffic on other
// links interleaves differently.
func TestSameSeedSameFaultsPerLink(t *testing.T) {
	seed := Seed(t)
	run := func(seed int64, noise bool) []proto.TxID {
		n := New(seed)
		defer n.Close()
		n.SetFaults(Faults{Drop: 0.3, Dup: 0.3})
		eps := open(n, "a", "b", "c")
		a, b, c := eps[0], eps[1], eps[2]
		for i := 0; i < 300; i++ {
			if noise && i%3 == 0 {
				a.Send(prep("c", i))
				c.Send(prep("a", i))
			}
			a.Send(prep("b", i))
		}
		var txs []proto.TxID
		for _, m := range drain(b) {
			txs = append(txs, m.Tx)
		}
		return txs
	}

	quiet, noisy := run(seed, false), run(seed, true)
	if !reflect.DeepEqual(quiet, noisy) {
		t.Fatalf("same seed, different a->b deliveries:\n quiet: %v\n noisy: %v", quiet, noisy)
	}
	if other := run(seed+1, false); reflect.DeepEqual(quiet, other) {
		t.Fatal("seeds differ but a->b deliveries are identical")
	}
}

func TestPartitionAndHeal(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "coord", "p1", "p2", "p3")
	coord, p1, p2, p3 := eps[0], eps[1], eps[2], eps[3]

	n.Partition([]proto.NodeID{"coord"}, []proto.NodeID{"p1", "p2"})
	coord.Send(prep("p1", 1)) // cut
	p2.Send(prep("coord", 2)) // cut
	p1.Send(prep("p2", 3))    // same side
	coord.Send(prep("p3", 4)) // p3 is in neither group

	if got := recvN(t, p2, 1); got[0].Tx != 3 {
		t.Fatalf("p2 got %s", describe(got[0]))
	}
	if got := recvN(t, p3, 1); got[0].Tx != 4 {
		t.Fatalf("p3 got %s", describe(got[0]))
	}
	expectNone(t, p1, 20*time.Millisecond)
	expectNone(t, coord, 20*time.Millisecond)
	if s := waitIdle(t, n); s.Blocked != 2 {
		t.Fatalf("Blocked = %d, want 2: %+v", s.Blocked, s)
	}

	n.Heal()
	coord.Send(prep("p1", 5))
	if got := recvN(t, p1, 1); got[0].Tx != 5 {
		t.Fatalf("after Heal, p1 got %s", describe(got[0]))
	}
}

func TestPartitionsAddUpAndHealClearsAll(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "a", "b", "c")
	a, b, c := eps[0], eps[1], eps[2]

	n.Partition([]proto.NodeID{"a"}, []proto.NodeID{"b"})
	n.Partition([]proto.NodeID{"b"}, []proto.NodeID{"c"})
	a.Send(prep("b", 1)) // first cut
	c.Send(prep("b", 2)) // second cut
	a.Send(prep("c", 3)) // never cut
	if got := recvN(t, c, 1); got[0].Tx != 3 {
		t.Fatalf("c got %s", describe(got[0]))
	}
	expectNone(t, b, 20*time.Millisecond)

	n.Heal()
	a.Send(prep("b", 4))
	c.Send(prep("b", 5))
	if got := recvN(t, b, 2); got[0].Tx != 4 || got[1].Tx != 5 {
		t.Fatalf("after Heal, b got %s, %s", describe(got[0]), describe(got[1]))
	}
}

func TestPartitionCatchesMessagesInFlight(t *testing.T) {
	n := NewTest(t, Faults{MaxDelay: 30 * time.Millisecond})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	for i := 0; i < 20; i++ {
		a.Send(prep("b", i))
	}
	n.Partition([]proto.NodeID{"a"}, []proto.NodeID{"b"})
	s := waitIdle(t, n)
	// A copy whose delay rounds to zero arrives before the cut; the rest are lost.
	got := drain(b)
	if s.Delivered != len(got) || s.Delivered+s.Blocked != 20 || s.Blocked == 0 {
		t.Fatalf("stats = %+v, received %d; want in-flight copies blocked", s, len(got))
	}
}

func TestCloseIsACrash(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	b.Close()
	if _, ok := <-b.Recv(); ok {
		t.Fatal("inbox still open after Close")
	}
	b.Send(prep("a", 0)) // no-op
	a.Send(prep("b", 1)) // b is down
	s := waitIdle(t, n)
	if s.Sent != 1 || s.Undeliverable != 1 {
		t.Fatalf("stats = %+v, want 1 sent and 1 undeliverable", s)
	}
	expectNone(t, a, 20*time.Millisecond)
	b.Close() // closing twice is fine
}

func TestReopenReplacesEndpoint(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "a", "b")
	a, oldB := eps[0], eps[1]

	newB := n.Endpoint("b") // restart without closing first
	if _, ok := <-oldB.Recv(); ok {
		t.Fatal("old endpoint still open after reopening b")
	}
	oldB.Send(prep("a", 0)) // leftover goroutine from the old b: no-op
	expectNone(t, a, 20*time.Millisecond)

	a.Send(prep("b", 1))
	if got := recvN(t, newB, 1); got[0].Tx != 1 {
		t.Fatalf("new b got %s", describe(got[0]))
	}
	newB.Send(prep("a", 2))
	if got := recvN(t, a, 1); got[0].From != "b" {
		t.Fatalf("a got %s", describe(got[0]))
	}
}

// A message in flight when a node restarts reaches the new endpoint, the way
// a stale Decision can arrive after recovery.
func TestInFlightMessageReachesRestartedNode(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	n.SetFaults(Faults{MaxDelay: 30 * time.Millisecond})
	for {
		a.Send(prep("b", 1))
		if n.Stats().InFlight > 0 {
			break // this copy got a nonzero delay
		}
		recvN(t, b, 1)
	}
	b.Close()
	b2 := n.Endpoint("b")
	if got := recvN(t, b2, 1); got[0].Tx != 1 {
		t.Fatalf("restarted b got %s", describe(got[0]))
	}
}

func TestDropIf(t *testing.T) {
	n := NewTest(t, Faults{})
	eps := open(n, "coord", "p1", "p2")
	coord, p1, p2 := eps[0], eps[1], eps[2]

	remove := n.DropIf(func(m proto.Message) bool {
		return m.Type == proto.MsgPrepare && m.To == "p2"
	})
	coord.Send(prep("p2", 1))
	coord.Send(prep("p1", 2))
	coord.Send(proto.Message{Type: proto.MsgDecision, To: "p2", Tx: 3})
	if got := recvN(t, p2, 1); got[0].Type != proto.MsgDecision {
		t.Fatalf("p2 got %s, want only the decision", describe(got[0]))
	}
	if got := recvN(t, p1, 1); got[0].Tx != 2 {
		t.Fatalf("p1 got %s", describe(got[0]))
	}
	expectNone(t, p2, 20*time.Millisecond)

	remove()
	coord.Send(prep("p2", 4))
	if got := recvN(t, p2, 1); got[0].Tx != 4 {
		t.Fatalf("after removing the rule, p2 got %s", describe(got[0]))
	}
	if s := waitIdle(t, n); s.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", s.Dropped)
	}
}

func TestNetworkClose(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{MaxDelay: 10 * time.Millisecond})
	eps := open(n, "a", "b")
	a, b := eps[0], eps[1]

	a.Send(prep("b", 1))
	n.Close()
	if _, ok := <-b.Recv(); ok {
		t.Fatal("inbox still open after network Close")
	}
	a.Send(prep("b", 2)) // no-op
	late := n.Endpoint("c")
	if _, ok := <-late.Recv(); ok {
		t.Fatal("endpoint opened after Close has an open inbox")
	}
	s := n.Stats() // final as soon as Close returns, no waiting
	checkBalance(t, s)
	if s.InFlight != 0 || s.Delivered != 0 || s.Undeliverable != 1 {
		t.Fatalf("stats = %+v, want the in-flight message undeliverable", s)
	}
}

// Close stops every pending delivery timer, so the counters are final the
// moment Close returns and stay that way, even with senders racing Close.
func TestCloseMakesStatsFinal(t *testing.T) {
	n := NewTest(t, Faults{Dup: 0.5, MaxDelay: 50 * time.Millisecond})
	ids := []proto.NodeID{"coord", "p1", "p2"}
	eps := open(n, ids...)

	var senders sync.WaitGroup
	for _, ep := range eps {
		senders.Add(1)
		go func(ep proto.Transport) {
			defer senders.Done()
			for i := 0; i < 2000; i++ {
				ep.Send(prep(ids[i%len(ids)], i))
			}
		}(ep)
	}
	time.Sleep(2 * time.Millisecond)
	n.Close()

	final := n.Stats()
	checkBalance(t, final)
	if final.InFlight != 0 {
		t.Fatalf("InFlight = %d after Close, want 0: %+v", final.InFlight, final)
	}
	if final.Undeliverable == 0 {
		t.Fatalf("expected some copies cut off by Close: %+v", final)
	}

	senders.Wait()                    // late Sends are no-ops
	time.Sleep(60 * time.Millisecond) // past MaxDelay: any stopped timer would have fired by now
	if later := n.Stats(); later != final {
		t.Fatalf("stats changed after Close:\n at Close: %+v\n later:    %+v", final, later)
	}
}

// Messages a node never read before closing count as Undeliverable, not
// Delivered, whether it closes by crashing or by being restarted.
func TestUnreadMessagesCountAsLostOnClose(t *testing.T) {
	for _, tc := range []struct {
		name  string
		read  int
		close func(n *Network, b proto.Transport)
	}{
		{"close before reading", 0, func(n *Network, b proto.Transport) { b.Close() }},
		{"close after reading 2", 2, func(n *Network, b proto.Transport) { b.Close() }},
		{"restart after reading 2", 2, func(n *Network, b proto.Transport) { n.Endpoint("b") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := NewTest(t, Faults{})
			eps := open(n, "a", "b")
			a, b := eps[0], eps[1]
			for i := 0; i < 5; i++ {
				a.Send(prep("b", i))
			}
			recvN(t, b, tc.read)
			tc.close(n, b)

			s := n.Stats()
			checkBalance(t, s)
			if s.Delivered != tc.read || s.Undeliverable != 5-tc.read {
				t.Fatalf("read %d of 5 then closed: stats = %+v, want Delivered %d, Undeliverable %d",
					tc.read, s, tc.read, 5-tc.read)
			}
		})
	}
}

// Many senders, every fault on, and a partition flapping underneath. Mostly
// here for -race; also checks that the counters balance.
func TestConcurrentChaos(t *testing.T) {
	n := NewTest(t, Faults{Drop: 0.2, Dup: 0.2, MaxDelay: 5 * time.Millisecond})
	ids := []proto.NodeID{"coord", "p1", "p2", "p3"}
	eps := open(n, ids...)

	var received atomic.Int64
	var readers sync.WaitGroup
	for _, ep := range eps {
		readers.Add(1)
		go func(ep proto.Transport) {
			defer readers.Done()
			for range ep.Recv() {
				received.Add(1)
			}
		}(ep)
	}

	var senders sync.WaitGroup
	for _, ep := range eps {
		senders.Add(1)
		go func(ep proto.Transport) {
			defer senders.Done()
			for i := 0; i < 300; i++ {
				ep.Send(prep(ids[i%len(ids)], i))
			}
		}(ep)
	}
	senders.Add(1)
	go func() {
		defer senders.Done()
		for i := 0; i < 10; i++ {
			n.Partition(ids[:1], ids[1:])
			time.Sleep(time.Millisecond)
			n.Heal()
		}
	}()
	senders.Wait()

	s := waitIdle(t, n)
	checkBalance(t, s)
	if s.Dropped == 0 || s.Duplicated == 0 {
		t.Fatalf("expected some drops and duplicates: %+v", s)
	}
	deadline := time.Now().Add(2 * time.Second)
	for received.Load() != int64(s.Delivered) {
		if time.Now().After(deadline) {
			t.Fatalf("receivers read %d messages, Delivered = %d", received.Load(), s.Delivered)
		}
		time.Sleep(time.Millisecond)
	}
	for _, ep := range eps {
		ep.Close()
	}
	readers.Wait()
}

// BenchmarkSend measures one Send and delivery on a fault-free network with
// tracing off, so simnet's own overhead stays visible next to 2PC's.
func BenchmarkSend(b *testing.B) {
	n := New(1)
	defer n.Close()
	a := n.Endpoint("a")
	r := n.Endpoint("b")
	go func() {
		for range r.Recv() {
		}
	}()
	m := proto.Message{Type: proto.MsgPrepare, To: "b", Tx: 1, Ops: [][]byte{[]byte("book")}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a.Send(m)
	}
}
