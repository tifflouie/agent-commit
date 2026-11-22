package mockbook

import (
	"reflect"
	"sync"
	"testing"

	"p3/proto"
)

func ops(names ...string) [][]byte {
	out := make([][]byte, len(names))
	for i, n := range names {
		out[i] = []byte(n)
	}
	return out
}

func TestResourcesAreDistinctAndSorted(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 2, "room": 1})
	got, err := s.Resources(1, ops("seat", "room", "seat"))
	if err != nil {
		t.Fatal(err)
	}
	if want := []proto.ResourceID{"room", "seat"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Resources = %v, want %v", got, want)
	}
	if _, err := s.Resources(2, ops("spaceship")); err == nil {
		t.Fatal("unknown resource: want an error")
	}
}

func TestCommitBooksOnceEvenWhenRepeated(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 1})
	if v := s.Prepare(1, ops("seat")); v != proto.VoteYes {
		t.Fatalf("Prepare = %v, want yes", v)
	}
	if s.Bookings("seat") != 0 {
		t.Fatal("booked before Commit")
	}
	for i := 0; i < 3; i++ {
		if err := s.Commit(1); err != nil {
			t.Fatalf("Commit #%d: %v", i+1, err)
		}
	}
	if got := s.Bookings("seat"); got != 1 {
		t.Fatalf("Bookings = %d after repeated Commit, want 1", got)
	}
}

func TestNoUnitsMeansVoteNo(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 0, "room": 1})
	if v := s.Prepare(1, ops("room", "seat")); v != proto.VoteNo {
		t.Fatalf("Prepare = %v, want no", v)
	}
	// The no vote placed no hold, so the room is still free.
	if v := s.Prepare(2, ops("room")); v != proto.VoteYes {
		t.Fatalf("Prepare for the free room = %v, want yes", v)
	}
}

func TestHoldBlocksOthersUntilAbort(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 1})
	if v := s.Prepare(1, ops("seat")); v != proto.VoteYes {
		t.Fatal("tx 1 should get the seat")
	}
	if v := s.Prepare(2, ops("seat")); v != proto.VoteNo {
		t.Fatal("tx 2 should be refused while tx 1 holds the seat")
	}
	if err := s.Abort(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Abort(1); err != nil {
		t.Fatalf("repeated Abort: %v", err)
	}
	if v := s.Prepare(3, ops("seat")); v != proto.VoteYes {
		t.Fatal("seat should be free after tx 1 aborted")
	}
}

func TestMultipleUnitsOfOneResource(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 2})
	if v := s.Prepare(1, ops("seat", "seat", "seat")); v != proto.VoteNo {
		t.Fatal("3 seats out of 2: want no")
	}
	if v := s.Prepare(2, ops("seat", "seat")); v != proto.VoteYes {
		t.Fatal("2 seats out of 2: want yes")
	}
	s.Commit(2)
	if got := s.Bookings("seat"); got != 2 {
		t.Fatalf("Bookings = %d, want 2", got)
	}
}

func TestRepeatedPrepareRepeatsAnswer(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 1})
	s.Prepare(1, ops("seat"))
	if v := s.Prepare(1, ops("seat")); v != proto.VoteYes {
		t.Fatal("repeated Prepare of a held tx should vote yes again")
	}
	s.Commit(1)
	if got := s.Bookings("seat"); got != 1 {
		t.Fatalf("repeated Prepare double-held: Bookings = %d", got)
	}
	s.Abort(2)
	if v := s.Prepare(2, ops("seat")); v != proto.VoteNo {
		t.Fatal("Prepare after Abort should vote no")
	}
}

func TestProtocolBugsAreErrors(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 1})
	if err := s.Commit(1); err == nil {
		t.Fatal("Commit of a never-prepared tx: want an error")
	}
	s.Prepare(2, ops("seat"))
	s.Abort(2)
	if err := s.Commit(2); err == nil {
		t.Fatal("Commit after Abort: want an error")
	}
	s.Prepare(3, ops("seat"))
	s.Commit(3)
	if err := s.Abort(3); err == nil {
		t.Fatal("Abort after Commit: want an error")
	}
}

func TestConcurrentPreparesNeverOverbook(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 5})
	var wg sync.WaitGroup
	for tx := proto.TxID(1); tx <= 50; tx++ {
		wg.Add(1)
		go func(tx proto.TxID) {
			defer wg.Done()
			if s.Prepare(tx, ops("seat")) == proto.VoteYes {
				s.Commit(tx)
			}
		}(tx)
	}
	wg.Wait()
	if got := s.Bookings("seat"); got != 5 {
		t.Fatalf("Bookings = %d with capacity 5, want exactly 5", got)
	}
}

func TestRepeatedPrepareAfterNoStaysNo(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 1})
	s.Prepare(1, ops("seat")) // tx 1 holds the only seat
	if v := s.Prepare(2, ops("seat")); v != proto.VoteNo {
		t.Fatal("tx 2 should be refused while tx 1 holds the seat")
	}
	if err := s.Abort(1); err != nil { // the seat is free again
		t.Fatal(err)
	}
	if v := s.Prepare(2, ops("seat")); v != proto.VoteNo {
		t.Fatal("a repeated Prepare must repeat the earlier no")
	}
}

func TestRepeatedPrepareHoldsOnce(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 2})
	s.Prepare(1, ops("seat"))
	s.Prepare(1, ops("seat")) // a repeat must not hold a second seat
	if v := s.Prepare(2, ops("seat")); v != proto.VoteYes {
		t.Fatal("tx 1's repeated Prepare held a second seat")
	}
}

// Held counts units on hold until each transaction commits or aborts.
func TestHeldTracksHolds(t *testing.T) {
	s := New(map[proto.ResourceID]int{"seat": 2})
	s.Prepare(1, ops("seat"))
	s.Prepare(2, ops("seat"))
	if h := s.Held("seat"); h != 2 {
		t.Fatalf("Held = %d after two Prepares, want 2", h)
	}
	s.Commit(1)
	s.Abort(2)
	if h := s.Held("seat"); h != 0 {
		t.Fatalf("Held = %d after Commit and Abort, want 0", h)
	}
	if b := s.Bookings("seat"); b != 1 {
		t.Fatalf("Bookings = %d, want 1", b)
	}
}
