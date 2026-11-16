package mockbook

import (
	"reflect"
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
