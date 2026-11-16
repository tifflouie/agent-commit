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
