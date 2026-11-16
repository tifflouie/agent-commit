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
