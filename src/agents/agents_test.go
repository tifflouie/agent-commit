package agents

import (
	"reflect"
	"testing"

	"p3/proto"
)

// three is a catalog with one request and three options, with room for
// every test transaction.
var three = Catalog{
	Stock:    map[proto.ResourceID]int{"a": 100, "b": 100, "c": 100},
	Requests: map[string][]proto.ResourceID{"any": {"a", "b", "c"}},
}

func newAgent(t *testing.T, name string, seed int64, c Catalog) *Agent {
	t.Helper()
	a, err := New(name, seed, c)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func ops(reqs ...string) [][]byte {
	out := make([][]byte, len(reqs))
	for i, r := range reqs {
		out[i] = []byte(r)
	}
	return out
}

func choose(t *testing.T, a *Agent, tx proto.TxID, reqs ...string) []proto.ResourceID {
	t.Helper()
	picks, err := a.Choose(tx, ops(reqs...))
	if err != nil {
		t.Fatal(err)
	}
	return picks
}

func TestNewRejectsBadCatalogs(t *testing.T) {
	for name, c := range map[string]Catalog{
		"no requests":     {Stock: map[proto.ResourceID]int{"a": 1}},
		"no options":      {Stock: map[proto.ResourceID]int{"a": 1}, Requests: map[string][]proto.ResourceID{"any": {}}},
		"option no stock": {Stock: map[proto.ResourceID]int{"a": 1}, Requests: map[string][]proto.ResourceID{"any": {"a", "b"}}},
	} {
		if _, err := New("x", 1, c); err == nil {
			t.Errorf("%s: New succeeded, want an error", name)
		}
	}
}

// The pick depends only on the seed, the agent and the transaction: a second
// agent built the same way (a replay of the run) picks the same, and so does
// the same agent asked again (Resources, then Prepare, then a retried
// Prepare after a crash).
func TestSameSeedSamePicks(t *testing.T) {
	a := newAgent(t, "hotel", 42, three)
	b := newAgent(t, "hotel", 42, three)
	for tx := proto.TxID(1); tx <= 50; tx++ {
		first := choose(t, a, tx, "any", "any")
		if again := choose(t, a, tx, "any", "any"); !reflect.DeepEqual(again, first) {
			t.Fatalf("tx %d: picked %v, then %v", tx, first, again)
		}
		if replay := choose(t, b, tx, "any", "any"); !reflect.DeepEqual(replay, first) {
			t.Fatalf("tx %d: picked %v, but a replay with the same seed picked %v", tx, first, replay)
		}
	}
}

// Across transactions every option gets picked, and a different seed, or a
// different agent in the same trip, picks differently.
func TestPicksVary(t *testing.T) {
	a := newAgent(t, "hotel", 42, three)
	other := newAgent(t, "hotel", 43, three)
	sibling := newAgent(t, "flight", 42, three)
	seen := make(map[proto.ResourceID]bool)
	diffSeed, diffAgent := false, false
	for tx := proto.TxID(1); tx <= 50; tx++ {
		p := choose(t, a, tx, "any")[0]
		seen[p] = true
		diffSeed = diffSeed || choose(t, other, tx, "any")[0] != p
		diffAgent = diffAgent || choose(t, sibling, tx, "any")[0] != p
	}
	if len(seen) != 3 {
		t.Errorf("50 transactions only ever picked %v", seen)
	}
	if !diffSeed {
		t.Error("seeds 42 and 43 picked the same option for 50 transactions")
	}
	if !diffAgent {
		t.Error("two agents in the same run picked in lockstep for 50 transactions")
	}
}
