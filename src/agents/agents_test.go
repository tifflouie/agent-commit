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

// Resources is exactly what Prepare holds, so the participant locks the
// options that get booked and nothing else.
func TestResourcesAreWhatPrepareHolds(t *testing.T) {
	a := newAgent(t, "flight", 7, three)
	for tx := proto.TxID(1); tx <= 30; tx++ {
		rs, err := a.Resources(tx, ops("any", "any"))
		if err != nil {
			t.Fatal(err)
		}
		before := map[proto.ResourceID]int{"a": a.Held("a"), "b": a.Held("b"), "c": a.Held("c")}
		if v := a.Prepare(tx, ops("any", "any")); v != proto.VoteYes {
			t.Fatalf("tx %d: Prepare voted %v", tx, v)
		}
		var held []proto.ResourceID
		for _, r := range []proto.ResourceID{"a", "b", "c"} {
			if a.Held(r) > before[r] {
				held = append(held, r)
			}
		}
		if !reflect.DeepEqual(rs, held) {
			t.Fatalf("tx %d: Resources = %v, but Prepare held %v", tx, rs, held)
		}
	}
}

// Commit books the picked option; Abort releases it.
func TestCommitAndAbortThePick(t *testing.T) {
	a := newAgent(t, "hotel", 3, three)
	p1 := choose(t, a, 1, "any")[0]
	a.Prepare(1, ops("any"))
	a.Commit(1)
	if a.Bookings(p1) != 1 || a.Held(p1) != 0 {
		t.Fatalf("after Commit: %q booked %d, held %d; want 1, 0", p1, a.Bookings(p1), a.Held(p1))
	}
	p2 := choose(t, a, 2, "any")[0]
	booked := a.Bookings(p2)
	a.Prepare(2, ops("any"))
	a.Abort(2)
	if a.Bookings(p2) != booked || a.Held(p2) != 0 {
		t.Fatalf("after Abort: %q booked %d, held %d; want %d, 0", p2, a.Bookings(p2), a.Held(p2), booked)
	}
}

// A sold-out pick votes no and holds nothing; the agent doesn't quietly
// switch to another option.
func TestSoldOutPickVotesNo(t *testing.T) {
	a := newAgent(t, "hotel", 1, Catalog{
		Stock:    map[proto.ResourceID]int{"full": 0, "free": 5},
		Requests: map[string][]proto.ResourceID{"full only": {"full"}, "free only": {"free"}},
	})
	if rs, err := a.Resources(1, ops("full only")); err != nil || !reflect.DeepEqual(rs, []proto.ResourceID{"full"}) {
		t.Fatalf("Resources = %v, %v; want [full]", rs, err)
	}
	if v := a.Prepare(1, ops("free only", "full only")); v != proto.VoteNo {
		t.Fatalf("Prepare with a sold-out pick voted %v, want no", v)
	}
	if a.Held("free") != 0 {
		t.Fatal("a no vote left a hold on the free option")
	}
}

// A request the agent doesn't know is an error in Resources and a no vote in
// Prepare.
func TestUnknownRequest(t *testing.T) {
	a := newAgent(t, "calendar", 1, three)
	if _, err := a.Resources(1, ops("any", "teleport")); err == nil {
		t.Fatal("Resources accepted an unknown request")
	}
	if v := a.Prepare(1, ops("any", "teleport")); v != proto.VoteNo {
		t.Fatalf("Prepare voted %v for an unknown request, want no", v)
	}
	for _, r := range []proto.ResourceID{"a", "b", "c"} {
		if a.Held(r) != 0 {
			t.Fatalf("%q held after a no vote", r)
		}
	}
}

// The demo's agents build, understand their requests, and the sold-out hotel
// always votes no.
func TestScriptedAgents(t *testing.T) {
	for _, c := range []struct {
		a    *Agent
		reqs []string
	}{
		{Flight(1), []string{FlightPITSFO}},
		{Hotel(1), []string{HotelSF, HotelSoldOut}},
		{Calendar(1), []string{MeetingDec4}},
	} {
		for _, r := range c.reqs {
			if _, err := c.a.Resources(1, ops(r)); err != nil {
				t.Errorf("%s: %v", c.a.Name(), err)
			}
		}
	}
	h := Hotel(1)
	for tx := proto.TxID(1); tx <= 5; tx++ {
		if v := h.Prepare(tx, ops(HotelSoldOut)); v != proto.VoteNo {
			t.Fatalf("tx %d: the sold-out hotel voted %v", tx, v)
		}
	}
}

// Options and Stock describe the catalog, for the status page, and don't
// change as things get booked.
func TestOptionsAndStock(t *testing.T) {
	c := Catalog{
		Stock:    map[proto.ResourceID]int{"b": 2, "a": 1},
		Requests: map[string][]proto.ResourceID{"any": {"a", "b"}},
	}
	a := newAgent(t, "hotel", 1, c)
	c.Stock["a"] = 99 // the caller's map isn't the agent's
	if got := a.Options(); !reflect.DeepEqual(got, []proto.ResourceID{"a", "b"}) {
		t.Fatalf("Options = %v, want [a b]", got)
	}
	a.Prepare(1, ops("any"))
	a.Commit(1)
	if a.Stock("a") != 1 || a.Stock("b") != 2 {
		t.Fatalf("Stock = %d, %d; want 1, 2", a.Stock("a"), a.Stock("b"))
	}
}
