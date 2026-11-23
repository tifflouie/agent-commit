package agents

import (
	"reflect"
	"testing"
	"time"

	"p3/harness"
	"p3/proto"
	"p3/simnet"
)

// Full trips on a cluster whose participants are the three scripted agents:
// p1 books the flight, p2 the hotel, p3 the meeting.

const wait = 2 * time.Second

type cluster struct {
	*harness.Cluster
	agents map[proto.NodeID]*Agent
}

func startTrips(t *testing.T, seed int64) *cluster {
	t.Helper()
	agents := map[proto.NodeID]*Agent{"p1": Flight(seed), "p2": Hotel(seed), "p3": Calendar(seed)}
	handlers := make(map[proto.NodeID]proto.Handler)
	for p, a := range agents {
		handlers[p] = a
	}
	cl, err := harness.Start(t, harness.Options{Seed: seed, Handlers: handlers})
	if err != nil {
		t.Fatal(err)
	}
	return &cluster{Cluster: cl, agents: agents}
}

// trip books a flight, a hotel and a meeting as one transaction, and waits
// until every agent has the outcome Commit returned.
func (c *cluster) trip(t *testing.T, hotel string) (proto.TxID, proto.Outcome) {
	t.Helper()
	cl := c.Client()
	tx, err := cl.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for p, req := range map[proto.NodeID]string{"p1": FlightPITSFO, "p2": hotel, "p3": MeetingDec4} {
		if err := cl.Stage(tx, p, []byte(req)); err != nil {
			t.Fatal(err)
		}
	}
	out, err := cl.Commit(tx)
	if err != nil {
		t.Fatal(err)
	}
	d, err := c.WaitOutcome(tx, c.Parts, wait)
	if err != nil {
		t.Fatal(err)
	}
	if d != out.Decision {
		t.Fatalf("tx %d: Commit returned %v but the agents reached %v", tx, out.Decision, d)
	}
	return tx, out
}

// booked is every option an agent has booked, with how many.
func booked(a *Agent, opts ...proto.ResourceID) map[proto.ResourceID]int {
	m := make(map[proto.ResourceID]int)
	for _, o := range opts {
		if n := a.Bookings(o); n > 0 {
			m[o] = n
		}
	}
	return m
}

var allOptions = map[proto.NodeID][]proto.ResourceID{
	"p1": {"Flight 210, 07:05", "Flight 44, 11:40", "Flight 9, 16:15"},
	"p2": {"Harbor View Hotel", "Union Street Inn", "The Summit"},
	"p3": {"Dec 4, 13:00", "Dec 4, 14:30", "Dec 4, 16:00"},
}

// A trip commits on all three agents, and each books the option it picked.
func TestTripBooksEachAgentsPick(t *testing.T) {
	c := startTrips(t, simnet.Seed(t))
	tx, out := c.trip(t, HotelSF)
	if out.Decision != proto.DecisionCommit {
		t.Fatalf("trip = %+v, want commit", out)
	}
	for p, req := range map[proto.NodeID]string{"p1": FlightPITSFO, "p2": HotelSF, "p3": MeetingDec4} {
		a := c.agents[p]
		pick, err := a.Choose(tx, [][]byte{[]byte(req)})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := booked(a, allOptions[p]...), map[proto.ResourceID]int{pick[0]: 1}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s booked %v, want %v", a.Name(), got, want)
		}
	}
}

// A sold-out hotel aborts the whole trip: the flight and the meeting, which
// were available, are released too.
func TestSoldOutHotelAbortsTheTrip(t *testing.T) {
	c := startTrips(t, simnet.Seed(t))
	_, out := c.trip(t, HotelSoldOut)
	if out.Decision != proto.DecisionAbort {
		t.Fatalf("trip = %+v, want abort", out)
	}
	for p, a := range c.agents {
		for _, o := range allOptions[p] {
			if a.Bookings(o) != 0 || a.Held(o) != 0 {
				t.Errorf("%s: %q booked %d, held %d after the abort", a.Name(), o, a.Bookings(o), a.Held(o))
			}
		}
	}
}

// Trips until the calendar fills: a meeting slot is never booked twice, and
// a trip whose meeting picks a taken slot aborts.
func TestCalendarNeverDoubleBooks(t *testing.T) {
	c := startTrips(t, simnet.Seed(t))
	commits := 0
	for i := 0; i < 8; i++ {
		if _, out := c.trip(t, HotelSF); out.Decision == proto.DecisionCommit {
			commits++
		}
	}
	cal := c.agents["p3"]
	for _, slot := range allOptions["p3"] {
		if n := cal.Bookings(slot); n > 1 {
			t.Fatalf("%q booked %d times", slot, n)
		}
	}
	if commits == 0 || commits > 3 {
		t.Fatalf("%d of 8 trips committed, want 1 to 3 (three meeting slots)", commits)
	}
}

// Replaying with the same seed books the same options, trip for trip.
func TestSameSeedReplaysTheSameTrips(t *testing.T) {
	seed := simnet.Seed(t)
	run := func() []map[proto.ResourceID]int {
		c := startTrips(t, seed)
		var after []map[proto.ResourceID]int
		for i := 0; i < 5; i++ {
			c.trip(t, HotelSF)
			snap := make(map[proto.ResourceID]int)
			for p, a := range c.agents {
				for o, n := range booked(a, allOptions[p]...) {
					snap[o] = n
				}
			}
			after = append(after, snap)
		}
		c.Close()
		return after
	}
	if first, second := run(), run(); !reflect.DeepEqual(first, second) {
		t.Fatalf("same seed, different bookings:\n first %v\nsecond %v", first, second)
	}
}
