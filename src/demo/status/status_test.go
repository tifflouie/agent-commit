package status

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"p3/agents"
	"p3/coord"
	"p3/harness"
	"p3/memlog"
	"p3/participant"
	"p3/proto"
	"p3/simnet"
)

// ---- states from the logs ----

func appendJSON(t *testing.T, l proto.Log, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(b); err != nil {
		t.Fatal(err)
	}
}

func TestParticipantStatesFromLog(t *testing.T) {
	l := memlog.New()
	appendJSON(t, l, participant.Record{Kind: participant.RecPrepared, Tx: 1, Vote: proto.VoteYes})
	appendJSON(t, l, participant.Record{Kind: participant.RecPrepared, Tx: 2, Vote: proto.VoteNo})
	appendJSON(t, l, participant.Record{Kind: participant.RecPrepared, Tx: 3, Vote: proto.VoteYes})
	appendJSON(t, l, participant.Record{Kind: participant.RecDecision, Tx: 3, Decision: proto.DecisionCommit})
	appendJSON(t, l, participant.Record{Kind: participant.RecDone, Tx: 3})
	appendJSON(t, l, participant.Record{Kind: participant.RecDecision, Tx: 4, Decision: proto.DecisionAbort})
	want := map[proto.TxID]string{1: "voted yes, waiting", 2: "voted no", 3: "committed", 4: "aborted"}
	got := partStates(l)
	for tx, w := range want {
		if got[tx] != w {
			t.Errorf("tx %d: %q, want %q", tx, got[tx], w)
		}
	}
	if len(partStates(nil)) != 0 {
		t.Error("a missing log has states")
	}
}

func TestCoordinatorStatesFromLog(t *testing.T) {
	l := memlog.New()
	appendJSON(t, l, coord.Record{Kind: coord.RecBegin, Tx: 1})
	appendJSON(t, l, coord.Record{Kind: coord.RecBegin, Tx: 2})
	appendJSON(t, l, coord.Record{Kind: coord.RecDecision, Tx: 2, Decision: proto.DecisionCommit})
	appendJSON(t, l, coord.Record{Kind: coord.RecBegin, Tx: 3})
	appendJSON(t, l, coord.Record{Kind: coord.RecDecision, Tx: 3, Decision: proto.DecisionAbort})
	appendJSON(t, l, coord.Record{Kind: coord.RecEnd, Tx: 3})
	want := map[proto.TxID]string{1: "collecting votes", 2: "committed, waiting for acks", 3: "aborted"}
	got := coordStates(l)
	for tx, w := range want {
		if got[tx] != w {
			t.Errorf("tx %d: %q, want %q", tx, got[tx], w)
		}
	}
}

// ---- a cluster behind the page ----

type rig struct {
	t   *testing.T
	cl  *harness.Cluster
	ag  map[proto.NodeID]*agents.Agent
	srv *httptest.Server
}

// newRig starts the three agents on a cluster, with cooperative termination
// on, and the status page in front of it. Each tweak changes the config.
func newRig(t *testing.T, tweaks ...func(*proto.Config)) *rig {
	seed := simnet.Seed(t)
	ag := map[proto.NodeID]*agents.Agent{"p1": agents.Flight(seed), "p2": agents.Hotel(seed), "p3": agents.Calendar(seed)}
	handlers := make(map[proto.NodeID]proto.Handler)
	for p, a := range ag {
		handlers[p] = a
	}
	cfg := harness.DefaultConfig
	cfg.TermTimeout = 2 * cfg.PrepareTimeout
	for _, f := range tweaks {
		f(&cfg)
	}
	cl, err := harness.Start(t, harness.Options{Seed: seed, Config: cfg, Handlers: handlers})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(cl, ag).Handler())
	t.Cleanup(srv.Close)
	return &rig{t: t, cl: cl, ag: ag, srv: srv}
}

func (r *rig) do(method, path string) (int, string) {
	r.t.Helper()
	req, err := http.NewRequest(method, r.srv.URL+path, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		r.t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

func (r *rig) state() State {
	r.t.Helper()
	code, body := r.do(http.MethodGet, "/api/state")
	if code != http.StatusOK {
		r.t.Fatalf("GET /api/state = %d", code)
	}
	var st State
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		r.t.Fatalf("bad state: %v", err)
	}
	return st
}

func (r *rig) book(scenario string) {
	r.t.Helper()
	if code, body := r.do(http.MethodPost, "/api/trip?scenario="+scenario); code != http.StatusOK {
		r.t.Fatalf("POST %s = %d: %s", scenario, code, body)
	}
}

// waitFor polls the state until ok accepts it.
func (r *rig) waitFor(what string, ok func(State) bool) State {
	r.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		st := r.state()
		if ok(st) {
			return st
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("never saw %s; last state %+v", what, st)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// legs reports whether every agent's leg of the newest trip is in state s.
func legs(st State, s string) bool {
	if len(st.Trips) == 0 || len(st.Trips[0].Legs) != 3 {
		return false
	}
	for _, l := range st.Trips[0].Legs {
		if l.State != s {
			return false
		}
	}
	return true
}

func node(st State, id proto.NodeID) Node {
	for _, n := range st.Nodes {
		if n.ID == id {
			return n
		}
	}
	return Node{}
}

// ---- trips ----

// A trip commits everywhere; the page shows each agent's pick and its booking.
func TestTripCommits(t *testing.T) {
	r := newRig(t)
	r.book("trip")
	st := r.waitFor("the trip committed on every agent", func(st State) bool {
		return st.Trips[0].Outcome == "committed" && legs(st, "committed") && st.Trips[0].Coord == "committed"
	})
	tr := st.Trips[0]
	for p, leg := range tr.Legs {
		pick, _ := r.ag[p].Choose(tr.Tx, [][]byte{[]byte(leg.Request)})
		if leg.Pick != string(pick[0]) {
			t.Errorf("%s: page shows pick %q, agent picked %q", p, leg.Pick, pick[0])
		}
		booked := 0
		for _, o := range node(st, p).Options {
			booked += o.Booked
			if o.ID == pick[0] && o.Booked != 1 {
				t.Errorf("%s: %q shows %d booked, want 1", p, o.ID, o.Booked)
			}
		}
		if booked != 1 {
			t.Errorf("%s: page shows %d bookings in all, want 1", p, booked)
		}
	}
	if st.Busy {
		t.Error("still busy after the trip finished")
	}
}

// The sold-out hotel votes no and the whole trip aborts: nothing is booked
// or held anywhere.
func TestSoldOutTripAborts(t *testing.T) {
	r := newRig(t)
	r.book("soldout")
	st := r.waitFor("the trip aborted on every agent", func(st State) bool {
		tr := st.Trips[0]
		return tr.Outcome == "aborted" && tr.Legs["p2"].State == "voted no" &&
			tr.Legs["p1"].State == "aborted" && tr.Legs["p3"].State == "aborted"
	})
	if !strings.Contains(st.Trips[0].Reason, "p2") {
		t.Errorf("reason %q doesn't name the hotel agent", st.Trips[0].Reason)
	}
	for _, n := range st.Nodes {
		for _, o := range n.Options {
			if o.Booked != 0 || o.Held != 0 {
				t.Errorf("%s: %q booked %d, held %d after the abort", n.ID, o.ID, o.Booked, o.Held)
			}
		}
	}
}

// The coordinator crashes after telling only the flight agent. The page
// shows it down, the flight committed, and a new trip refused. The hotel and
// calendar agents wait: until the coordinator restarts, or, with cooperative
// termination (#14), until they ask the flight agent. This test passes
// either way: after the restart, every agent and the coordinator show the
// commit.
func TestCoordinatorCrashMidTrip(t *testing.T) {
	r := newRig(t)
	r.book("coordcrash")
	st := r.waitFor("the crash, with the flight committed", func(st State) bool {
		return st.Trips[0].Outcome == "coordinator crashed" && st.Trips[0].Legs["p1"].State == "committed"
	})
	if node(st, harness.CoordID).Up {
		t.Error("the coordinator shows as up after crashing")
	}
	for _, p := range []proto.NodeID{"p2", "p3"} {
		if s := st.Trips[0].Legs[p].State; s != "voted yes, waiting" && s != "committed" {
			t.Errorf("%s shows %q; it voted yes, so it waits or has learned the commit", p, s)
		}
	}
	if code, _ := r.do(http.MethodPost, "/api/trip?scenario=trip"); code != http.StatusOK {
		t.Fatalf("POST trip with the coordinator down = %d, want 200 (recorded as failed)", code)
	}
	st = r.waitFor("the trip refused", func(st State) bool { return st.Trips[0].Outcome == "failed" })
	if st.Trips[0].Reason != "the coordinator is down" {
		t.Errorf("reason = %q", st.Trips[0].Reason)
	}
	if err := r.cl.Restart(harness.CoordID); err != nil { // what the crash controls' Restart does
		t.Fatal(err)
	}
	r.waitFor("every agent and the coordinator committed the crashed trip", func(st State) bool {
		tr := st.Trips[1]
		return tr.Coord == "committed" && node(st, harness.CoordID).Up && tr.Legs["p1"].State == "committed" &&
			tr.Legs["p2"].State == "committed" && tr.Legs["p3"].State == "committed"
	})
}

// The crash controls kill the coordinator during the crash trip, before it
// reaches the crash point. The trip shows it killed, not crashed, and the
// point doesn't stay armed: the restarted coordinator aborts the trip
// without crashing, and the next trip commits.
func TestCoordinatorKilledBeforeCrashPoint(t *testing.T) {
	r := newRig(t, func(c *proto.Config) { c.PrepareTimeout, c.TermTimeout = time.Minute, 2*time.Minute })
	if err := r.cl.Kill("p2"); err != nil { // so the coordinator waits for p2's vote
		t.Fatal(err)
	}
	r.book("coordcrash")
	r.waitFor("the flight and calendar waiting on p2's vote", func(st State) bool {
		tr := st.Trips[0]
		return tr.Coord == "collecting votes" && tr.Legs["p1"].State == "voted yes, waiting" && tr.Legs["p3"].State == "voted yes, waiting"
	})
	if err := r.cl.Kill(harness.CoordID); err != nil {
		t.Fatal(err)
	}
	st := r.waitFor("the trip ended", func(st State) bool { return !st.Busy })
	if tr := st.Trips[0]; tr.Outcome != "coordinator killed" {
		t.Fatalf("trip = %+v; want outcome %q", tr, "coordinator killed")
	}
	for _, id := range []proto.NodeID{"p2", harness.CoordID} {
		if err := r.cl.Restart(id); err != nil {
			t.Fatal(err)
		}
	}
	r.waitFor("the restarted coordinator aborted the trip", func(st State) bool {
		tr := st.Trips[0]
		return node(st, harness.CoordID).Up && tr.Coord == "aborted" &&
			tr.Legs["p1"].State == "aborted" && tr.Legs["p3"].State == "aborted"
	})
	r.book("trip")
	st = r.waitFor("the next trip ended", func(st State) bool { return len(st.Trips) == 2 && !st.Busy })
	if tr := st.Trips[0]; tr.Outcome != "committed" || !node(st, harness.CoordID).Up {
		t.Fatalf("next trip = %+v, coordinator up %v; want committed, coordinator up", tr, node(st, harness.CoordID).Up)
	}
}

// A killed coordinator (the crash controls' Kill) is gone from the cluster,
// not just stopped: a trip is refused cleanly instead of crashing the page.
func TestTripWithCoordinatorKilled(t *testing.T) {
	r := newRig(t)
	if err := r.cl.Kill(harness.CoordID); err != nil {
		t.Fatal(err)
	}
	r.book("trip")
	st := r.waitFor("the trip refused", func(st State) bool { return st.Trips[0].Outcome == "failed" })
	if st.Trips[0].Reason != "the coordinator is down" || st.Trips[0].Tx != 0 {
		t.Fatalf("trip = %+v; want refused before it began", st.Trips[0])
	}
}

// One trip at a time: while one waits on a dead participant, another is
// refused. The waiting trip then aborts on the prepare timeout.
func TestOneTripAtATime(t *testing.T) {
	r := newRig(t)
	if err := r.cl.Kill("p2"); err != nil {
		t.Fatal(err)
	}
	r.book("trip")
	if code, _ := r.do(http.MethodPost, "/api/trip?scenario=trip"); code != http.StatusConflict {
		t.Fatalf("a second trip while one runs = %d, want 409", code)
	}
	st := r.waitFor("the trip aborted", func(st State) bool { return st.Trips[0].Outcome == "aborted" })
	if st.Trips[0].Reason != "prepare timeout" || node(st, "p2").Up {
		t.Fatalf("trip %+v, p2 up %v; want a prepare timeout with p2 down", st.Trips[0], node(st, "p2").Up)
	}
	if len(st.Trips) != 1 {
		t.Fatalf("%d trips recorded, want 1 (the refused one isn't)", len(st.Trips))
	}
}

// Only POST books a trip, and an unknown scenario is refused.
func TestHTTP(t *testing.T) {
	r := newRig(t)
	if code, _ := r.do(http.MethodGet, "/api/trip?scenario=trip"); code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/trip = %d, want 405", code)
	}
	if code, _ := r.do(http.MethodPost, "/api/trip?scenario=teleport"); code != http.StatusBadRequest {
		t.Fatalf("unknown scenario = %d, want 400", code)
	}
	if st := r.state(); len(st.Trips) != 0 || len(st.Nodes) != 4 || st.Nodes[0].ID != harness.CoordID {
		t.Fatalf("state = %+v; want no trips and the coordinator first of 4 nodes", st)
	}
	// Before the first trip, trips is an empty list, not null: the page
	// reads trips.length on every poll.
	if _, body := r.do(http.MethodGet, "/api/state"); !strings.Contains(body, `"trips":[]`) {
		t.Fatalf("state before any trip = %s; want \"trips\":[]", body)
	}
}

// The page itself is served at /.
func TestPageServed(t *testing.T) {
	r := newRig(t)
	code, body := r.do(http.MethodGet, "/")
	if code != http.StatusOK || !strings.Contains(body, "two-phase commit") {
		t.Fatalf("GET / = %d", code)
	}
}
