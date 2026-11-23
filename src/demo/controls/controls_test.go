package controls

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"p3/harness"
	"p3/proto"
)

// The controls run against a real cluster, with no testing.T handed to the
// harness: that is how the demo starts one.

type rig struct {
	t   *testing.T
	cl  *harness.Cluster
	srv *httptest.Server
}

func newRig(t *testing.T) *rig {
	cl, err := harness.Start(nil, harness.Options{Seed: 1, Capacity: map[proto.ResourceID]int{"seat": 5}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	srv := httptest.NewServer(Handler(cl))
	t.Cleanup(srv.Close)
	return &rig{t: t, cl: cl, srv: srv}
}

// call sends one request and returns the status code and, on 200, the node
// states by ID.
func (r *rig) call(method, path string) (int, map[proto.NodeID]Node) {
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
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil
	}
	var nodes []Node
	if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		r.t.Fatalf("%s %s: bad reply: %v", method, path, err)
	}
	if len(nodes) != 4 || nodes[0].ID != harness.CoordID {
		r.t.Fatalf("%s %s: nodes = %+v, want the coordinator first, then p1..p3", method, path, nodes)
	}
	byID := make(map[proto.NodeID]Node)
	for _, n := range nodes {
		byID[n.ID] = n
	}
	return resp.StatusCode, byID
}

// post is call for an action that must succeed.
func (r *rig) post(path string) map[proto.NodeID]Node {
	r.t.Helper()
	code, nodes := r.call(http.MethodPost, path)
	if code != http.StatusOK {
		r.t.Fatalf("POST %s = %d, want 200", path, code)
	}
	return nodes
}

// book books a seat on every participant and reports whether it committed.
func (r *rig) book() bool {
	r.t.Helper()
	c := r.cl.Client()
	tx, err := c.Begin()
	if err != nil {
		r.t.Fatalf("Begin: %v", err)
	}
	for _, p := range r.cl.Parts {
		if err := c.Stage(tx, p, []byte("seat")); err != nil {
			r.t.Fatalf("Stage: %v", err)
		}
	}
	out, err := c.Commit(tx)
	if err != nil {
		r.t.Fatalf("Commit: %v", err)
	}
	return out.Decision == proto.DecisionCommit
}

// Kill takes a participant down for real: the page shows it down and a trip
// that needs it aborts. Restart brings it back and trips commit again.
func TestKillAndRestartParticipant(t *testing.T) {
	r := newRig(t)
	if nodes := r.post("/kill?node=p2"); nodes["p2"].Up || !nodes["p1"].Up || !nodes["coord"].Up {
		t.Fatalf("after killing p2: %+v", nodes)
	}
	if r.cl.Up("p2") {
		t.Fatal("p2 is still running")
	}
	if r.book() {
		t.Fatal("a trip committed with p2 down")
	}
	if nodes := r.post("/restart?node=p2"); !nodes["p2"].Up {
		t.Fatalf("after restarting p2: %+v", nodes)
	}
	if !r.book() {
		t.Fatal("a trip aborted after p2 came back")
	}
}

// The coordinator can be killed and restarted too, and repeating either
// action is harmless.
func TestKillAndRestartCoordinator(t *testing.T) {
	r := newRig(t)
	r.post("/kill?node=coord")
	if nodes := r.post("/kill?node=coord"); nodes["coord"].Up {
		t.Fatalf("after killing the coordinator twice: %+v", nodes)
	}
	r.post("/restart?node=coord")
	if nodes := r.post("/restart?node=coord"); !nodes["coord"].Up {
		t.Fatalf("after restarting the coordinator twice: %+v", nodes)
	}
	if !r.book() {
		t.Fatal("a trip aborted after the coordinator came back")
	}
}

// Restart on a node that is already running leaves it alone: it is the same
// coordinator afterwards, not one that was killed and started again.
func TestRestartLeavesARunningNodeAlone(t *testing.T) {
	r := newRig(t)
	before := r.cl.Coord()
	if nodes := r.post("/restart?node=coord"); !nodes["coord"].Up {
		t.Fatalf("after restarting a running coordinator: %+v", nodes)
	}
	if r.cl.Coord() != before {
		t.Fatal("restart replaced a coordinator that was already running")
	}
	p2 := r.cl.Part("p2")
	r.post("/restart?node=p2")
	if r.cl.Part("p2") != p2 {
		t.Fatal("restart replaced a participant that was already running")
	}
}

// Isolate cuts a node off without stopping it: it stays up, but a trip that
// needs it times out. Heal reconnects everyone.
func TestIsolateAndHeal(t *testing.T) {
	r := newRig(t)
	if nodes := r.post("/isolate?node=p3"); !nodes["p3"].Isolated || !nodes["p3"].Up || nodes["p1"].Isolated {
		t.Fatalf("after isolating p3: %+v", nodes)
	}
	if r.book() {
		t.Fatal("a trip committed with p3 cut off")
	}
	if nodes := r.post("/heal"); nodes["p3"].Isolated {
		t.Fatalf("after heal: %+v", nodes)
	}
	if !r.book() {
		t.Fatal("a trip aborted after the network healed")
	}
}

// GET /nodes reports without changing anything. A GET on an action is
// refused, as is a node the cluster doesn't have.
func TestOnlyPostChangesAnything(t *testing.T) {
	r := newRig(t)
	for _, path := range []string{"/kill?node=p1", "/restart?node=p1", "/isolate?node=p1", "/heal"} {
		if code, _ := r.call(http.MethodGet, path); code != http.StatusMethodNotAllowed {
			t.Fatalf("GET %s = %d, want 405", path, code)
		}
	}
	for _, path := range []string{"/kill?node=p9", "/restart", "/isolate?node="} {
		if code, _ := r.call(http.MethodPost, path); code != http.StatusNotFound {
			t.Fatalf("POST %s = %d, want 404", path, code)
		}
	}
	code, nodes := r.call(http.MethodGet, "/nodes")
	if code != http.StatusOK {
		t.Fatalf("GET /nodes = %d", code)
	}
	for id, n := range nodes {
		if !n.Up || n.Isolated {
			t.Fatalf("%s = %+v after requests that should have changed nothing", id, n)
		}
	}
}
