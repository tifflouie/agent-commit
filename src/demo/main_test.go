package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"p3/agents"
	"p3/demo/controls"
	"p3/demo/status"
	"p3/harness"
	"p3/proto"
)

// The demo serves the status page and the crash controls together, and they
// act on the same cluster: the page shows its Kill, Restart and Isolate
// buttons only if GET /control/nodes answers, and a node killed through the
// controls shows as down in the page's state.
func TestPageAndControlsShareACluster(t *testing.T) {
	ag := map[proto.NodeID]*agents.Agent{"p1": agents.Flight(1), "p2": agents.Hotel(1), "p3": agents.Calendar(1)}
	handlers := make(map[proto.NodeID]proto.Handler)
	for p, a := range ag {
		handlers[p] = a
	}
	cl, err := harness.Start(t, harness.Options{Seed: 1, Handlers: handlers})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler(cl, ag))
	t.Cleanup(srv.Close)

	get := func(path string, v any) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
		if v != nil {
			if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
				t.Fatalf("GET %s: %v", path, err)
			}
		}
	}
	up := func(nodes []status.Node, id proto.NodeID) bool {
		for _, n := range nodes {
			if n.ID == id {
				return n.Up
			}
		}
		t.Fatalf("the page's state has no node %s", id)
		return false
	}

	get("/", nil)
	var nodes []controls.Node
	get("/control/nodes", &nodes)
	if len(nodes) != 4 {
		t.Fatalf("the controls list %d nodes, want the coordinator and three agents", len(nodes))
	}

	resp, err := http.Post(srv.URL+"/control/kill?node=p2", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /control/kill?node=p2 = %d, want 200", resp.StatusCode)
	}
	var st status.State
	get("/api/state", &st)
	if up(st.Nodes, "p2") || !up(st.Nodes, "p1") {
		t.Fatalf("after killing p2 through the controls, the page shows p2 up=%v, p1 up=%v", up(st.Nodes, "p2"), up(st.Nodes, "p1"))
	}
}
