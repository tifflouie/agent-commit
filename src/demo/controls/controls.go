// Package controls is the demo's crash controls: HTTP endpoints that kill and
// restart any node, and cut a node off from the others or heal the network,
// through the harness's Kill, Restart, Isolate and Heal. Owner: Su.
//
// The status page mounts Handler and points its buttons at it:
//
//	mux.Handle("/control/", http.StripPrefix("/control", controls.Handler(cl)))
//
//	POST /kill?node=p2      stop the node; its memory is lost, its log survives
//	POST /restart?node=p2   start a stopped node from its log (recovery runs first)
//	POST /isolate?node=p2   drop all traffic between the node and everyone else
//	POST /heal              remove every partition
//	GET  /nodes             the state of every node, without changing anything
//
// Every endpoint answers with the state of every node as JSON, coordinator
// first, so the page can redraw from the reply:
//
//	[{"id":"coord","up":true,"isolated":false},{"id":"p1","up":false,"isolated":false}, ...]
//
// A node name the cluster doesn't have gets 404, and a GET on an action gets
// 405, so a page reload or a link preview can never kill a node.
//
// Repeating an action changes nothing. In particular /restart leaves a node
// that is already running alone, where the harness's own Restart would kill
// it first: a second click on the page must not crash a healthy node. To
// crash and recover a node, kill it, then restart it.
package controls

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"p3/harness"
	"p3/proto"
)

// Node is one node's state as the status page shows it.
type Node struct {
	ID       proto.NodeID `json:"id"`
	Up       bool         `json:"up"`       // running: not killed, and not stopped at a crash point
	Isolated bool         `json:"isolated"` // cut off from every other node until Heal
}

type controls struct {
	cl    *harness.Cluster
	nodes []proto.NodeID // coordinator first, then participants in cluster order

	// mu makes one action finish before the next starts: two clicks on
	// Restart must not start the same node twice. It also guards isolated.
	mu       sync.Mutex
	isolated map[proto.NodeID]bool
}

// Handler returns the crash controls for cl.
func Handler(cl *harness.Cluster) http.Handler {
	c := &controls{
		cl:       cl,
		nodes:    append([]proto.NodeID{harness.CoordID}, cl.Parts...),
		isolated: make(map[proto.NodeID]bool),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /kill", c.onNode(func(id proto.NodeID) error { return cl.Kill(id) }))
	mux.HandleFunc("POST /restart", c.onNode(func(id proto.NodeID) error {
		if cl.Up(id) {
			return nil // already running; cl.Restart would kill it first
		}
		return cl.Restart(id)
	}))
	mux.HandleFunc("POST /isolate", c.onNode(func(id proto.NodeID) error {
		cl.Isolate(id)
		c.isolated[id] = true
		return nil
	}))
	mux.HandleFunc("POST /heal", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		cl.Heal()
		clear(c.isolated)
		c.reply(w)
	})
	mux.HandleFunc("GET /nodes", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.reply(w)
	})
	return mux
}

// onNode wraps an action on the node named by ?node=.
func (c *controls) onNode(act func(id proto.NodeID) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := proto.NodeID(r.URL.Query().Get("node"))
		if !c.has(id) {
			http.Error(w, fmt.Sprintf("unknown node %q", id), http.StatusNotFound)
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if err := act(id); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		c.reply(w)
	}
}

func (c *controls) has(id proto.NodeID) bool {
	for _, n := range c.nodes {
		if n == id {
			return true
		}
	}
	return false
}

// reply writes every node's state. Called with c.mu held.
func (c *controls) reply(w http.ResponseWriter) {
	out := make([]Node, 0, len(c.nodes))
	for _, id := range c.nodes {
		out = append(out, Node{ID: id, Up: c.cl.Up(id), Isolated: c.isolated[id]})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
