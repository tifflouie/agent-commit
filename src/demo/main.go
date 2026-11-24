// Command demo runs the trip-booking demo: a cluster of a coordinator and
// the three scripted agents (p1 flight, p2 hotel, p3 calendar), and the
// status page on localhost, with the crash controls (demo/controls) under
// /control/. Owner: Tiffany.
//
//	go run ./demo                 # then open http://127.0.0.1:8440
//	go run ./demo -term 0         # cooperative termination off
//
// The timeouts are slower than the tests' so each step is visible: a
// participant whose coordinator crashed shows as waiting for -term before
// it asks its peers.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"p3/agents"
	"p3/demo/controls"
	"p3/demo/status"
	"p3/harness"
	"p3/proto"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8440", "where to serve the page; keep it on localhost, the controls can kill nodes")
	// The agents' picks depend only on the seed and the transaction, so a
	// seed replays the same demo. With 3, booking a trip, the sold-out hotel
	// and the coordinator crash, in that order, gives commit, abort, and a
	// crash trip that commits.
	seed := flag.Int64("seed", 3, "seed for the network and the agents' picks")
	term := flag.Duration("term", 3*time.Second, "TermTimeout: how long an in-doubt participant waits before asking its peers (0 turns that off)")
	flag.Parse()

	cfg := proto.Config{
		PrepareTimeout: time.Second,
		Tp:             time.Second,
		ResendInterval: 100 * time.Millisecond,
		TermTimeout:    *term,
	}
	ag := map[proto.NodeID]*agents.Agent{
		"p1": agents.Flight(*seed),
		"p2": agents.Hotel(*seed),
		"p3": agents.Calendar(*seed),
	}
	handlers := make(map[proto.NodeID]proto.Handler)
	for p, a := range ag {
		handlers[p] = a
	}
	cl, err := harness.Start(nil, harness.Options{Seed: *seed, Config: cfg, Handlers: handlers})
	if err != nil {
		log.Fatal(err) // participant.New refuses a TermTimeout that isn't longer than PrepareTimeout
	}

	log.Printf("demo: open http://%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, handler(cl, ag)))
}

// handler is everything the demo serves: the status page at /, and the crash
// controls (Su, demo/controls) under /control/. The page finds the controls
// with GET /control/nodes and shows Kill, Restart and Isolate on each card,
// plus Heal.
func handler(cl *harness.Cluster, ag map[proto.NodeID]*agents.Agent) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", status.New(cl, ag).Handler())
	mux.Handle("/control/", http.StripPrefix("/control", controls.Handler(cl)))
	return mux
}
