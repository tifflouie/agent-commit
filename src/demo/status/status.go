// Package status is the demo's status page: a web page that books trips
// through the three scripted agents and shows, for every trip, what each
// node has logged about it. Owner: Tiffany.
//
//	GET  /            the page
//	GET  /api/state   every node and every trip, as JSON; the page polls it
//	POST /api/trip?scenario=trip|soldout|coordcrash
//	                  book a trip; one runs at a time
//
// What a node shows for a trip comes from its log, so the page shows what
// would survive a crash, not just what is in memory: a participant has voted
// yes and is waiting, voted no, committed or aborted; the coordinator is
// collecting votes, has decided and is waiting for acks, or is done.
//
// The crash controls (demo/controls, Su) mount next to this under /control/.
// The page finds them with GET /control/nodes and shows their buttons only
// when they are there.
package status

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"p3/agents"
	"p3/coord"
	"p3/crash"
	"p3/harness"
	"p3/participant"
	"p3/proto"
)

// Server is the status page for one cluster.
type Server struct {
	cl     *harness.Cluster
	agents map[proto.NodeID]*agents.Agent // by participant

	mu    sync.Mutex
	trips []*trip
	busy  bool // a trip is running
}

// New returns the status page for cl, whose participants run the agents in
// ag (p1 the flight agent, and so on).
func New(cl *harness.Cluster, ag map[proto.NodeID]*agents.Agent) *Server {
	return &Server{cl: cl, agents: ag}
}

// ---- trips ----

// scenario is one of the page's trip buttons.
type scenario struct {
	label string
	hotel string      // the hotel request; the flight and meeting are always the same
	crash crash.Point // armed on the coordinator just before Commit, if set
}

var scenarios = map[string]scenario{
	"trip":       {label: "Trip", hotel: agents.HotelSF},
	"soldout":    {label: "Sold-out hotel", hotel: agents.HotelSoldOut},
	"coordcrash": {label: "Coordinator crashes mid-trip", hotel: agents.HotelSF, crash: crash.CoordAfterPartialSend},
}

// request is what a trip asks the agent named name for.
func request(name string, sc scenario) string {
	switch name {
	case "flight":
		return agents.FlightPITSFO
	case "hotel":
		return sc.hotel
	default:
		return agents.MeetingDec4
	}
}

// trip is one press of a trip button.
type trip struct {
	tx       proto.TxID // 0 until Begin succeeds
	scenario string
	requests map[proto.NodeID]string
	picks    map[proto.NodeID]string // what each agent picked; fixed once tx is known
	outcome  string                  // running, committed, aborted, coordinator crashed or killed, failed
	reason   string
}

// startTrip runs a trip in the background. It refuses while another trip is
// running, so a crash scenario can only hit its own trip.
func (s *Server) startTrip(sc scenario) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy {
		return errBusy
	}
	s.busy = true
	tr := &trip{scenario: sc.label, requests: make(map[proto.NodeID]string), picks: make(map[proto.NodeID]string), outcome: "running"}
	s.trips = append(s.trips, tr)
	go s.run(tr, sc)
	return nil
}

var errBusy = errors.New("a trip is still running")

func (s *Server) run(tr *trip, sc scenario) {
	outcome, reason := s.book(tr, sc)
	s.mu.Lock()
	tr.outcome, tr.reason = outcome, reason
	s.busy = false
	s.mu.Unlock()
}

// book stages the trip's three requests and commits them as one transaction.
func (s *Server) book(tr *trip, sc scenario) (outcome, reason string) {
	co := s.cl.Coord()
	if co == nil {
		return "failed", "the coordinator is down"
	}
	tx, err := co.Begin()
	if err != nil {
		return "failed", "the coordinator is down"
	}
	s.mu.Lock()
	tr.tx = tx
	for p, a := range s.agents {
		req := request(a.Name(), sc)
		tr.requests[p] = req
		// A pick depends only on the seed and tx, so it's worked out once,
		// here, not on every poll.
		if picks, err := a.Choose(tx, [][]byte{[]byte(req)}); err == nil {
			tr.picks[p] = string(picks[0])
		}
	}
	reqs := tr.requests
	s.mu.Unlock()
	for p, req := range reqs {
		if err := co.Stage(tx, p, []byte(req)); err != nil {
			return "failed", err.Error()
		}
	}
	if sc.crash != "" {
		hooks := s.cl.Hooks(harness.CoordID)
		hooks.Arm(sc.crash)
		// If Commit ends without reaching the point (the crash controls
		// killed the coordinator first), it mustn't stay armed: the hooks
		// outlive a restart, so the restarted coordinator, or the next
		// trip, would crash there instead.
		defer hooks.Disarm(sc.crash)
	}
	out, err := co.Commit(tx)
	switch {
	case errors.Is(err, coord.ErrStopped):
		if _, crashed := co.Dead(); crashed { // the point armed above
			return "coordinator crashed", "before it told every agent the outcome"
		}
		if err := co.Err(); err != nil {
			return "failed", err.Error()
		}
		return "coordinator killed", "before the trip finished"
	case err != nil:
		return "failed", err.Error()
	case out.Decision == proto.DecisionCommit:
		return "committed", ""
	default:
		return "aborted", out.Reason
	}
}

// ---- state ----

// State is everything the page shows.
type State struct {
	Nodes []Node `json:"nodes"`
	Trips []Trip `json:"trips"` // newest first
	Busy  bool   `json:"busy"`
}

// Node is one node and, for a participant, what its agent has booked.
type Node struct {
	ID      proto.NodeID `json:"id"`
	Role    string       `json:"role"` // coordinator, flight, hotel or calendar
	Up      bool         `json:"up"`
	Options []Option     `json:"options,omitempty"`
}

// Option is one thing an agent can book.
type Option struct {
	ID     proto.ResourceID `json:"id"`
	Stock  int              `json:"stock"`
	Booked int              `json:"booked"`
	Held   int              `json:"held"` // on hold for a prepared trip
}

// Trip is one trip and what every node has logged about it.
type Trip struct {
	Tx       proto.TxID           `json:"tx"`
	Scenario string               `json:"scenario"`
	Outcome  string               `json:"outcome"`
	Reason   string               `json:"reason,omitempty"`
	Coord    string               `json:"coord"`
	Legs     map[proto.NodeID]Leg `json:"legs"`
}

// Leg is one agent's part of a trip.
type Leg struct {
	Request string `json:"request"`
	Pick    string `json:"pick"`  // the option the agent picked
	State   string `json:"state"` // from the participant's log
}

// State collects what the page shows, right now.
func (s *Server) State() State {
	coordLog := coordStates(s.cl.Log(harness.CoordID))
	partLogs := make(map[proto.NodeID]map[proto.TxID]string)
	st := State{
		Nodes: []Node{{ID: harness.CoordID, Role: "coordinator", Up: s.cl.Up(harness.CoordID)}},
		Trips: []Trip{}, // [] in JSON, not null, before the first trip
	}
	for _, p := range s.cl.Parts {
		partLogs[p] = partStates(s.cl.Log(p))
		n := Node{ID: p, Up: s.cl.Up(p)}
		if a := s.agents[p]; a != nil {
			n.Role = a.Name()
			for _, o := range a.Options() {
				n.Options = append(n.Options, Option{ID: o, Stock: a.Stock(o), Booked: a.Bookings(o), Held: a.Held(o)})
			}
		}
		st.Nodes = append(st.Nodes, n)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	st.Busy = s.busy
	for i := len(s.trips) - 1; i >= 0; i-- {
		tr := s.trips[i]
		t := Trip{Tx: tr.tx, Scenario: tr.scenario, Outcome: tr.outcome, Reason: tr.reason, Legs: make(map[proto.NodeID]Leg)}
		if tr.tx != 0 {
			t.Coord = coordLog[tr.tx]
			for p, req := range tr.requests {
				t.Legs[p] = Leg{Request: req, Pick: tr.picks[p], State: partLogs[p][tr.tx]}
			}
		}
		st.Trips = append(st.Trips, t)
	}
	return st
}

// partStates reads a participant's log into each transaction's state.
func partStates(l proto.Log) map[proto.TxID]string {
	out := make(map[proto.TxID]string)
	if l == nil {
		return out // a killed node on wal files; its log is closed
	}
	l.Replay(func(b []byte) error {
		var r participant.Record
		if json.Unmarshal(b, &r) != nil {
			return nil
		}
		switch r.Kind {
		case participant.RecPrepared:
			if r.Vote == proto.VoteYes {
				out[r.Tx] = "voted yes, waiting"
			} else {
				out[r.Tx] = "voted no"
			}
		case participant.RecDecision:
			out[r.Tx] = decided(r.Decision)
		}
		return nil
	})
	return out
}

// coordStates reads the coordinator's log into each transaction's state.
func coordStates(l proto.Log) map[proto.TxID]string {
	type logged struct {
		decided, ended bool
		d              proto.Decision
	}
	txs := make(map[proto.TxID]*logged)
	if l != nil {
		l.Replay(func(b []byte) error {
			var r coord.Record
			if json.Unmarshal(b, &r) != nil {
				return nil
			}
			x := txs[r.Tx]
			if x == nil {
				x = &logged{}
				txs[r.Tx] = x
			}
			switch r.Kind {
			case coord.RecDecision:
				x.decided, x.d = true, r.Decision
			case coord.RecEnd:
				x.ended = true
			}
			return nil
		})
	}
	out := make(map[proto.TxID]string, len(txs))
	for tx, x := range txs {
		switch {
		case x.ended:
			out[tx] = decided(x.d)
		case x.decided:
			out[tx] = decided(x.d) + ", waiting for acks"
		default:
			out[tx] = "collecting votes"
		}
	}
	return out
}

func decided(d proto.Decision) string {
	if d == proto.DecisionCommit {
		return "committed"
	}
	return "aborted"
}

// ---- HTTP ----

//go:embed page.html
var page embed.FS

// Handler serves the page and its API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		b, _ := page.ReadFile("page.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(b)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, s.State())
	})
	mux.HandleFunc("POST /api/trip", func(w http.ResponseWriter, r *http.Request) {
		sc, ok := scenarios[r.URL.Query().Get("scenario")]
		if !ok {
			http.Error(w, fmt.Sprintf("unknown scenario %q", r.URL.Query().Get("scenario")), http.StatusBadRequest)
			return
		}
		if err := s.startTrip(sc); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		writeJSON(w, s.State())
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
