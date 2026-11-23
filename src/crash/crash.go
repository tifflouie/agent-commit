// Package crash lets tests stop a node at a named point in the protocol.
//
// Each node runs its protocol in one event-loop goroutine. Code calls
// h.Hit(point) at every crash point. If a test armed that point, Hit panics
// with Crashed, the node's loop recovers it, and the node stops for good:
// its in-memory state is gone and only its log survives. The harness then
// restarts it with the same log.
//
// At the top of a node's event loop:
//
//	defer func() {
//		if r := recover(); r != nil {
//			p, ok := crash.IsCrash(r)
//			if !ok {
//				panic(r)
//			}
//			n.markDead(p)
//		}
//	}()
package crash

import "sync"

type Point string

const (
	// Coordinator
	CoordBeforeDecisionLog Point = "coord/before-decision-log"
	CoordAfterDecisionLog  Point = "coord/after-decision-log" // Sprint 1 Durability test
	CoordAfterPartialSend  Point = "coord/after-partial-decision-send"

	// Participant
	PartBeforeVoteLog    Point = "part/before-vote-log"
	PartAfterVoteLog     Point = "part/after-vote-log"     // Sprint 1 Durability test
	PartAfterCommitApply Point = "part/after-commit-apply" // Sprint 1 double-booking test

	// Cooperative termination (Sprint 2): a participant that never voted
	// has logged its own abort for a peer's query but not yet answered.
	PartAfterPeerAbortLog Point = "part/after-peer-abort-log"
)

// Crashed is the panic value Hit uses.
type Crashed struct{ Point Point }

// IsCrash reports whether a recovered panic value came from Hit.
func IsCrash(r any) (Point, bool) {
	c, ok := r.(Crashed)
	return c.Point, ok
}

// Hooks belongs to one node. A nil *Hooks never crashes, so non-test code can
// pass nil.
type Hooks struct {
	mu    sync.Mutex
	armed map[Point]int // passes left before crashing
}

// Arm makes the node crash the next time it reaches p.
func (h *Hooks) Arm(p Point) { h.ArmAfter(p, 0) }

// ArmAfter lets the node pass p n times, then crashes on the next one.
// For CoordAfterPartialSend (hit after each decision send), ArmAfter(p, 0)
// crashes after the first send.
func (h *Hooks) ArmAfter(p Point, n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.armed == nil {
		h.armed = make(map[Point]int)
	}
	h.armed[p] = n
}

// Hit crashes the node if p is armed.
func (h *Hooks) Hit(p Point) {
	if h == nil {
		return
	}
	h.mu.Lock()
	n, ok := h.armed[p]
	if ok {
		if n > 0 {
			h.armed[p] = n - 1
			ok = false
		} else {
			delete(h.armed, p)
		}
	}
	h.mu.Unlock()
	if ok {
		panic(Crashed{Point: p})
	}
}
