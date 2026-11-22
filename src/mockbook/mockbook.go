// Package mockbook is the booking service tests run participants against.
// Each op is the name of a resource to book one unit of. Its state lives
// outside the participant node, so it survives Kill/Restart, and Commit and
// Abort are no-ops when repeated for the same tx. Owner: Tiffany.
//
// To make a participant vote no, give a resource no spare units: New with
// capacity {"seat-14C": 0}, or let another transaction hold the last unit.
package mockbook

import (
	"fmt"
	"sort"
	"sync"

	"p3/proto"
)

type state int

const (
	held state = iota + 1
	committed
	aborted
)

type Service struct {
	mu       sync.Mutex
	capacity map[proto.ResourceID]int
	booked   map[proto.ResourceID]int // committed units
	onHold   map[proto.ResourceID]int // units held by prepared transactions
	holds    map[proto.TxID]map[proto.ResourceID]int
	status   map[proto.TxID]state
}

var _ proto.Handler = (*Service)(nil)

// New creates a service with the given number of units per resource.
func New(capacity map[proto.ResourceID]int) *Service {
	c := make(map[proto.ResourceID]int, len(capacity))
	for r, n := range capacity {
		c[r] = n
	}
	return &Service{
		capacity: c,
		booked:   make(map[proto.ResourceID]int),
		onHold:   make(map[proto.ResourceID]int),
		holds:    make(map[proto.TxID]map[proto.ResourceID]int),
		status:   make(map[proto.TxID]state),
	}
}

// Bookings returns how many units of r are committed. Tests use it to check
// that nothing was booked twice.
func (s *Service) Bookings(r proto.ResourceID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.booked[r]
}

// Held returns how many units of r are on hold for prepared transactions
// that haven't committed or aborted yet. Tests use it to check that every
// hold was released.
func (s *Service) Held(r proto.ResourceID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.onHold[r]
}

// Resources returns the distinct resources tx's ops name, sorted so locks are
// always taken in the same order. An unknown resource is an error.
func (s *Service) Resources(tx proto.TxID, ops [][]byte) ([]proto.ResourceID, error) {
	need, err := s.count(ops)
	if err != nil {
		return nil, err
	}
	rs := make([]proto.ResourceID, 0, len(need))
	for r := range need {
		rs = append(rs, r)
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i] < rs[j] })
	return rs, nil
}

// Prepare checks that every unit tx asks for is free and, if so, holds them
// and votes yes. A repeated Prepare repeats the earlier answer.
func (s *Service) Prepare(tx proto.TxID, ops [][]byte) proto.Vote {
	need, err := s.count(ops)
	if err != nil {
		return proto.VoteNo
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.status[tx] {
	case held, committed:
		return proto.VoteYes
	case aborted:
		return proto.VoteNo
	}
	for r, n := range need {
		if s.capacity[r]-s.booked[r]-s.onHold[r] < n {
			s.status[tx] = aborted // a no vote means abort, so a repeat says no again
			return proto.VoteNo
		}
	}
	for r, n := range need {
		s.onHold[r] += n
	}
	s.holds[tx] = need
	s.status[tx] = held
	return proto.VoteYes
}

// Commit turns tx's hold into bookings. Repeating it does nothing. Committing
// a tx that never voted yes is a protocol bug and returns an error.
func (s *Service) Commit(tx proto.TxID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.status[tx] {
	case committed:
		return nil
	case held:
		for r, n := range s.holds[tx] {
			s.onHold[r] -= n
			s.booked[r] += n
		}
		delete(s.holds, tx)
		s.status[tx] = committed
		return nil
	case aborted:
		return fmt.Errorf("mockbook: commit of aborted tx %d", tx)
	default:
		return fmt.Errorf("mockbook: commit of tx %d, which never voted yes", tx)
	}
}

// Abort releases tx's hold, if any. Repeating it, or aborting a tx this
// service never saw, does nothing. Aborting a committed tx is a protocol bug.
func (s *Service) Abort(tx proto.TxID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.status[tx] {
	case committed:
		return fmt.Errorf("mockbook: abort of committed tx %d", tx)
	case held:
		for r, n := range s.holds[tx] {
			s.onHold[r] -= n
		}
		delete(s.holds, tx)
	}
	s.status[tx] = aborted
	return nil
}

// count turns ops into units needed per resource.
func (s *Service) count(ops [][]byte) (map[proto.ResourceID]int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	need := make(map[proto.ResourceID]int)
	for _, op := range ops {
		r := proto.ResourceID(op)
		if _, ok := s.capacity[r]; !ok {
			return nil, fmt.Errorf("mockbook: unknown resource %q", r)
		}
		need[r]++
	}
	return need, nil
}
