// Package lockmanager is the participant's lock manager. Its deadlock
// scheme is no-wait: a transaction that wants a resource another transaction
// holds is refused at once instead of waiting, so no transaction ever waits
// on a lock and deadlock cannot happen. The cost is more aborts under
// contention.
//
// A Manager belongs to one run of a participant: participant.New makes a
// fresh one, so a crash drops every lock, as a real crash would, and
// recovery re-takes the locks of in-doubt transactions from the log. It is
// used only from the participant's event loop (and from New before the loop
// starts), so it needs no mutex.
//
// Tests that need the lock history across restarts (the Isolation test) give
// every run of a participant the same Recorder. Outside tests the Recorder
// is nil and nothing is recorded, like a nil *crash.Hooks.
//
// Owner: Tiffany.
package lockmanager

import (
	"sync"

	"p3/proto"
)

// Op says what an Event recorded.
type Op int

const (
	OpLock   Op = iota + 1 // Tx took Resource
	OpUnlock               // Tx released Resource
	OpReset                // a new Manager started (a participant restart): every earlier lock is gone
)

// Event is one entry in a Recorder's history.
type Event struct {
	Op       Op
	Tx       proto.TxID       // zero for OpReset
	Resource proto.ResourceID // empty for OpReset
}

// Recorder keeps a lock history that outlives participant restarts. A nil
// *Recorder records nothing. It is safe for concurrent use: the participant
// writes to it while a test reads it.
type Recorder struct {
	mu     sync.Mutex
	events []Event
}

// add appends e to the history. Every method works on a nil *Recorder, so the
// Manager calls add without checking whether anyone is recording.
func (r *Recorder) add(e Event) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

// Events returns a copy of the history, in the order it happened.
func (r *Recorder) Events() []Event {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
}

// Manager holds which transaction owns each resource.
type Manager struct {
	owner map[proto.ResourceID]proto.TxID   // resource -> transaction holding it
	held  map[proto.TxID][]proto.ResourceID // transaction -> resources it holds
	rec   *Recorder
}

// New returns a Manager with nothing locked. rec may be nil; if it isn't, New
// records an OpReset, since a new Manager means every earlier lock is gone.
func New(rec *Recorder) *Manager {
	rec.add(Event{Op: OpReset})
	return &Manager{
		owner: make(map[proto.ResourceID]proto.TxID),
		held:  make(map[proto.TxID][]proto.ResourceID),
		rec:   rec,
	}
}

// TryLock takes every resource in rs for tx, or none of them if another
// transaction holds any (no-wait). On a conflict it returns false and the
// transaction that holds the resource. Resources tx already holds count as
// free, so calling it again for the same tx is safe.
func (m *Manager) TryLock(tx proto.TxID, rs []proto.ResourceID) (ok bool, holder proto.TxID) {
	// Check every resource before taking any, so a refusal leaves nothing
	// half-locked.
	for _, r := range rs {
		if h, taken := m.owner[r]; taken && h != tx {
			return false, h
		}
	}
	for _, r := range rs {
		if _, taken := m.owner[r]; taken {
			continue // already ours
		}
		m.owner[r] = tx
		m.held[tx] = append(m.held[tx], r)
		m.rec.add(Event{Op: OpLock, Tx: tx, Resource: r})
	}
	return true, 0
}

// Unlock releases every resource tx holds. Unlocking a tx that holds nothing
// does nothing.
func (m *Manager) Unlock(tx proto.TxID) {
	for _, r := range m.held[tx] {
		delete(m.owner, r)
		m.rec.add(Event{Op: OpUnlock, Tx: tx, Resource: r})
	}
	delete(m.held, tx)
}
