// Package lockmanager is the participant's lock manager. Its deadlock
// scheme is no-wait: a transaction that wants a resource another transaction
// holds is refused at once instead of waiting, so no transaction ever waits
// on a lock and deadlock cannot happen. The cost is more aborts under
// contention.
//
// The participant calls it only from its event loop, so a Manager needs no
// mutex. Tests that need the lock history (the Isolation test) give it a
// Recorder; outside tests the Recorder is nil and nothing is recorded, like
// a nil *crash.Hooks.
//
// Frozen API for Sprint 2; the bodies come in the lock manager PR.
// Owner: Tiffany.
package lockmanager

import "p3/proto"

// Op says what an Event recorded.
type Op int

const (
	OpLock   Op = iota + 1 // Tx took Resource
	OpUnlock               // Tx released Resource
)

// Event is one entry in a Recorder's history.
type Event struct {
	Op       Op
	Tx       proto.TxID
	Resource proto.ResourceID
}

// Recorder keeps a lock history. A nil *Recorder records nothing. It is safe
// for concurrent use: the participant writes to it while a test reads it.
type Recorder struct {
	// TODO(tiffany): the events, behind a mutex.
}

// Events returns a copy of the history, in the order it happened.
func (r *Recorder) Events() []Event {
	panic("TODO(tiffany)")
}

// Manager holds which transaction owns each resource.
type Manager struct {
	// TODO(tiffany): owner of each resource, resources of each tx, the Recorder.
}

// New returns a Manager with nothing locked. rec may be nil.
func New(rec *Recorder) *Manager {
	return &Manager{}
}

// TryLock takes every resource in rs for tx, or none of them if another
// transaction holds any (no-wait). On a conflict it returns false and the
// transaction that holds the resource. Resources tx already holds count as
// free, so calling it again for the same tx is safe.
func (m *Manager) TryLock(tx proto.TxID, rs []proto.ResourceID) (ok bool, holder proto.TxID) {
	panic("TODO(tiffany)")
}

// Unlock releases every resource tx holds. Unlocking a tx that holds nothing
// does nothing.
func (m *Manager) Unlock(tx proto.TxID) {
	panic("TODO(tiffany)")
}
