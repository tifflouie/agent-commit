// Package lockmanager is the participant's lock manager. Its deadlock
// scheme is no-wait: a transaction that wants a resource another transaction
// holds is refused at once instead of waiting, so no transaction ever waits
// on a lock and deadlock cannot happen. The cost is more aborts under
// contention.
//
// The participant calls it from its event loop. History may be read from
// another goroutine (the Isolation test does), so a Manager is safe for
// concurrent use.
//
// Frozen API for Sprint 2. Owner: Tiffany.
package lockmanager

import (
	"sync"

	"p3/proto"
)

// Op says whether an Event took or released a lock.
type Op int

const (
	OpLock   Op = iota + 1 // Tx took Resource
	OpUnlock               // Tx released Resource
)

// Event is one lock or unlock of one resource.
type Event struct {
	Op       Op
	Tx       proto.TxID
	Resource proto.ResourceID
}

// Manager holds which transaction owns each resource.
type Manager struct {
	mu sync.Mutex
	// TODO(tiffany): owner of each resource, resources of each tx, history.
}

// New returns a Manager with nothing locked.
func New() *Manager {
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

// History returns every lock and unlock so far, in the order they happened.
// The Isolation test uses it to check that no two transactions ever held the
// same resource at once.
func (m *Manager) History() []Event {
	panic("TODO(tiffany)")
}
