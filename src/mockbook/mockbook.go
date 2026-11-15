// Package mockbook is the booking service tests run participants against.
// Each op is the name of a resource to book one unit of. Its state lives
// outside the participant node, so it survives Kill/Restart, and Commit and
// Abort are no-ops when repeated for the same tx. Owner: Tiffany.
package mockbook

import "p3/proto"

type Service struct {
	// TODO(tiffany)
}

var _ proto.Handler = (*Service)(nil)

// New creates a service with the given number of units per resource.
func New(capacity map[proto.ResourceID]int) *Service { panic("TODO(tiffany)") }

// Bookings returns how many units of r are committed. Tests use it to check
// that nothing was booked twice.
func (s *Service) Bookings(r proto.ResourceID) int { panic("TODO(tiffany)") }

func (s *Service) Resources(tx proto.TxID, ops [][]byte) ([]proto.ResourceID, error) {
	panic("TODO(tiffany)")
}
func (s *Service) Prepare(tx proto.TxID, ops [][]byte) proto.Vote { panic("TODO(tiffany)") }
func (s *Service) Commit(tx proto.TxID) error                     { panic("TODO(tiffany)") }
func (s *Service) Abort(tx proto.TxID) error                      { panic("TODO(tiffany)") }
