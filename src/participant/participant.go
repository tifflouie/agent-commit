// Package participant is the 2PC participant library a service runs its
// Handler inside. Owner: Tiffany.
package participant

import (
	"p3/crash"
	"p3/proto"
)

// Options is everything the harness passes in. Restart = New with the same
// ID, Log, Handler, and Hooks after the old Participant stopped. The Handler
// survives restarts, like an external booking service.
type Options struct {
	ID          proto.NodeID
	Coordinator proto.NodeID
	Transport   proto.Transport
	Log         proto.Log
	Handler     proto.Handler
	Config      proto.Config
	Hooks       *crash.Hooks // nil outside tests
}

type Participant struct {
	// TODO(tiffany)
}

// New replays the log, restores prepared transactions and re-takes their
// locks from the logged resource IDs, and only then starts accepting
// messages. In-doubt transactions are resolved by sending MsgQuery.
func New(o Options) (*Participant, error) { panic("TODO(tiffany)") }

// Stop ends the event loop and closes the Transport. Used by harness Kill.
func (p *Participant) Stop() { panic("TODO(tiffany)") }

// Dead reports whether the node stopped at a crash point, and which one.
func (p *Participant) Dead() (crash.Point, bool) { panic("TODO(tiffany)") }

// Outcome reports tx's final decision at this participant, if it has one.
// Tests use it to check that every participant reached the same outcome.
func (p *Participant) Outcome(tx proto.TxID) (proto.Decision, bool) { panic("TODO(tiffany)") }

type RecordKind string

const (
	RecPrepared RecordKind = "PREPARED" // fsynced before the vote is sent
	RecDecision RecordKind = "DECISION" // logged before calling Commit/Abort
	RecDone     RecordKind = "DONE"     // Commit/Abort applied
)

// Record is one participant log entry, JSON-encoded, one per Append.
type Record struct {
	Kind      RecordKind         `json:"k"`
	Tx        proto.TxID         `json:"tx"`
	Resources []proto.ResourceID `json:"rs,omitempty"` // PREPARED
	Vote      proto.Vote         `json:"v,omitempty"`  // PREPARED
	Decision  proto.Decision     `json:"d,omitempty"`  // DECISION
}
