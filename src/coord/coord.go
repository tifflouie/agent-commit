// Package coord is the 2PC coordinator. For Sprint 1 it also implements
// proto.Client in-process. Owner: Su.
package coord

import (
	"errors"

	"p3/crash"
	"p3/proto"
)

// ErrStopped is returned by client calls when the coordinator stopped
// (Stop or a crash point) before answering.
var ErrStopped = errors.New("coord: stopped")

// Options is everything the harness passes in. Restart = New with the same
// ID, Log, and Hooks after the old Coordinator stopped.
type Options struct {
	ID           proto.NodeID
	Participants []proto.NodeID
	Transport    proto.Transport
	Log          proto.Log
	Config       proto.Config
	Hooks        *crash.Hooks // nil outside tests
}

type Coordinator struct {
	// TODO(su)
}

var _ proto.Client = (*Coordinator)(nil)

// New replays the log (recovery), then starts the event loop. It returns only
// after recovery finishes, so no new transaction starts before that.
func New(o Options) (*Coordinator, error) { panic("TODO(su)") }

// Stop ends the event loop and closes the Transport. Used by harness Kill.
func (c *Coordinator) Stop() { panic("TODO(su)") }

// Dead reports whether the node stopped at a crash point, and which one.
func (c *Coordinator) Dead() (crash.Point, bool) { panic("TODO(su)") }

func (c *Coordinator) Begin() (proto.TxID, error)                           { panic("TODO(su)") }
func (c *Coordinator) Stage(tx proto.TxID, p proto.NodeID, op []byte) error { panic("TODO(su)") }
func (c *Coordinator) Commit(tx proto.TxID) (proto.Outcome, error)          { panic("TODO(su)") }
func (c *Coordinator) Abort(tx proto.TxID) error                            { panic("TODO(su)") }

type RecordKind string

const (
	RecBegin    RecordKind = "BEGIN"    // logged before any Prepare is sent
	RecDecision RecordKind = "DECISION" // fsynced before any Decision is sent
	RecEnd      RecordKind = "END"      // every participant acked
)

// Record is one coordinator log entry, JSON-encoded, one per Append.
type Record struct {
	Kind         RecordKind     `json:"k"`
	Tx           proto.TxID     `json:"tx"`
	Participants []proto.NodeID `json:"ps,omitempty"` // BEGIN
	Decision     proto.Decision `json:"d,omitempty"`  // DECISION
}
