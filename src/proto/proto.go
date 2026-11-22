// Package proto holds the types and interfaces shared by the coordinator,
// participants, client, harness, and tests. Changed only in a freeze PR both
// partners agree on (Sprint 1; Sprint 2 added cooperative termination).
package proto

import "time"

// TxID identifies a transaction. The coordinator assigns them and, after a
// restart, resumes from the highest ID in its log so IDs are never reused.
type TxID uint64

// NodeID names a node: "coord", "p1", "p2", ...
type NodeID string

// ResourceID names something a participant locks (a seat, a room, a slot).
type ResourceID string

type Vote int

const (
	VoteNo Vote = iota
	VoteYes
)

type Decision int

const (
	DecisionAbort Decision = iota
	DecisionCommit
)

type MsgType int

const (
	MsgPrepare  MsgType = iota + 1 // coord -> participant, carries Ops
	MsgVote                        // participant -> coord, carries Vote
	MsgDecision                    // coord -> participant, carries Decision
	MsgAck                         // participant -> coord: decision applied
	MsgQuery                       // participant -> coord: "what happened to Tx?" (recovery)

	// Cooperative termination (Sprint 2): a participant that has been in
	// doubt for Config.TermTimeout also asks the other participants in Tx.
	MsgPeerQuery  // participant -> participant: "what happened to Tx?"
	MsgPeerAnswer // participant -> participant, carries Decision; only a peer that can answer sends one
)

// Message is the only thing that crosses the network. Fields a given Type
// doesn't use stay zero. Receivers must not mutate Ops or Participants.
//
// There are no message IDs. A message is identified by (Tx, Type, From):
// each transaction sends one Prepare per participant, and resends are exact
// copies. Every handler must treat a repeat as a no-op or repeat its earlier
// reply.
type Message struct {
	Type         MsgType
	From, To     NodeID
	Tx           TxID
	Ops          [][]byte // MsgPrepare
	Participants []NodeID // MsgPrepare: every participant in Tx, so an in-doubt one knows whom to ask
	Vote         Vote     // MsgVote
	Decision     Decision // MsgDecision, MsgPeerAnswer
}

// Transport is one node's endpoint on the network. Send never blocks and may
// drop, duplicate, or delay. After Close, Send is a no-op and the Recv channel
// is closed. Restarting a node means opening a new endpoint for the same NodeID.
type Transport interface {
	Send(m Message)
	Recv() <-chan Message
	Close()
}

// Log is a durable, append-only record log (package wal; package memlog for
// unit tests).
type Log interface {
	// Append returns only after rec is fsynced.
	Append(rec []byte) error
	// Replay calls fn on every intact record, in order. A torn or corrupt
	// tail is truncated, so Append works normally afterwards.
	Replay(fn func(rec []byte) error) error
	Close() error
}

// Handler is what a service implements to become a participant. The
// participant library calls Resources, takes the locks, then calls Prepare.
//
// Handler state lives outside the participant node, like a real booking
// service: it survives Kill/Restart. Recovery rebuilds only the library's own
// state (prepared transactions and their locks).
type Handler interface {
	// Resources declares what tx's ops touch. No reservation yet.
	Resources(tx TxID, ops [][]byte) ([]ResourceID, error)
	// Prepare runs with those locks held: final availability check, then
	// place the hold. VoteYes promises that Commit will succeed later.
	Prepare(tx TxID, ops [][]byte) Vote
	// Commit and Abort must be safe to call more than once for the same tx.
	Commit(tx TxID) error
	Abort(tx TxID) error
}

// Outcome is what the client gets back from Commit.
type Outcome struct {
	Decision Decision
	Reason   string // why it aborted, e.g. "p2 voted no", "prepare timeout"
}

// Client is the application-facing API. For Sprint 1 the coordinator
// implements it in-process.
type Client interface {
	Begin() (TxID, error)
	Stage(tx TxID, p NodeID, op []byte) error
	Commit(tx TxID) (Outcome, error)
	// Abort is allowed only before Commit; it discards the staged ops.
	Abort(tx TxID) error
}

// Config holds every timeout. Tests set them to around 100ms.
type Config struct {
	PrepareTimeout time.Duration // coordinator: max wait for all votes
	Tp             time.Duration // participant: abort alone if no yes vote sent within Tp of Prepare
	ResendInterval time.Duration // coordinator resends decisions; participant resends queries

	// TermTimeout is how long a participant stays in doubt before it also
	// asks its peers. In doubt starts when it votes yes, or when it restarts
	// with a yes vote and no decision. 0 turns cooperative termination off.
	// Otherwise it must be longer than PrepareTimeout (participant.New
	// refuses anything else): by then a live coordinator has either decided
	// or timed out, so a peer that hasn't voted yet can abort without undoing
	// a transaction the coordinator could still commit. A shorter wait would
	// still be safe, but it causes needless aborts under message delays.
	TermTimeout time.Duration
}
