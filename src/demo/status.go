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
	"encoding/json"

	"p3/coord"
	"p3/participant"
	"p3/proto"
)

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
