package participant

import (
	"time"

	"p3/crash"
	"p3/proto"
)

// Cooperative termination (Sprint 2). Owner: Su.
//
// A participant that voted yes can't decide on its own, so while the
// coordinator is down it is stuck holding its locks. Once it has waited
// Config.TermTimeout for its decision, it asks the transaction's other
// participants every ResendInterval, on top of anything it sends the
// coordinator. A peer answers only if it knows the outcome:
//
//   - it has the decision (DECISION or DONE logged), or it voted no: it
//     answers with that outcome;
//   - it never logged a vote for the transaction: it logs an abort, so a late
//     Prepare gets a no vote, and answers abort;
//   - it voted yes and is waiting too: it says nothing, and the asker asks
//     again.
//
// This can't contradict the coordinator. The coordinator logs commit only
// after every participant voted yes, and a yes vote is logged before it is
// sent, so no peer can answer abort for a transaction that committed. A
// Prepare is handled whole on the event loop, so a query never finds a peer
// halfway through preparing.
//
// New refuses a TermTimeout that isn't longer than PrepareTimeout. With a
// shorter one, a query could reach a peer whose Prepare is still on its way,
// and that peer would abort a transaction the live coordinator was about to
// commit: safe, but a wasted abort.

// sendPeerQueries asks the other participants about every transaction that
// has waited for its decision longer than TermTimeout. It runs on every
// resend tick, so a lost query, or one that found every peer in doubt too,
// is asked again.
func (p *Participant) sendPeerQueries() {
	if p.o.Config.TermTimeout <= 0 {
		return // cooperative termination is off
	}
	for tx, t := range p.txs {
		if t.phase != voted || time.Since(t.since) < p.o.Config.TermTimeout {
			continue
		}
		for _, peer := range t.participants {
			if peer != p.o.ID {
				p.send(proto.Message{Type: proto.MsgPeerQuery, To: peer, Tx: tx})
			}
		}
	}
}

// onPeerQuery answers a peer that is in doubt about m.Tx, if this node knows
// the outcome. A repeated query gets the same answer.
func (p *Participant) onPeerQuery(m proto.Message) {
	t, ok := p.txs[m.Tx]
	switch {
	case !ok:
		// No vote was ever logged here (the Prepare was lost, or we crashed
		// before logging it), so the coordinator can't have decided commit.
		// Abort on our own, as onDecision does for an abort it never
		// prepared: the log record refuses a late Prepare, even after a
		// restart, and Abort releases a hold Prepare placed before a crash.
		t = &txn{vote: proto.VoteNo}
		p.txs[m.Tx] = t
		p.append(Record{Kind: RecDecision, Tx: m.Tx, Decision: proto.DecisionAbort})
		t.phase, t.decision, t.logged = decided, proto.DecisionAbort, true
		// A crash here leaves a logged abort that recovery finishes with
		// apply, which acks the coordinator although it never sent this
		// decision. That is harmless: the coordinator ignores an ack unless
		// it logged a decision for the transaction, and the only one it can
		// log now is abort, which this node did apply.
		p.o.Hooks.Hit(crash.PartAfterPeerAbortLog)
		p.finish(m.Tx, t)
	case t.phase != decided:
		return // voted yes and still waiting: we don't know either
	}
	p.send(proto.Message{Type: proto.MsgPeerAnswer, To: m.From, Tx: m.Tx, Decision: t.decision})
}

// onPeerAnswer takes a peer's answer as the decision: log it, apply it, log
// DONE, release the locks. It sends no ack; the coordinator gets one when it
// comes back and resends its decision, which is then a repeat.
func (p *Participant) onPeerAnswer(m proto.Message) {
	t, ok := p.txs[m.Tx]
	if !ok || t.phase != voted {
		return // not waiting: already decided (a second answer), or never asked
	}
	p.append(Record{Kind: RecDecision, Tx: m.Tx, Decision: m.Decision})
	t.phase, t.decision, t.logged = decided, m.Decision, true
	p.finish(m.Tx, t)
}
