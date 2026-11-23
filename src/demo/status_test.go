package status

import (
	"encoding/json"
	"testing"

	"p3/coord"
	"p3/memlog"
	"p3/participant"
	"p3/proto"
)

// ---- states from the logs ----

func appendJSON(t *testing.T, l proto.Log, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(b); err != nil {
		t.Fatal(err)
	}
}

func TestParticipantStatesFromLog(t *testing.T) {
	l := memlog.New()
	appendJSON(t, l, participant.Record{Kind: participant.RecPrepared, Tx: 1, Vote: proto.VoteYes})
	appendJSON(t, l, participant.Record{Kind: participant.RecPrepared, Tx: 2, Vote: proto.VoteNo})
	appendJSON(t, l, participant.Record{Kind: participant.RecPrepared, Tx: 3, Vote: proto.VoteYes})
	appendJSON(t, l, participant.Record{Kind: participant.RecDecision, Tx: 3, Decision: proto.DecisionCommit})
	appendJSON(t, l, participant.Record{Kind: participant.RecDone, Tx: 3})
	appendJSON(t, l, participant.Record{Kind: participant.RecDecision, Tx: 4, Decision: proto.DecisionAbort})
	want := map[proto.TxID]string{1: "voted yes, waiting", 2: "voted no", 3: "committed", 4: "aborted"}
	got := partStates(l)
	for tx, w := range want {
		if got[tx] != w {
			t.Errorf("tx %d: %q, want %q", tx, got[tx], w)
		}
	}
	if len(partStates(nil)) != 0 {
		t.Error("a missing log has states")
	}
}

func TestCoordinatorStatesFromLog(t *testing.T) {
	l := memlog.New()
	appendJSON(t, l, coord.Record{Kind: coord.RecBegin, Tx: 1})
	appendJSON(t, l, coord.Record{Kind: coord.RecBegin, Tx: 2})
	appendJSON(t, l, coord.Record{Kind: coord.RecDecision, Tx: 2, Decision: proto.DecisionCommit})
	appendJSON(t, l, coord.Record{Kind: coord.RecBegin, Tx: 3})
	appendJSON(t, l, coord.Record{Kind: coord.RecDecision, Tx: 3, Decision: proto.DecisionAbort})
	appendJSON(t, l, coord.Record{Kind: coord.RecEnd, Tx: 3})
	want := map[proto.TxID]string{1: "collecting votes", 2: "committed, waiting for acks", 3: "aborted"}
	got := coordStates(l)
	for tx, w := range want {
		if got[tx] != w {
			t.Errorf("tx %d: %q, want %q", tx, got[tx], w)
		}
	}
}
