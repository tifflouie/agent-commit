package harness

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"p3/crash"
	"p3/participant"
	"p3/proto"
)

// Torn final log record, on a full cluster. p2 crashes right after appending
// its PREPARED record, before sending the vote, and the test then cuts the
// last byte off p2's wal file: the write that never fully reached the disk.
// The vote was never sent, so nobody is relying on it. On restart the wal
// drops the torn record and p2 comes back with no memory of the transaction.
// The coordinator, having waited PrepareTimeout for p2's vote, has aborted,
// and its abort releases the hold p2's booking service placed before the
// crash: the only seat is free for the next transaction.
func TestTornPreparedRecordAborts(t *testing.T) {
	dir := t.TempDir()
	cl := start(t, Options{Capacity: map[proto.ResourceID]int{"seat": 1}, Dir: dir, Config: diskConfig()})
	cl.Hooks("p2").Arm(crash.PartAfterVoteLog)
	tx, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionAbort || out.Reason != "prepare timeout" {
		t.Fatalf("Commit = %+v, %v; want abort on prepare timeout (p2 crashed before voting)", out, err)
	}
	if pt, err := cl.WaitDead("p2", wait); err != nil || pt != crash.PartAfterVoteLog {
		t.Fatalf("p2 crash = %q, %v", pt, err)
	}

	if err := cl.Kill("p2"); err != nil { // closes the wal file
		t.Fatal(err)
	}
	path := filepath.Join(dir, "p2.wal")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() == 0 {
		t.Fatal("p2's wal is empty; it should hold the PREPARED record")
	}
	if err := os.Truncate(path, info.Size()-1); err != nil {
		t.Fatal(err)
	}
	if err := cl.Restart("p2"); err != nil {
		t.Fatal(err)
	}
	// The torn record is gone for good; without this check the test would
	// also pass if p2 had come back in doubt and asked the coordinator.
	err = cl.Log("p2").Replay(func(b []byte) error {
		var rec participant.Record
		if err := json.Unmarshal(b, &rec); err != nil {
			return err
		}
		if rec.Kind == participant.RecPrepared && rec.Tx == tx {
			t.Errorf("p2 still has its PREPARED record for tx %d after the tear", tx)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("reading p2's log: %v", err)
	}

	if d := waitOutcome(t, cl, tx); d != proto.DecisionAbort {
		t.Fatalf("participants decided %v, want abort", d)
	}
	waitEnd(t, cl, tx)
	checkBooked(t, cl, cl.Parts, "seat", 0)

	tx2, out, err := book(t, cl, onEach(cl.Parts, "seat"))
	if err != nil || out.Decision != proto.DecisionCommit {
		t.Fatalf("next Commit = %+v, %v; want commit (the torn transaction's hold should be gone)", out, err)
	}
	if d := waitOutcome(t, cl, tx2); d != proto.DecisionCommit {
		t.Fatalf("participants decided %v on the next transaction", d)
	}
	checkBooked(t, cl, cl.Parts, "seat", 1)
}
