package lockmanager

import (
	"reflect"
	"testing"
)

func TestRecorderKeepsOrderAndCopies(t *testing.T) {
	rec := &Recorder{}
	rec.add(Event{Op: OpLock, Tx: 1, Resource: "seat"})
	rec.add(Event{Op: OpUnlock, Tx: 1, Resource: "seat"})
	want := []Event{
		{Op: OpLock, Tx: 1, Resource: "seat"},
		{Op: OpUnlock, Tx: 1, Resource: "seat"},
	}
	got := rec.Events()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("history\n got %v\nwant %v", got, want)
	}
	got[0].Tx = 99 // a caller changing its copy must not change the history
	if rec.Events()[0].Tx != 1 {
		t.Fatal("Events returned the Recorder's own slice")
	}
}

func TestNilRecorderRecordsNothing(t *testing.T) {
	var rec *Recorder
	rec.add(Event{Op: OpLock, Tx: 1, Resource: "seat"}) // must not panic
	if got := rec.Events(); got != nil {
		t.Fatalf("nil Recorder returned %v", got)
	}
}

func TestNewRecordsReset(t *testing.T) {
	rec := &Recorder{}
	New(rec)
	New(rec) // a restart: the same Recorder, a new Manager
	New(nil) // no Recorder: records nothing, doesn't panic
	want := []Event{{Op: OpReset}, {Op: OpReset}}
	if got := rec.Events(); !reflect.DeepEqual(got, want) {
		t.Fatalf("history\n got %v\nwant %v", got, want)
	}
}
