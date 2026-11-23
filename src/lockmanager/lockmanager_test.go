package lockmanager

import (
	"reflect"
	"testing"

	"p3/proto"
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

func TestTryLockIsAllOrNothing(t *testing.T) {
	m := New(nil)
	if ok, _ := m.TryLock(1, []proto.ResourceID{"seat", "room"}); !ok {
		t.Fatal("tx 1 could not lock free resources")
	}
	// tx 2 wants one free resource and one tx 1 holds: it gets neither.
	ok, holder := m.TryLock(2, []proto.ResourceID{"car", "room"})
	if ok || holder != 1 {
		t.Fatalf("TryLock = %v, holder %d; want false, holder 1", ok, holder)
	}
	if ok, _ := m.TryLock(3, []proto.ResourceID{"car"}); !ok {
		t.Fatal("tx 2's refused TryLock kept the car locked")
	}
}

func TestTryLockAgainBySameTx(t *testing.T) {
	rec := &Recorder{}
	m := New(rec)
	rs := []proto.ResourceID{"seat", "room"}
	m.TryLock(1, rs)
	if ok, _ := m.TryLock(1, rs); !ok {
		t.Fatal("tx 1 was refused resources it already holds")
	}
	want := []Event{
		{Op: OpReset},
		{Op: OpLock, Tx: 1, Resource: "seat"},
		{Op: OpLock, Tx: 1, Resource: "room"},
	}
	if got := rec.Events(); !reflect.DeepEqual(got, want) {
		t.Fatalf("locking again changed the history\n got %v\nwant %v", got, want)
	}
}

func TestUnlockReleasesEverything(t *testing.T) {
	m := New(nil)
	m.TryLock(1, []proto.ResourceID{"seat", "room"})
	m.Unlock(1)
	m.Unlock(1) // unlocking again does nothing
	m.Unlock(9) // nor does unlocking a tx that holds nothing
	if ok, _ := m.TryLock(2, []proto.ResourceID{"seat", "room"}); !ok {
		t.Fatal("resources still held after Unlock")
	}
}

func TestRecorderKeepsHistoryAcrossRestarts(t *testing.T) {
	rec := &Recorder{}
	m := New(rec)
	m.TryLock(1, []proto.ResourceID{"seat"})
	m.TryLock(2, []proto.ResourceID{"seat"}) // refused: records nothing
	// A restart: the old Manager is gone with its locks, the Recorder stays.
	m = New(rec)
	m.TryLock(2, []proto.ResourceID{"seat"})
	m.Unlock(2)

	want := []Event{
		{Op: OpReset},
		{Op: OpLock, Tx: 1, Resource: "seat"},
		{Op: OpReset},
		{Op: OpLock, Tx: 2, Resource: "seat"},
		{Op: OpUnlock, Tx: 2, Resource: "seat"},
	}
	if got := rec.Events(); !reflect.DeepEqual(got, want) {
		t.Fatalf("history\n got %v\nwant %v", got, want)
	}
}
