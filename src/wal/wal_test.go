package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func logPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "node.wal")
}

func open(t *testing.T, path string) *WAL {
	t.Helper()
	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return w
}

func appendAll(t *testing.T, w *WAL, recs ...string) {
	t.Helper()
	for _, r := range recs {
		if err := w.Append([]byte(r)); err != nil {
			t.Fatalf("Append(%q): %v", r, err)
		}
	}
}

func replayAll(t *testing.T, w *WAL) []string {
	t.Helper()
	var got []string
	if err := w.Replay(func(rec []byte) error {
		got = append(got, string(rec))
		return nil
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return got
}

func expect(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("replayed %q, want %q", got, want)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

func TestEmptyLog(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	expect(t, replayAll(t, w))
}

func TestRoundTripAcrossReopen(t *testing.T) {
	path := logPath(t)
	w := open(t, path)
	appendAll(t, w, `{"k":"BEGIN","tx":1}`, `{"k":"DECISION","tx":1,"d":1}`)
	expect(t, replayAll(t, w), `{"k":"BEGIN","tx":1}`, `{"k":"DECISION","tx":1,"d":1}`)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w = open(t, path)
	expect(t, replayAll(t, w), `{"k":"BEGIN","tx":1}`, `{"k":"DECISION","tx":1,"d":1}`)
	appendAll(t, w, `{"k":"END","tx":1}`)
	w.Close()

	w = open(t, path)
	defer w.Close()
	expect(t, replayAll(t, w), `{"k":"BEGIN","tx":1}`, `{"k":"DECISION","tx":1,"d":1}`, `{"k":"END","tx":1}`)
}

// A crash in the middle of the last Append leaves any prefix of its bytes on
// disk. Cut the file at every possible point inside that record: recovery must
// keep the earlier records, drop the partial one, and accept new Appends.
func TestTornWriteAtEveryOffset(t *testing.T) {
	base := logPath(t)
	w := open(t, base)
	appendAll(t, w, "first", "second")
	w.Close()
	good := fileSize(t, base)

	w = open(t, base)
	appendAll(t, w, "third-will-be-torn")
	w.Close()
	full, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}

	for cut := good; cut < int64(len(full)); cut++ {
		t.Run(fmt.Sprintf("cut=%d", cut), func(t *testing.T) {
			path := logPath(t)
			if err := os.WriteFile(path, full[:cut], 0o644); err != nil {
				t.Fatal(err)
			}
			w := open(t, path)
			expect(t, replayAll(t, w), "first", "second")
			if got := fileSize(t, path); got != good {
				t.Fatalf("file size after Open = %d, want torn tail truncated to %d", got, good)
			}
			appendAll(t, w, "after")
			w.Close()

			w = open(t, path)
			defer w.Close()
			expect(t, replayAll(t, w), "first", "second", "after")
		})
	}
}

func TestBadChecksumTruncatesThere(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   func(sizes []int64) int64 // byte offset to flip
		want []string
	}{
		{"payload of last record", func(s []int64) int64 { return s[1] + headerSize }, []string{"aaa", "bbb"}},
		{"length of last record", func(s []int64) int64 { return s[1] }, []string{"aaa", "bbb"}},
		{"checksum of last record", func(s []int64) int64 { return s[1] + 5 }, []string{"aaa", "bbb"}},
		// Corruption in the middle loses everything after it. Our failure
		// model rules out disk corruption, so only a torn tail should happen
		// in practice; this checks we never return a record after a bad one.
		{"payload of middle record", func(s []int64) int64 { return s[0] + headerSize + 1 }, []string{"aaa"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := logPath(t)
			w := open(t, path)
			var ends []int64
			for _, r := range []string{"aaa", "bbb", "ccc"} {
				appendAll(t, w, r)
				ends = append(ends, fileSize(t, path))
			}
			w.Close()

			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[tc.at(ends)] ^= 0xFF
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}

			w = open(t, path)
			defer w.Close()
			expect(t, replayAll(t, w), tc.want...)
			appendAll(t, w, "ddd")
			expect(t, replayAll(t, w), append(tc.want, "ddd")...)
		})
	}
}

// Some filesystems extend a file with zeros before the data reaches disk, so a
// crash can leave a zero-filled tail. It must not replay as records.
func TestZeroFilledTail(t *testing.T) {
	path := logPath(t)
	w := open(t, path)
	appendAll(t, w, "only")
	w.Close()

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(make([]byte, 64))
	f.Close()

	w = open(t, path)
	defer w.Close()
	expect(t, replayAll(t, w), "only")
}

func TestGarbageLengthDoesNotAllocate(t *testing.T) {
	path := logPath(t)
	// Length field 0xFFFFFFFF followed by a few bytes.
	if err := os.WriteFile(path, []byte{0xFF, 0xFF, 0xFF, 0xFF, 1, 2, 3, 4, 5}, 0o644); err != nil {
		t.Fatal(err)
	}
	w := open(t, path)
	defer w.Close()
	expect(t, replayAll(t, w))
	if fileSize(t, path) != 0 {
		t.Fatalf("garbage not truncated")
	}
}

func TestAppendRejectsBadRecords(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	if err := w.Append(nil); !errors.Is(err, ErrEmpty) {
		t.Fatalf("Append(nil) = %v, want ErrEmpty", err)
	}
	if err := w.Append(make([]byte, MaxRecord+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Append(huge) = %v, want ErrTooLarge", err)
	}
	expect(t, replayAll(t, w))
}

func TestClosed(t *testing.T) {
	w := open(t, logPath(t))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	if err := w.Append([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close = %v, want ErrClosed", err)
	}
	if err := w.Replay(func([]byte) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Replay after Close = %v, want ErrClosed", err)
	}
}

func TestReplayStopsOnCallbackError(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	appendAll(t, w, "a", "b", "c")
	stop := errors.New("stop")
	var seen []string
	err := w.Replay(func(rec []byte) error {
		seen = append(seen, string(rec))
		if string(rec) == "b" {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatalf("Replay = %v, want callback error", err)
	}
	expect(t, seen, "a", "b")
}

// Recovery code may log while replaying (e.g. the coordinator logging abort
// for a BEGIN with no DECISION). That must not deadlock.
func TestAppendDuringReplay(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	appendAll(t, w, "a", "b")
	var seen []string
	if err := w.Replay(func(rec []byte) error {
		seen = append(seen, string(rec))
		return w.Append(append([]byte("re-"), rec...))
	}); err != nil {
		t.Fatal(err)
	}
	expect(t, seen, "a", "b")
	expect(t, replayAll(t, w), "a", "b", "re-a", "re-b")
}

func TestReplayedBytesAreCopies(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	appendAll(t, w, "abc")
	w.Replay(func(rec []byte) error { rec[0] = 'X'; return nil })
	expect(t, replayAll(t, w), "abc")
}

// fn may build on a replayed record; that must not change the records after it.
func TestAppendingToReplayedRecordIsSafe(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	appendAll(t, w, "a", "b")
	var seen []string
	if err := w.Replay(func(rec []byte) error {
		seen = append(seen, string(rec))
		_ = append(rec, "123456789"...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	expect(t, seen, "a", "b")
}

// A leftover handle from a killed node must not share the file with the
// restarted node: a second Open fails until the first handle is closed.
func TestSecondOpenFailsWhileOpen(t *testing.T) {
	path := logPath(t)
	old := open(t, path)
	if _, err := Open(path); !errors.Is(err, ErrInUse) {
		t.Fatalf("second Open = %v, want ErrInUse", err)
	}
	old.Close()
	w := open(t, path)
	w.Close()
}

func TestConcurrentAppends(t *testing.T) {
	path := logPath(t)
	w := open(t, path)
	const writers, each = 8, 25
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < each; j++ {
				if err := w.Append([]byte(fmt.Sprintf("w%d-%d", i, j))); err != nil {
					t.Error(err)
				}
			}
		}(i)
	}
	wg.Wait()
	w.Close()

	w = open(t, path)
	defer w.Close()
	got := replayAll(t, w)
	if len(got) != writers*each {
		t.Fatalf("replayed %d records, want %d", len(got), writers*each)
	}
	// Each writer's records keep their relative order.
	next := make(map[string]int)
	for _, r := range got {
		var i, j int
		fmt.Sscanf(r, "w%d-%d", &i, &j)
		k := fmt.Sprint(i)
		if j != next[k] {
			t.Fatalf("writer %d: got record %d, want %d", i, j, next[k])
		}
		next[k]++
	}
}

func TestSyncCount(t *testing.T) {
	w := open(t, logPath(t))
	defer w.Close()
	appendAll(t, w, "a", "b", "c")
	if got := w.Syncs(); got != 3 {
		t.Fatalf("Syncs = %d, want 3 (one per Append)", got)
	}
}
