// Package wal is the durable proto.Log. Owner: Su.
//
// Record framing on disk: [length uint32][crc32 uint32][payload], little
// endian. The checksum is CRC-32C over the length bytes and the payload, so a
// zero-filled tail (which some filesystems leave after a crash) never reads
// as a valid record. Append fsyncs before returning. Open scans the file and
// truncates it at the first short or bad-checksum record, so a write cut off
// halfway is discarded and later Appends start from a clean tail. Replay then
// returns every intact record.
//
// Open takes an exclusive lock on the file, so only one *WAL can have it
// open: a leftover handle from a killed node can't overwrite the restarted
// node's records. Close releases the lock.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"p3/proto"
)

const (
	headerSize = 8
	// MaxRecord bounds one payload. Records are small JSON objects; the cap
	// keeps a corrupt length field from making Replay allocate gigabytes.
	MaxRecord = 1 << 20
)

var (
	ErrClosed   = errors.New("wal: closed")
	ErrEmpty    = errors.New("wal: empty record")
	ErrTooLarge = errors.New("wal: record too large")
	ErrInUse    = errors.New("wal: log already open")
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type WAL struct {
	mu     sync.Mutex
	f      *os.File
	off    int64 // end of the last intact record; next Append writes here
	closed bool
	syncs  int64
}

var _ proto.Log = (*WAL)(nil)

// Open opens or creates the log file at path, then truncates any torn or
// corrupt tail. Callers Replay before the first Append.
func Open(path string) (*WAL, error) {
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}
	// Only one *WAL may have the file open: a leftover handle from a killed
	// node would otherwise overwrite the restarted node's records. Closing
	// the file releases the lock.
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %s", ErrInUse, path)
	}
	w := &WAL{f: f}

	if created {
		// Make the new directory entry durable, or the whole file can vanish
		// in a crash even though its records were fsynced.
		if err := syncDir(filepath.Dir(path)); err != nil {
			f.Close()
			return nil, err
		}
	}

	data, err := os.ReadFile(path)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("wal: read %s: %w", path, err)
	}
	_, end := scan(data)
	w.off = int64(end)
	if end < len(data) {
		if err := f.Truncate(w.off); err != nil {
			f.Close()
			return nil, fmt.Errorf("wal: truncate torn tail: %w", err)
		}
		if err := w.sync(); err != nil {
			f.Close()
			return nil, err
		}
	}
	return w, nil
}

// Append writes rec as one record and returns only after it is fsynced. If
// the write fails, the tail is cut back so the log stays clean.
func (w *WAL) Append(rec []byte) error {
	if len(rec) == 0 {
		return ErrEmpty
	}
	if len(rec) > MaxRecord {
		return ErrTooLarge
	}
	buf := encode(rec)

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if _, err := w.f.WriteAt(buf, w.off); err != nil {
		w.f.Truncate(w.off)
		return fmt.Errorf("wal: write: %w", err)
	}
	if err := w.sync(); err != nil {
		w.f.Truncate(w.off)
		return err
	}
	w.off += int64(len(buf))
	return nil
}

// Replay calls fn on every intact record, in order, and stops at the first
// error fn returns. fn may call Append; records appended during Replay are
// not replayed.
func (w *WAL) Replay(fn func(rec []byte) error) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrClosed
	}
	data := make([]byte, w.off)
	_, err := w.f.ReadAt(data, 0)
	w.mu.Unlock()
	if err != nil {
		return fmt.Errorf("wal: read: %w", err)
	}

	recs, _ := scan(data)
	for _, r := range recs {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

// Close closes the file. Later calls return ErrClosed.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	return w.f.Close()
}

// Syncs reports how many fsyncs this WAL has done (for the logging-cost
// benchmark).
func (w *WAL) Syncs() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncs
}

func (w *WAL) sync() error {
	w.syncs++
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("wal: fsync: %w", err)
	}
	return nil
}

func encode(rec []byte) []byte {
	buf := make([]byte, headerSize+len(rec))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(rec)))
	copy(buf[headerSize:], rec)
	binary.LittleEndian.PutUint32(buf[4:8], checksum(buf[0:4], rec))
	return buf
}

func checksum(lenBytes, payload []byte) uint32 {
	c := crc32.Update(0, castagnoli, lenBytes)
	return crc32.Update(c, castagnoli, payload)
}

// scan parses records from the start of data. It returns the intact records
// and the offset just past the last one; anything after that offset is a torn
// or corrupt tail.
func scan(data []byte) (recs [][]byte, end int) {
	for {
		rest := data[end:]
		if len(rest) < headerSize {
			return recs, end
		}
		n := binary.LittleEndian.Uint32(rest[0:4])
		if n == 0 || n > MaxRecord || int(n) > len(rest)-headerSize {
			return recs, end
		}
		// Cap the capacity so a caller appending to one record can't
		// overwrite the records after it in the shared buffer.
		payload := rest[headerSize : headerSize+int(n) : headerSize+int(n)]
		if binary.LittleEndian.Uint32(rest[4:8]) != checksum(rest[0:4], payload) {
			return recs, end
		}
		recs = append(recs, payload)
		end += headerSize + int(n)
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("wal: fsync dir: %w", err)
	}
	return nil
}
