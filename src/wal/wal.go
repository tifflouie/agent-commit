// Package wal is the durable proto.Log. Owner: Su.
//
// Record framing on disk: [length uint32][crc32 uint32][payload]. Append
// fsyncs before returning. Replay stops at the first short or bad-checksum
// record and truncates the file there, so a write cut off halfway is
// discarded and later Appends start from a clean tail.
package wal

import "p3/proto"

type WAL struct {
	// TODO(su)
}

var _ proto.Log = (*WAL)(nil)

// Open opens or creates the log file at path. Callers Replay before the
// first Append.
func Open(path string) (*WAL, error) { panic("TODO(su)") }

func (w *WAL) Append(rec []byte) error                { panic("TODO(su)") }
func (w *WAL) Replay(fn func(rec []byte) error) error { panic("TODO(su)") }
func (w *WAL) Close() error                           { panic("TODO(su)") }
