// Package memlog is an in-memory proto.Log for unit tests. It is not durable,
// but if the test keeps the *Log and hands it to the restarted node, it
// survives a Kill/Restart, so recovery logic can be tested before package wal
// lands. Not for torn-write tests: use wal for those.
package memlog

import (
	"sync"

	"p3/proto"
)

type Log struct {
	mu   sync.Mutex
	recs [][]byte
}

var _ proto.Log = (*Log)(nil)

func New() *Log { return &Log{} }

func (l *Log) Append(rec []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recs = append(l.recs, append([]byte(nil), rec...))
	return nil
}

func (l *Log) Replay(fn func(rec []byte) error) error {
	l.mu.Lock()
	recs := append([][]byte(nil), l.recs...)
	l.mu.Unlock()
	for _, r := range recs {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}

// Close is a no-op so the same Log can be reused by a restarted node.
func (l *Log) Close() error { return nil }
