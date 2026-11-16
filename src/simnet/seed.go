package simnet

import (
	"math/rand"
	"os"
	"strconv"
	"testing"
)

// Seed returns the seed for a test: the value of $SEED if it is set, otherwise
// a fresh random one. If the test fails, Seed prints the seed and a command
// that reruns the test with it.
func Seed(t testing.TB) int64 {
	t.Helper()
	seed := rand.Int63n(1_000_000_000)
	if s := os.Getenv("SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("simnet: SEED=%q is not an integer", s)
		}
		seed = v
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("simnet: failed with seed %d; rerun with: SEED=%d go test -race -run '^%s$' ./...",
				seed, seed, t.Name())
		}
	})
	return seed
}

// NewTest returns a network seeded by Seed(t), with faults f, that is closed
// when the test ends. Set SIMNET_TRACE=1 to log every message's fate through
// t.Logf.
func NewTest(t testing.TB, f Faults) *Network {
	t.Helper()
	n := New(Seed(t))
	n.SetFaults(f)
	if os.Getenv("SIMNET_TRACE") != "" {
		n.SetTrace(t.Logf)
	}
	t.Cleanup(n.Close)
	return n
}
