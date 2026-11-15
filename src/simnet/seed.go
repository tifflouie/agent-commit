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
