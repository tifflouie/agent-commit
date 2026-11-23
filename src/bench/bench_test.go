// Package bench measures the performance metrics from section 5 of the
// proposal, on a full cluster (coordinator, participants, mockbook) over
// simnet. Owner: Su.
//
// The numbers in docs/benchmarks.md come from these three runs (about 11
// minutes on an M3 Pro), summarized as the median of the runs:
//
//	go test -run '^$' -bench 'CommitLatency|Throughput|Logging|Retry' -benchtime 2s -count 5 ./bench/
//	go test -run '^$' -bench Recovery -benchtime 10x -count 3 ./bench/
//	go test -run '^$' -bench Blocking -benchtime 10x -count 3 ./bench/
//
// To check that every benchmark still runs, without measuring anything:
//
//	go test -run '^$' -bench . -benchtime 1x ./bench/
//
// Each benchmark reports its metrics with b.ReportMetric, so the numbers show
// up next to ns/op in the usual go test output and can be fed to benchstat.
// Every cluster uses a fixed seed, so message fault rolls repeat from run to
// run; goroutine scheduling and fsync timing still vary.
package bench

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"p3/coord"
	"p3/crash"
	"p3/harness"
	"p3/proto"
	"p3/simnet"
	"p3/wal"
)

const seed = 1

// cfg gives the coordinator a long PrepareTimeout, so a dropped Prepare or
// vote is retried (every ResendInterval) instead of turning into an abort.
// That keeps abort counts about lock conflicts and votes, not timeouts.
var cfg = proto.Config{
	PrepareTimeout: time.Second,
	Tp:             time.Second,
	ResendInterval: 20 * time.Millisecond,
}

// pool is a set of resource names, each with room for any number of bookings,
// so the only reason to vote no is a lock conflict.
func pool(n int) []proto.ResourceID {
	rs := make([]proto.ResourceID, n)
	for i := range rs {
		rs[i] = proto.ResourceID(fmt.Sprintf("r%d", i))
	}
	return rs
}

func capacity(rs []proto.ResourceID) map[proto.ResourceID]int {
	m := make(map[proto.ResourceID]int, len(rs))
	for _, r := range rs {
		m[r] = 1 << 30
	}
	return m
}

type setup struct {
	parts     int
	resources int // size of the resource pool
	wal       bool
	faults    simnet.Faults
	config    proto.Config // zero means cfg
}

func start(b *testing.B, s setup) (*harness.Cluster, []proto.ResourceID) {
	b.Helper()
	rs := pool(s.resources)
	if s.config == (proto.Config{}) {
		s.config = cfg
	}
	o := harness.Options{
		Seed:            seed,
		NumParticipants: s.parts,
		Capacity:        capacity(rs),
		Config:          s.config,
		Faults:          s.faults,
	}
	if s.wal {
		o.Dir = b.TempDir()
	}
	cl, err := harness.Start(b, o)
	if err != nil {
		b.Fatalf("harness.Start: %v", err)
	}
	return cl, rs
}

// tryCommit books resource r on every participant in one transaction. It is
// safe to call from any goroutine. If Commit itself fails, the transaction ID
// is still returned.
func tryCommit(cl *harness.Cluster, r proto.ResourceID) (proto.TxID, proto.Outcome, error) {
	c := cl.Client()
	tx, err := c.Begin()
	if err != nil {
		return 0, proto.Outcome{}, fmt.Errorf("Begin: %w", err)
	}
	for _, p := range cl.Parts {
		if err := c.Stage(tx, p, []byte(r)); err != nil {
			return 0, proto.Outcome{}, fmt.Errorf("Stage: %w", err)
		}
	}
	out, err := c.Commit(tx)
	if err != nil {
		return tx, proto.Outcome{}, fmt.Errorf("Commit: %w", err)
	}
	return tx, out, nil
}

// commit is tryCommit for the benchmark goroutine: it stops the benchmark on
// an error.
func commit(b *testing.B, cl *harness.Cluster, r proto.ResourceID) (proto.TxID, proto.Outcome) {
	b.Helper()
	tx, out, err := tryCommit(cl, r)
	if err != nil {
		b.Fatal(err)
	}
	return tx, out
}

// latencies collects Commit durations and reports percentiles.
type latencies []time.Duration

func (l latencies) report(b *testing.B) {
	if len(l) == 0 {
		return
	}
	s := append(latencies(nil), l...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	pct := func(p float64) float64 {
		return float64(s[int(p*float64(len(s)-1))]) / float64(time.Millisecond)
	}
	b.ReportMetric(pct(0.50), "p50-ms")
	b.ReportMetric(pct(0.99), "p99-ms")
}

// settle waits until every participant has an outcome for tx, so the next
// measurement doesn't start with this one's messages still in flight.
func settle(b *testing.B, cl *harness.Cluster, tx proto.TxID) {
	if _, err := cl.WaitOutcome(tx, cl.Parts, 10*time.Second); err != nil {
		b.Fatal(err)
	}
}

// Metric 1, commit latency: time from Commit to its return as participants
// grow from 1 to 8. One client, no faults, in-memory logs; each transaction
// books a different resource so there are no lock conflicts.
func BenchmarkCommitLatency(b *testing.B) {
	for _, n := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("parts=%d", n), func(b *testing.B) {
			cl, rs := start(b, setup{parts: n, resources: 4096})
			lat := make(latencies, 0, b.N)
			aborts := 0
			var last proto.TxID
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t0 := time.Now()
				tx, out := commit(b, cl, rs[i%len(rs)])
				lat = append(lat, time.Since(t0))
				if out.Decision != proto.DecisionCommit {
					aborts++
				}
				last = tx
			}
			b.StopTimer()
			settle(b, cl, last)
			lat.report(b)
			b.ReportMetric(float64(aborts), "aborts")
		})
	}
}

// Metrics 2 and 3, throughput and abort rate: concurrent clients over 3
// participants. Low contention spreads transactions over 1024 resources; high
// contention sends them all to one. With no-wait locking, a transaction that
// finds its resource locked votes no, so the abort rate is the cost of
// deadlock freedom.
func BenchmarkThroughput(b *testing.B) {
	for _, ct := range []struct {
		name      string
		resources int
	}{{"low", 1024}, {"high", 1}} {
		for _, clients := range []int{1, 4, 16, 64} {
			b.Run(fmt.Sprintf("contention=%s/clients=%d", ct.name, clients), func(b *testing.B) {
				cl, rs := start(b, setup{parts: 3, resources: ct.resources})
				var (
					next, commits, aborts atomic.Int64
					wg                    sync.WaitGroup
				)
				b.ResetTimer()
				t0 := time.Now()
				for c := 0; c < clients; c++ {
					wg.Add(1)
					go func(c int) {
						defer wg.Done()
						rng := rand.New(rand.NewSource(int64(seed + c)))
						for next.Add(1) <= int64(b.N) {
							_, out, err := tryCommit(cl, rs[rng.Intn(len(rs))])
							if err != nil {
								b.Error(err)
								return
							}
							if out.Decision == proto.DecisionCommit {
								commits.Add(1)
							} else {
								aborts.Add(1)
							}
						}
					}(c)
				}
				wg.Wait()
				elapsed := time.Since(t0)
				b.StopTimer()
				b.ReportMetric(float64(commits.Load())/elapsed.Seconds(), "commits/s")
				b.ReportMetric(100*float64(aborts.Load())/float64(b.N), "abort-%")
			})
		}
	}
}

// Metric 4, logging cost: fsyncs per transaction and commit latency with
// durable logging (wal files) vs. in-memory logs. 3 participants, one client.
func BenchmarkLogging(b *testing.B) {
	for _, onDisk := range []bool{false, true} {
		name := "mem"
		if onDisk {
			name = "wal"
		}
		b.Run("log="+name, func(b *testing.B) {
			cl, rs := start(b, setup{parts: 3, resources: 4096, wal: onDisk})
			before := syncs(cl)
			lat := make(latencies, 0, b.N)
			var last proto.TxID
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t0 := time.Now()
				last, _ = commit(b, cl, rs[i%len(rs)])
				lat = append(lat, time.Since(t0))
			}
			b.StopTimer()
			settle(b, cl, last)
			// Wait for the last END record too, so every transaction has
			// paid for all of its fsyncs.
			time.Sleep(5 * cfg.ResendInterval)
			lat.report(b)
			if onDisk {
				b.ReportMetric(float64(syncs(cl)-before)/float64(b.N), "fsyncs/tx")
			}
		})
	}
}

// syncs sums fsyncs over every node's wal; 0 for in-memory logs.
func syncs(cl *harness.Cluster) int64 {
	var n int64
	for _, id := range append([]proto.NodeID{harness.CoordID}, cl.Parts...) {
		if w, ok := cl.Log(id).(*wal.WAL); ok {
			n += w.Syncs()
		}
	}
	return n
}

// Metric 5, retry overhead: messages sent per transaction and commit latency
// as the message loss rate grows. 3 participants, one client. Lost messages
// are recovered by resends every ResendInterval.
func BenchmarkRetry(b *testing.B) {
	for _, drop := range []float64{0, 0.05, 0.1, 0.2} {
		b.Run(fmt.Sprintf("drop=%.2f", drop), func(b *testing.B) {
			cl, rs := start(b, setup{parts: 3, resources: 4096, faults: simnet.Faults{Drop: drop}})
			lat := make(latencies, 0, b.N)
			aborts := 0
			var last proto.TxID
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t0 := time.Now()
				tx, out := commit(b, cl, rs[i%len(rs)])
				lat = append(lat, time.Since(t0))
				if out.Decision != proto.DecisionCommit {
					aborts++
				}
				last = tx
			}
			b.StopTimer()
			settle(b, cl, last)
			time.Sleep(5 * cfg.ResendInterval) // let the last acks and resends finish
			lat.report(b)
			b.ReportMetric(float64(cl.Net.Stats().Sent)/float64(b.N), "msgs/tx")
			b.ReportMetric(float64(aborts), "aborts")
		})
	}
}

// Metric 6, recovery time: the coordinator logs a commit decision for k
// transactions, but every Decision message is lost, so all k are still in
// flight when it crashes. The time measured is from Restart (which replays
// the wal from disk) until every participant has the outcome of all k.
// Outcomes are polled every 2ms, which bounds the resolution.
func BenchmarkRecovery(b *testing.B) {
	for _, k := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("inflight=%d", k), func(b *testing.B) {
			var total time.Duration
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				cl, rs := start(b, setup{parts: 3, resources: k, wal: true})
				heal := cl.Net.DropIf(func(m proto.Message) bool { return m.Type == proto.MsgDecision })
				txs := make([]proto.TxID, k)
				for j := range txs {
					txs[j], _ = commit(b, cl, rs[j])
				}
				if err := cl.Kill(harness.CoordID); err != nil {
					b.Fatal(err)
				}
				heal()
				b.StartTimer()

				t0 := time.Now()
				if err := cl.Restart(harness.CoordID); err != nil {
					b.Fatal(err)
				}
				for _, tx := range txs {
					settle(b, cl, tx)
				}
				total += time.Since(t0)

				b.StopTimer()
				cl.Close()
				b.StartTimer()
			}
			b.ReportMetric(float64(total)/float64(b.N)/float64(time.Millisecond), "recover-ms")
		})
	}
}

// blockCfg is the timing for metric 7: the test-sized timeouts, with
// TermTimeout at 2×PrepareTimeout, which is still well under the shortest
// time the coordinator stays down.
var blockCfg = func() proto.Config {
	c := harness.DefaultConfig
	c.TermTimeout = 2 * c.PrepareTimeout
	return c
}()

// Metric 7, blocking time: how long prepared participants stay blocked after
// the coordinator crashes, with and without cooperative termination. The
// coordinator logs commit, sends it to p1, and crashes
// (coord/after-partial-decision-send), leaving p2 and p3 in doubt and holding
// their locks. It restarts after a set downtime. The time measured is from the
// crash until every participant has the outcome. With termination off
// (TermTimeout = 0) that takes the restart; with it on, p2 and p3 ask p1 once
// they have waited TermTimeout. In-memory logs, no network faults; outcomes
// are polled every 2ms.
func BenchmarkBlocking(b *testing.B) {
	benchBlocking(b, crash.CoordAfterPartialSend, []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second})
}

// Metric 7 where cooperative termination can't help: the coordinator logs
// commit and crashes before sending it to anyone (coord/after-decision-log),
// so every participant is in doubt and no peer has an answer. On or off, they
// stay blocked until the restart.
func BenchmarkBlockingNobodyKnows(b *testing.B) {
	benchBlocking(b, crash.CoordAfterDecisionLog, []time.Duration{500 * time.Millisecond, time.Second})
}

// benchBlocking crashes the coordinator at pt during one commit, restarts it
// after each downtime in downs, and reports the time from the crash until
// every participant has the outcome, with cooperative termination off and on.
func benchBlocking(b *testing.B, pt crash.Point, downs []time.Duration) {
	for _, term := range []string{"off", "on"} {
		c := blockCfg
		if term == "off" {
			c.TermTimeout = 0
		}
		for _, down := range downs {
			b.Run(fmt.Sprintf("term=%s/down=%v", term, down), func(b *testing.B) {
				var total time.Duration
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					cl, rs := start(b, setup{parts: 3, resources: 1, config: c})
					cl.Hooks(harness.CoordID).Arm(pt)
					b.StartTimer()

					tx, _, err := tryCommit(cl, rs[0])
					if !errors.Is(err, coord.ErrStopped) {
						b.Fatalf("Commit = %v, want the coordinator to crash", err)
					}
					crashed := time.Now()
					restarted := false
					for len(cl.Outcomes(tx)) < len(cl.Parts) {
						waited := time.Since(crashed)
						if !restarted && waited >= down {
							if err := cl.Restart(harness.CoordID); err != nil {
								b.Fatal(err)
							}
							restarted = true
						}
						// Like settle: fail this run instead of spinning
						// until go test's own timeout.
						if waited > down+10*time.Second {
							b.Fatalf("tx %d: only %v have an outcome %v after the crash", tx, cl.Outcomes(tx), waited)
						}
						time.Sleep(2 * time.Millisecond)
					}
					total += time.Since(crashed)

					b.StopTimer()
					cl.Close()
					b.StartTimer()
				}
				b.ReportMetric(float64(total)/float64(b.N)/float64(time.Millisecond), "blocked-ms")
			})
		}
	}
}
