# Benchmarks

Numbers for the performance metrics in section 5 of the proposal. Metrics 1–6
are from Sprint 1; metric 7 was added in Sprint 2 with cooperative
termination. The
code is in `src/bench/bench_test.go`. Each benchmark runs a full cluster
(coordinator, participants, mockbook) on simnet with a fixed seed.

```
cd src
go test -run '^$' -bench 'CommitLatency|Throughput|Logging|Retry' -benchtime 2s -count 5 ./bench/
go test -run '^$' -bench Recovery -benchtime 10x -count 3 ./bench/
go test -run '^$' -bench Blocking -benchtime 10x -count 3 ./bench/
```

The three runs take about 11 minutes. Each number below is the median over the
runs (5 for metrics 1–5, 3 for recovery and blocking). Where the runs spread
out, the range is in brackets. To check that every benchmark still runs, without measuring
anything:

```
go test -run '^$' -bench . -benchtime 1x ./bench/
```

**Setup:**
- Apple M3 Pro (11 cores), macOS 14.5, Go 1.25.0 `darwin/arm64`.
- `PrepareTimeout` is 1s and `ResendInterval` is 20ms, so a lost message is
  resent instead of aborting the transaction. Metric 7 uses its own, shorter
  timeouts, listed in its section.
- Except where noted, logs are in-memory and there are no network faults.

## 1. Commit latency vs. participants

One client, one resource per transaction, so there are no lock conflicts.

| Participants | p50 | p99 |
|---|---|---|
| 1 | 13 µs | 46 µs [36–50] |
| 2 | 17 µs | 47 µs [35–90] |
| 4 | 28 µs | 86 µs [66–173] |
| 8 | 49 µs | 145 µs [110–171] |

With in-memory logs and no network delay, latency is the cost of passing
messages and events between goroutines. It grows roughly linearly with the
number of participants. Each one adds a Stage call plus a Prepare, a Vote, a
Decision and an Ack, and the coordinator handles every one of them on its
single event loop.

## 2–3. Throughput and abort rate vs. clients

3 participants. Low contention: each transaction picks one of 1024 resources at
random. High contention: every transaction uses the same resource.

| Clients | Low: commits/s | Low: abort % | High: commits/s | High: abort % |
|---|---|---|---|---|
| 1 | 41,100 | 0 | 42,000 | 0 |
| 4 | 44,000 | 0.2 | 12,600 | 71.7 |
| 16 | 43,500 | 1.3 | 2,770 | 93.6 |
| 64 | 37,900 | 5.7 | 655 | 98.5 |

**Throughput is flat as clients are added.** One client's rate matches commit
latency: 41k/s is about 1 / 24 µs, at 3 participants. A CPU profile of
`clients=16` at low contention shows what limits it:

- About 95% of CPU samples are the Go scheduler waiting for work, and the
  protocol code is under 10%. The CPU is not saturated.
- Almost all of each client's time is in `coord.do`, waiting its turn on the
  coordinator's event loop.

So the limit is the serialized handoffs through that one loop. Each
transaction is 11 events there: Begin, 3 Stages, Commit, 3 Votes and 3 Acks.
At about 44k transactions/s, that's about 2 µs per event, which is roughly
the cost of waking a goroutine.

**At high contention, no-wait locking turns almost every conflict into an
abort,** reaching 98.5% at 64 clients. This is the price of deadlock freedom
(property 6). Wait-die or wound-wait would abort less by letting some
transactions wait. The participant uses no-wait.

**Even at low contention, conflicts grow with clients.** With k clients, a new
transaction finds one of the other k − 1 holding its resource about (k − 1)/1024 of
the time. At 64 clients that predicts 6.2%, and we measured 5.7%.

### Rerun after the lock manager (Sprint 2)

Sprint 2 moved locking out of the participant into `lockmanager`, still
no-wait, with lock recording off. The same command, 5 runs, on main plus
cooperative termination (off here, since `TermTimeout` is 0):

| Clients | Low: commits/s | Low: abort % | High: commits/s | High: abort % |
|---|---|---|---|---|
| 1 | 40,000 [30,700–40,200] | 0 | 34,200 [23,300–39,400] | 0 |
| 4 | 43,000 | 0.2 | 11,600 | 72.5 |
| 16 | 41,800 [28,800–43,900] | 1.3 | 2,510 | 93.7 |
| 64 | 32,500 [20,800–41,300] | 5.7 | 547 [312–683] | 98.5 |

- **Abort rates match Sprint 1** to within a point at every setting (the
  largest gap is 72.5% against 71.7%). The abort rate depends only on who
  holds which lock when, so this is the check that the move kept the no-wait
  rule unchanged.
- **Throughput is not measurably different, but this run can't show it
  cleanly.** The best runs match Sprint 1 (40–44k commits/s at low
  contention). The medians are lower and the spread is much wider because the
  machine was busy with other work during the run (load average 6–10). The
  Sprint 1 table stays the reference until a rerun on a quiet machine.

## 4. Logging cost

3 participants, one client.

| Log | fsyncs/tx | p50 | p99 |
|---|---|---|---|
| in-memory | 0 | 22 µs | 75 µs [54–97] |
| wal (fsync on every Append) | 12 | 25.0 ms | 85 ms [34–287] |

- **fsyncs per transaction.** Each transaction does 12 fsyncs:
  - the coordinator's BEGIN, DECISION and END (3);
  - each of the 3 participants' PREPARED, DECISION and DONE (9).
- **Latency.** Three fsyncs are on `Commit`'s critical path: BEGIN, the
  participants' PREPARED records (written in parallel), and DECISION. On macOS
  each fsync costs about 8 ms, because Go's `File.Sync` uses `F_FULLFSYNC`
  there. In a Linux container (a reproduction run with Claude, via Tiffany),
  the wal run took about 1.3 ms, a rough comparison since a container's disk
  isn't a typical setup.
- **Overall cost.** Durable logging makes commits about 1,000× slower on this
  machine.
- **Variability.** The wal p99 varies a lot between runs, because the fsync
  tail does.
- **Next step.** Batching appends (group commit) is the obvious fix if we need
  throughput with the wal.

## 5. Retry overhead vs. message loss

3 participants, one client, with `simnet.Faults{Drop: p}` on every link.

| Drop rate | msgs/tx | p50 | p99 | aborts |
|---|---|---|---|---|
| 0 | 12.0 | 21 µs | 48 µs | 0 |
| 0.05 | 13.1 | 75 µs | 40 ms | 0 |
| 0.10 | 14.3 | 128 µs | 59 ms [41–60] | 0 |
| 0.20 | 16.8 | 20.0 ms | 119 ms [81–121] | 0 |

- **Message count.** With no loss, a transaction costs 12 messages: Prepare,
  Vote, Decision and Ack to each of the 3 participants.
- **What adds latency.** Only a lost Prepare or Vote delays `Commit`: each one
  costs a `ResendInterval` (20ms), so the tail grows in 20ms steps. A lost
  Decision or Ack adds a resend but no `Commit` latency, because `Commit`
  returns once the decision is logged and sent.
- **Completion.** No transaction aborted, because the long `PrepareTimeout`
  leaves time for retries (properties 5 and 7).

## 6. Recovery time vs. in-flight transactions

The coordinator logs a commit for k transactions, but every Decision message
is lost. Then it crashes and restarts from its wal file. The time runs from
`Restart` until every participant has the outcome of all k transactions.
Outcomes are polled every 2ms.

| In-flight | Recovery time |
|---|---|
| 1 | 14 ms |
| 10 | 146 ms |
| 100 | 1,666 ms |

Recovery time grows linearly, at about 16.5ms per transaction. Replaying the
log is quick. Most of the time goes to fsyncs:

- each participant writes DECISION and DONE for each transaction, one after
  another;
- the coordinator writes END for each one.

Group commit would cut this too.

## 7. Blocking time with and without cooperative termination

3 participants. The coordinator logs commit, sends it to p1, and crashes
(crash point `coord/after-partial-decision-send`). That leaves p2 and p3
prepared, in doubt, and holding their locks. The coordinator restarts after a
set downtime. The time runs from the crash until every participant has the
outcome. Outcomes are polled every 2ms.

This benchmark uses the test timeouts: `PrepareTimeout` 100ms, `ResendInterval`
20ms, and `TermTimeout` 200ms. For the "off" runs `TermTimeout` is 0, which
turns cooperative termination off.

| Coordinator down for | Blocked, termination off | Blocked, termination on |
|---|---|---|
| 500 ms | 504 ms | 212 ms [207–216] |
| 1 s | 1,003 ms | 212 ms [211–217] |
| 2 s | 2,004 ms | 211 ms [211–215] |

- **Off.** p2 and p3 are blocked for as long as the coordinator is down, plus
  about 4ms for the restarted coordinator to resend the decision and for them
  to apply it. This is the blocking problem of two-phase commit.
- **On.** Blocking no longer depends on the downtime. p2 and p3 wait
  `TermTimeout`, ask p1 on their next resend tick (every 20ms, so 10ms later
  on average), and p1 answers commit. That is the 212ms.
- **The knob.** `TermTimeout` sets the blocking time. It has to stay above
  `PrepareTimeout`, or a participant could ask its peers while a live
  coordinator is still collecting votes (see `docs/design.md`).

**What it can't fix.** A peer has to know the outcome. `BlockingNobodyKnows`
is the same run with the crash moved to `coord/after-decision-log`: the
coordinator logs commit and crashes before sending it to anyone, so every
participant is in doubt.

| Coordinator down for | Blocked, termination off | Blocked, termination on |
|---|---|---|
| 500 ms | 503 ms | 504 ms |
| 1 s | 1,004 ms | 1,003 ms |

With nobody to ask, cooperative termination makes no difference: they all
block until the coordinator restarts. `TestTerminationEveryoneInDoubt` in
`src/harness` checks that nobody guesses in that case.
