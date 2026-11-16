# Benchmarks

First numbers for the performance metrics in section 5 of the proposal. The
code is in `src/bench/bench_test.go`. Each benchmark runs a full cluster
(coordinator, participants, mockbook) on simnet with a fixed seed.

```
cd src
go test -run '^$' -bench . -benchtime 50x ./bench/
```

Setup: Apple M3 Pro, macOS, Go `darwin/arm64`, 50 iterations per benchmark.
`PrepareTimeout` is 1s and `ResendInterval` is 20ms, so a lost message is
resent instead of aborting the transaction. Except where noted, logs are
in-memory and there are no network faults.

These are single runs on a laptop. Treat them as rough sizes, not final
results.

## 1. Commit latency vs. participants

One client, one resource per transaction, so there are no lock conflicts.

| Participants | p50 | p99 |
|---|---|---|
| 1 | 11 µs | 28 µs |
| 2 | 32 µs | 100 µs |
| 4 | 39 µs | 105 µs |
| 8 | 37 µs | 164 µs |

With in-memory logs and no network delay, this is the cost of the protocol's
message rounds and event-loop handoffs. The median barely changes past 2
participants because Prepares and votes go out in parallel. The p99 grows with
the slowest of N votes.

## 2–3. Throughput and abort rate vs. clients

3 participants. Low contention: each transaction picks one of 1024 resources.
High contention: every transaction uses the same resource.

| Clients | Low: commits/s | Low: abort % | High: commits/s | High: abort % |
|---|---|---|---|---|
| 1 | 56,219 | 0 | 52,754 | 0 |
| 4 | 60,615 | 0 | 12,036 | 70 |
| 16 | 54,742 | 0 | 4,572 | 92 |
| 64 | 52,950 | 0 | 1,969 | 96 |

- **Low contention.** Throughput stays flat at about 55k commits/s however many
  clients there are. The coordinator's single event loop is the bottleneck,
  not the participants.
- **High contention.** No-wait locking turns almost every conflict into an
  abort: 96% abort with 64 clients. This is the price of deadlock freedom
  (property 6). Wait-die or wound-wait would abort less by letting some
  transactions wait. The participant uses no-wait.

## 4. Logging cost

3 participants, one client.

| Log | fsyncs/tx | p50 | p99 |
|---|---|---|---|
| in-memory | 0 | 34 µs | 53 µs |
| wal (fsync on every Append) | 12 | 23.9 ms | 38.7 ms |

- **fsyncs per transaction.** Each transaction does 12 fsyncs:
  - the coordinator's BEGIN, DECISION and END (3);
  - each of the 3 participants' PREPARED, DECISION and DONE (9).
- **Latency.** Three fsyncs are on `Commit`'s critical path: BEGIN, the
  participants' PREPARED records (written in parallel), and DECISION. On macOS
  each fsync costs about 8ms, because Go's `File.Sync` uses `F_FULLFSYNC`
  there. Durable logging makes commits about 700× slower. Batching appends
  (group commit) is the obvious next step if we need throughput with the wal.

## 5. Retry overhead vs. message loss

3 participants, one client, with `simnet.Faults{Drop: p}` on every link.

| Drop rate | msgs/tx | p50 | p99 | aborts |
|---|---|---|---|---|
| 0 | 12.0 | 30 µs | 67 µs | 0 |
| 0.05 | 12.9 | 35 µs | 21.3 ms | 0 |
| 0.10 | 14.1 | 93 µs | 41.6 ms | 0 |
| 0.20 | 17.2 | 20.1 ms | 99.9 ms | 0 |

- **Message count.** With no loss, a transaction costs 12 messages: Prepare,
  Vote, Decision and Ack to each of the 3 participants.
- **Retries.** Each lost message costs one `ResendInterval` (20ms) and one
  resend, so the tail latency grows in 20ms steps.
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
| 10 | 156 ms |
| 100 | 1,640 ms |

Recovery time grows linearly, at about 16ms per transaction. Replaying the
log is quick. Most of the time goes to fsyncs:

- each participant writes DECISION and DONE for each transaction, one after
  another;
- the coordinator writes END for each one.

Group commit would cut this too.

## 7. Blocking time (not measured yet)

This compares how long prepared participants block after a coordinator crash,
with and without cooperative termination. Cooperative termination is Sprint 2
work, so this benchmark comes with it.
