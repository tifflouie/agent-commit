# P3 Sprint 1 Summary

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Tiffany Louie, tlouie2 |
| **Partner 2** | Su Li, suli |
| **Commit summarized** | c4af739 |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| 2PC end-to-end for a single transaction, WALs with fsync and checksums on both coordinator and participants | Done |
| Build fault-injecting network and crash hooks | Done |
| Test Atomicity, Durability, and Completion; Choose benchmark metrics | Done |

## 2. Core component (Goal 1)

The coordinator runs on an event loop. On Commit, it fsyncs BEGIN and then send Prepare to each participant. If a participant has not sent a response or responds with abort by PrepareTimeout, the commit aborts. It fsyncs DECISION before sending a decision back to each participant, waits for acknowledgement, and then logs END. We designed a coordinator to ignore a participant's query it it's in the middle of collecting votes to prevent answer contradictions. On restart, we designed it to abort any BEGIN-only processes and resend any DECISION that has no END. Each write-ahead log contains records the length, checksum, and payload so a zero-filled tail is not recorded. Locks were added to prevent overwriting a restarted node's logs. 

The participant wraps a Handler and runs on one event loop. We use no-wait locks to prevent resource deadlock. On Prepare, it locks its resources, checks availabilities, and fsyncs PREPARED before voting. On a decision, it logs the decision, applies it, marks it as DONE, and acks. On restart, if its log show a yes vote but has no decision, we designed a in-doubt state which re-takes its locks, and asks the coordinator for the final decision. One change we made to our specification is dividing our Handler into Resources and Prepare which keeps us from overbooking. Tp timeout is used to abort transactions that are taking too long. Our next steps are cooperative termination, so that an in-doubt participant can ask the other participants for the decision when the coordinator is down, testing more than one transaction at a time.

## 3. Correctness testing (Goal 2)

`simnet` drops, duplicates, delays, reorders, and partitions messages. We designed one seed to produce every fault. Crash points were placed at log boundaries. To orchestrate the 2PC system, we created a harness that starts a coordinator and participants on simnet, kills and restarts nodes from their logs, and checks outcome consistency. The WAL tests cut a write off at every byte offset, corrupt the length, checksum and payload, and check that a second open of the same file fails. The coordinator tests use fake participants and crash at each coordinator crash point followed by recovery. The end-to-end tests ensure atomicity, idempotency, durability, completion, and network splits. We conducted code reviews, edge-case tests found several bugs, all fixed now, and all 100 tests pass.

## 4. Performance evaluation (Goal 2)

We measure commit latency, throughput, abort rate, logging cost, retry overhead, and the recovery time. We ran participants, a coordinator, and a mockbook on simnet with a fixed seed. The seventh metric from our proposal will be measured it in Sprint 2. From `src/`, `go test -run '^$' -bench . -benchtime 1x ./bench/` checks that every benchmark runs; the commands that produced these numbers are in `docs/benchmarks.md`. Durability has the largest cost in our system. WALs makes a commit about 1,000 times slower, because three fsyncs happen one after another on the commit path at about 8 ms each on macOS. No-wait locking is the next largest cost at high contention.

## 5. Demonstration application (Goal 3)

We have not started the demo. We plan to have a minimal working dashboard in Sprint 2, showing booking agents (flight, hotel, calendar) as participants with crash controls, to demonstrate how our system handles faults during our presentation.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Tiffany | Participant library (handles locks, Tp, crash points, recovery), simnet, mockbook, and Tp system tests |
| Su | WAL, coordinator, client library , cluster harness, system tests, benchmarks |
| Both | Shared interfaces and reviewed each other's PRs |

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| Cooperative termination protocol and benchmarks for blocking participants after a coordinator crash | Su |
| Consistency, Isolation, Idempotency, and Deadlock freedom tests; Lock manager for concurrent transactions, | Tiffany |
| Crash tests on every named point in the protocol; Minimal demo | Both |

## 8. Risks and questions for course staff

Our proposal planed to use an LLM to select which option to book which is called during Prepare, which could increase latency which could abort the transaction if Tp elapses. Also, using an LLM requires API access and credits but we can alternatively use our agent simulations with fixed choices.
