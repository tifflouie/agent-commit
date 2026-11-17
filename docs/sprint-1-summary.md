# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Tiffany Louie, tlouie2 |
| **Partner 2** | Su Li, suli |
| **Commit summarized** | c4af739 |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| 2PC end-to-end for a single transaction | Done |
| WALs with fsync and checksums on both coordinator and participants | Done |
| Build fault-injecting network and crash hooks | Done |
| Test Atomicity, Durability, and Completion | Done |
| Choose benchmark metrics | Done |

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

The coordinator runs on an event loop and implements the client API. On Commit it fsyncs BEGIN and then send Prepare to each participant and resends according to the resend interval. After PrepareTimeout, if a pariticipant has not sent a response or at any point in the vote any participant responds with abort, the commit aborts. It first fsyncs DECISION before sending a decision back to each participant, waits for acknowledgement, and then logs END. One of the design choices is that a coordinator will ignore a participant's query while it is in the middle of collecting votes to prevent any contradiction between the actual outcome of the voting and its current answer. Another design choice is on restart the coordinator reads it logs and aborts any BEGIN-only processes and resends any DECISION that has no END. 

Another major component was the design of the write-ahead log. The log contains records of each transaction that contains the length, checksum, and payload. We expanded our deisgn choices from the proposal to also include a checksum to also include length, so a tail that is filled with zeros after a crash would not be read as a record. We also added a lock to the log files, so the remaining handles from a killed node cannot overwrite the restarted node's logs. 

The participant wraps a Handler and runs on one event loop. We use no-wait locks ensure that if another transaction already holds a resource, the participant votes no instead of waiting. When the coordinator sends a Prepare message to the participants, each participant locks its resources, checks their availability, and fsyncs PREPARED before voting. When the coordinator makes a decision, each participant logs the decision, applies it, marks it as DONE, and acks. Note that if a message is sent multiple times, the receiver will send the same answer but will not apply it twice. One design choice we made is that when a participant restarts after a crash and if it looks at its log and see that it previously voted yes but has no decision, it sets the transaction's state to in-doubt, re-takes its locks, and asks the coordinator for the final decision. One change we made to our specification is that we divided our Handler into Resources and Prepare so that we lock the resources before checking availability, which keeps us from overbooking. We also check the Tp timeout when Prepare returns, to abort transactions that are taking too long.

Our next steps include adding cooperative termination, so that an in-doubt participant can ask the other participants for the decision when the coordinator is down. We will also expand our testing to more than one transaction at a time, expanding on failure cases such as participant nodes replacement.  

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

In our network simulation (simnet), we simulated dropped, duplicated, delayed, reordered, and partitioned messages. To make failures reproducible during testing, we have one seed that produces every fault, so rerunning a test with the same seed reproduces its faults. We also created crash points and placed them before the vote is logged, after the vote is logged but before it is sent, and after a commit is applied but before DONE is logged. We also wrote a total of 51 unit tests for simnet, mockbook, and the participant. Reviewing each other's code and writing edge-case tests found several bugs, which are fixed now.

Building upon simnet, we created a harness to orchestrate the 2PC system. The harness starts a coordinator and participants on simnet, kills and restarts nodes from their logs, and checks whether every participant reaches the same outcome. We wrote 48 tests for the WAL, coordinator and harness. The WAL tests cut a write off at every byte offset, corrupt the length, checksum and payload, and check that a second open of the same file fails. The coordinator tests use fake participants to cover no votes, prepare timeouts, lost and duplicate messages, Query, and a crash at each coordinator crash point followed by recovery. The end-to-end tests check atomicity by ensuring that all the participants agree, and idempotency by making sure that each seat is booked exactly once per committed transaction. We also include tests for durability, such as crashing the coordinator right after it logs a commit decision and a participant right after it logs its vote, for completion under message loss, and for network splits. Our code passes all 99 test cases.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

We measure commit latency, throughput, abort rate, logging cost, retry overhead, and the recovery time in these benchmarks. Each benchmark runs a full cluster including participants, a coordinator, and a mockbook (the fake booking service) on simnet with a fixed seed. The values are the medians of 5 runs (3 for recovery) on an Apple M3 Pro with macOS 14.5 and Go 1.25. The seventh metric from our proposal, how long participants block after a coordinator crash, needs cooperative termination, so we will measure it in Sprint 2. From `src/`, `go test -run '^$' -bench . -benchtime 1x ./bench/` checks that every benchmark runs; the commands that produced these numbers are in `docs/benchmarks.md`.

**Commit latency vs. participants** - one client with in-memory logs

| Participants | Median | p99 | Median vs. 1 participant |
|---|---|---|---|
| 1 | 13.3 µs | 46 µs | 1.0× |
| 2 | 16.8 µs | 47 µs | 1.3× |
| 4 | 27.5 µs | 86 µs | 2.1× |
| 8 | 49.3 µs | 145 µs | 3.7× |

**Throughput and aborts vs. clients** - 3 participants.  Low contention = 1,024 resources and high = 1 resource 

| Clients | Low: commits/s | Low: aborted | High: commits/s | High: aborted |
|---|---|---|---|---|
| 1 | 41,100 | 0% | 42,000 | 0% |
| 4 | 44,000 | 0.2% | 12,600 | 71.7% |
| 16 | 43,500 | 1.3% | 2,770 | 93.6% |
| 64 | 37,900 | 5.7% | 655 | 98.5% |

**Cost of durability and message loss** - 3 participants, one client

| Configuration | Messages/tx | fsyncs/tx | Median | p99 |
|---|---|---|---|---|
| In-memory log, no loss (baseline) | 12.0 | 0 | 21 µs | 48 µs |
| Write-ahead log, no loss | 12.0 | 12 | 25.0 ms | 85 ms |
| In-memory log, 5% loss | 13.1 | 0 | 75 µs | 40 ms |
| In-memory log, 10% loss | 14.3 | 0 | 128 µs | 59 ms |
| In-memory log, 20% loss | 16.8 | 0 | 20.0 ms | 119 ms |

The write-ahead log row comes from the logging benchmark, whose own in-memory baseline is 22 µs (p99 75 µs).

**Recovery after a coordinator crash** - 3 participants with a write-ahead log 

| In-flight transactions | Recovery time | Per transaction |
|---|---|---|
| 1 | 14.4 ms | 14.4 ms |
| 10 | 146 ms | 14.6 ms |
| 100 | 1,666 ms | 16.7 ms |

These benchmarks show that durability is by far the largest cost in our system. The write-ahead log makes a commit about 1,000 times slower, because three fsyncs happen one after another on the commit path at about 8 ms each on macOS. No-wait locking is the next largest cost at high contention, where 64 clients abort 98.5% of transactions.

## 5. Demonstration application (Goal 3)

We have not started the demo application. We plan to have a minimal working dashboard in Sprint 2, which will show booking agents (flight, hotel, calendar) as participants and crash controls, which we will use to demonstrate how our system handles faults during our presentation.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Tiffany | Participant library (handles locks, Tp, crash points, recovery) |
| Tiffany | Fault-injecting simulated network (simnet), mock booking service (mockbook)|
| Tiffany | Tp system tests |
| Su | WAL, coordinator, client library |
| Su | Benchmarks and performance evaluation |
| Su | Cluster harness and system tests |
| Both | Shared interfaces and reviewed each other's PRs |

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| Cooperative termination protocol | Su |
| Benchmarks for blocking participants after a coordinator crash, with and without cooperative termination | Su |
| Consistency, Isolation, Idempotency, and Deadlock freedom tests | Tiffany |
| Lock manager for concurrent transactions | Tiffany |
| Crash tests on every named point in the protocol | Both |
| Minimal demo | Both |

## 8. Risks and questions for course staff

Our proposal plans to use an LLM to select which option to book. This design introduces two risks. First, the LLM call will occur during Prepare, which could increase latency, so the participant's timeout could elapse and abort the transaction. Second, the demo needs LLM API access and credits. We can mitigate both risks by using our agent simulations with fixed choices.
