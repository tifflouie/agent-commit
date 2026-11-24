# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Su Li, suli |
| **Partner 2** | Tiffany Louie, tlouie2 |
| **Commit summarized** | e351255 |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| Cooperative termination protocol and benchmarks for blocking participants after a coordinator crash | Done |
| Consistency, Isolation, Idempotency, and Deadlock freedom tests; Lock manager for concurrent transactions | Done |
| Crash tests on every named point in the protocol; Minimal demo | Done |

*For any goal not done, say briefly why and what you will do about it.*

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

Each participant now uses a lock manager instead of its own lock map, with the same no-wait design, which prevents deadlock. The lock manager can also record the lock history, which makes the Isolation test possible which checks that no two transactions hold the same resource at the same time. For our demo, we originally planned to use an LLM to choose which option each agent books. Since the LLM call would happen during Prepare, its latency could let Tp elapse and abort the transaction. Thus, we decided to write scripted agents that simulate picking among the options. This simplification also reduces costs, since an LLM requires API access and credits. To prevent overbooking, we designed our agents to pick an option in Resources instead of Prepare, so the participant locks the option that will actually be booked before checking availability.

We also implemented cooperative termination, so a prepared participant doesn’t have to wait for a crashed coordinator. After being in doubt for TermTimeout, a participant asks the other participants in the transaction for the decision. A peer answers if it knows the decision or voted no, and a peer that never received Prepare logs an abort and answers abort. We designed TermTimeout to be longer than PrepareTimeout so that a peer never aborts a transaction that the coordinator could still commit. One change to our specification is that Prepare now carries the participant list, which is saved in the PREPARED record so that a restarted participant still knows who to ask. If every participant voted yes and none knows the decision, they still block until the coordinator restarts, which our failure model excludes.

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

We tested four properties, which were run on concurrent transactions seeded with network faults. Our consistency tests check that the final bookings are the same as what was said to be committed, that we never book more than what we have, and that nothing is left on hold. Our isolation tests replay the participant's lock history to check that no two transactions hold the same resource at the same time. Our idempotency tests check that no transaction's decision is applied more than once. Our deadlock freedom tests check that our transactions are completed before the coordinator's PrepareTimeout. To verify that these tests capture what they're supposed to, we planted bugs by applying repeated decisions, keeping a hold after an abort, and overbooking to confirm that the tests fail. We also performed full-cluster participant crash tests to check how the participant and coordinator react to different changes.

For cooperative termination, we wrote 10 participant tests with fake peers, covering the asking side and each kind of answer a peer can give. We also wrote 7 tests where the coordinator crashes and stays down. The tests include cases where the decision reached one participant, a peer never received Prepare, everyone is in doubt, termination is off, a participant also restarts from its WAL, the coordinator is alive but unreachable, and the new crash point. These tests verify that the coordinator is still down when the participants decide, so the outcome must come from a peer, and a run with termination off confirms that nobody decides without it. For further verification, we also planted four bugs and confirmed that the tests fail.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

This sprint we added metric 7 which measures blocking time, the time from a coordinator crash until every participant has the outcome, with cooperative termination off and on. For each benchmark, we   run a coordinator, participants, and mockbook on simnet with a fixed seed, with 3 participants and in-memory logs unless noted.  Metrics 1–6 were measured in Sprint 1. 

| **Metric** | **What we vary** | **Preliminary result** |
|---|---|---|
| 1. Commit latency | Participants, 1 to 8 | p50 13 µs to 49 µs; p99 46 µs to 145 µs |
| 2. Throughput | Clients, 1 to 64 | Low contention: about 41,000 commits/s, flat. High: 42,000 down to 655 |
| 3. Abort rate | Clients, 1 to 64 | Low contention: 0% to 5.7%. High: 0% to 98.5% |
| 4. Logging cost | In-memory log vs. WAL | 12 fsyncs per transaction; p50 22 µs vs. 25 ms |
| 5. Retry overhead | Message loss, 0% to 20% | 12.0 to 16.8 messages per transaction; p50 21 µs to 20 ms; no aborts |
| 6. Recovery time | In-flight transactions, 1 to 100 | 14 ms to 1,666 ms, about 16.5 ms each |
| 7. Blocking time | Coordinator downtime, 0.5 s to 2 s | Termination off: equal to the downtime. On: 212 ms |

Durable logging still remains the largest cost in our system. With cooperative termination, blocking does not depend on how long the coordinator is down. From `src/`, `go test -run '^$' -bench . -benchtime 1x ./bench/` checks that every benchmark runs. The commands that produced these numbers are saved in `docs/benchmarks.md`.

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

The demo application is working end-to-end with three agents (flight, hotel, calendar), a status page, and different crash controls. During our presentation, we will demonstrate fault tolerance by crashing the coordinator mid-transaction, restarting the coordinator, killing a participant, and isolating a participant. 

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| Su | Cooperative termination and tests; Participant list in Prepare; Coordinator crash tests; Metric 7 benchmark; Demo: Crash controls | 
| Tiffany | Lock manager; Four property tests; Participant crash tests; Demo: Scripted agents and status page |
| Both | Shared interfaces and reviewed each other's PRs |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Improve recovery visualization on status page | Tiffany |
| Run the randomized tests across seeds and check that all properties hold | Su |
| Run through demo and presentation | Both |

If time runs short, we will just present the page as it is now without status page improvements. 

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

When we run randomized tests across many seeds to check that all our properties hold, we might find bugs late, close to our final presentation, so we will run them early. 