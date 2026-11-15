# 15-440/640 P3 Proposal

## Atomic Commit for Multi-Service AI Agent Actions

## 1 Team

| Name          | Andrew ID |
| ------------- | --------- |
| Tiffany Louie | tlouie2   |
| Su Li         | suli      |

## 2 Core Component

### Description

*What does the component do?*

The core component of this system is a coordinator that accepts a transaction made up of operations destined for different participants, sends prepare requests, collects votes, and durably logs a commit or abort decision before distributing it. The system includes a set of participant nodes that run two-phase commit so that a transaction spanning multiple independent services either commits on all of them or aborts on all of them, even when nodes crash and messages are lost, delayed, or duplicated.

### Other applications

*Name at least two applications besides your demo that could use it.*

One example of an application is multi-repository code changes. For example, a change to a shared API often has to successfully change several repositories at once, including the service that defines it, the clients that call it, and the deployment configuration. If only some of those changes go through, builds break or services can no longer communicate. Each repository's merge gate can act as a participant in our protocol. It prepares by checking that the change merges cleanly and passes CI, and the change is then merged in every repository or in none of them.

Another application is inventory transfers across warehouses. Moving stock from one warehouse to another requires updating the source warehouse, the destination warehouse, and the inventory ledger at the same time. If only some of these updates are applied, units are either counted twice or lost from the records entirely. With the source warehouse, the destination warehouse, and the ledger acting as participants, the prepare phase reserves and locks the affected records, and all three updates are then committed together.

A third application is coordinating tasks across a fleet of robots. Lifting something large or heavy, like a table or a long beam, can require several robots to grasp it at different points. If some robot arms begin the lift while others are out of position or have stopped responding, the object can tip or slip, and the arms that did move may be put under unsafe strain. Each robot's controller can act as a participant in our protocol, preparing by moving into its grasp pose, confirming a stable grasp, and reserving itself for the task. The lift proceeds only after every arm has voted to commit, and if any arm fails to prepare, all of the arms release their grasps and return to a safe position.

### Interface

*Describe the interface your component provides to applications.*

Our component will expose two interfaces. One of the interfaces will be for applications that start transactions and the other will be for services that take part in them.

An application talks to the coordinator through a client library. It calls `Begin` to start a transaction and receives a transaction ID. It then calls `Stage` for each operation it wants to perform, specifying which participant the operation is for and the operation itself, which is passed as an opaque payload so that the coordinator does not need to understand application-specific data. When it has staged all of its operations, the application calls `Commit`, which runs the protocol and returns either that the transaction committed or that it aborted along with the reason, such as a participant voting no or timing out. The application can also call `Abort` at any point before committing to discard everything it has staged.

```go
Begin() (TxID, error)
Stage(tx TxID, participant ParticipantID, op []byte) error
Commit(tx TxID) (Outcome, error)
Abort(tx TxID) error
```

A service becomes a participant by implementing a small handler interface and running it inside our participant library. `Prepare` receives the operations for a transaction and returns a vote, and in it the service validates the operations, stages them, and declares which resources they touch so that the library can lock them. `Commit` and `Abort` apply or discard the staged work. The library deals with everything else on the participant side, including logging votes durably, acquiring and releasing locks, deduplicating retried messages, and recovering prepared transactions after a restart, so a service only has to define what preparing, committing, and aborting mean for its own state.

```go
type Handler interface {
    Prepare(tx TxID, ops [][]byte) (resources []ResourceID, vote Vote)
    Commit(tx TxID) error
    Abort(tx TxID) error
}
```

### Novelty within this course

*Why is this different from P0, P1, and P2?*

None of the previous projects cover atomic commitment, instead focusing on reliable communication between processes and on replicating a single state machine across identical servers with Raft. We studied two-phase commit in lecture and on homework only at the level of the protocol. This project builds it as a working system including durable logging and crash recovery on both the coordinator and participants.

### Built from scratch

*Why is this a substantial component? Which parts would you build yourself, and which libraries (if any) do you plan to reuse?*

We plan to build the two-phase commit protocol and fault-tolerance logic ourselves, including the coordinator and the participant library, the write-ahead logs on both sides along with the recovery procedures that rebuild in-flight transactions after a restart, and the retry and deduplication logic. We will also implement the timeout rules that decide when a participant may abort on its own. In addition, we will build a lock manager with deadlock prevention, a cooperative termination protocol, and a fault-injecting network layer with crash hooks for testing. We plan to reuse general-purpose libraries for functionality outside the core of the project. We will use Go's standard library for networking, message serialization, and file I/O, including fsync for making log writes durable.

We will also build the demonstration application on our own, which will consist of independent booking agents that each embed our participant library and use an LLM API only to choose an option for their part of the request, along with the mock booking backends they reserve against and a front end that turns a user's request into a transaction across the agents.

## 3 Failure Model

### Network failures

*What is your network failure model? Which failures can you tolerate, and which not?*

We tolerate messages that are arbitrarily delayed, dropped, duplicated, or reordered, and network partitions of any length. We assume no upper bound on message delay. Under a partition that never heals, safety still holds, but transactions whose participants are cut off may never complete. We do not tolerate corrupted or forged messages; we assume TCP and message checksums detect corruption.

### System/process failures

*What is your system/process failure model? Which can you tolerate, and which not?*

We use a crash-recovery model. The coordinator and any number of participants may crash at any point in the protocol, including at the same time, and later restart. Only each node's write-ahead log on local disk survives a crash; all in-memory state is lost. A partially written final log record is detected by its checksum and discarded on recovery.

We do not tolerate loss or corruption of a node's disk, or Byzantine behavior. We also do not tolerate permanent coordinator failure which is the inherent blocking case of 2PC.

### Other assumptions

*Do you make any other assumptions?*

The coordinator is a single, non-replicated node. The set of participants and their addresses is static and known to the coordinator and to every participant, since the coordinator has to know who to wait for and participants must be able to reach each other during cooperative termination. A participant may abort unilaterally only before it votes yes; once it votes yes, it must wait for the coordinator's decision and must be able to commit if told to. Local timers are used only for timeouts, and correctness never depends on synchronized clocks.

## 4 Specification

*State each property precisely enough that a test could check it*

1. **Atomicity** - all participants reach the same outcome for a transaction, and it commits only if every participant votes yes.
2. **Consistency** - if each participant votes yes only for operations that keep its invariants, those invariants hold after every committed transaction.
3. **Isolation** - no two transactions hold conflicting locks on a resource at once, so final state matches a serial order of committed transactions.
4. **Durability** - a logged decision never changes, and an applied outcome survives crashes.
5. **Idempotency** - each participant applies a transaction's outcome at most once, even if messages are duplicated or retried.
6. **Deadlock freedom** - no transaction waits on locks forever.
7. **Completion** - if the coordinator is up or eventually recovers and messages are eventually delivered, every participant reaches the outcome. A participant that has not voted yes aborts within timeout Tp.
8. **Cooperative termination** - if the coordinator has crashed and a reachable participant knows the outcome or has not voted yes, every prepared participant that can reach it learns the outcome.

## 5 Evaluation Plan

### Failure-injection tests

*Cover every property in the Specification and every tolerated failure in the Failure Model.*

1. **Atomicity** - run transactions where some participants vote no, while dropping messages and crashing the coordinator and participants before and after voting, and check that every participant reaches the same outcome and that no transaction with a no vote commits.
2. **Consistency** - run many random transactions against participants with invariants (no item booked twice, inventory never negative), and check that every invariant holds after each run.
3. **Isolation** - run many concurrent transactions over overlapping resources, and check that no two held conflicting locks at once and that final state matches some serial order of the committed transactions.
4. **Durability** - crash the coordinator after logging a decision and participants after applying it, restart them, and check that every decision and applied outcome is unchanged.
5. **Idempotency** - duplicate and reorder every message and force commit retries, and check that no participant applies any transaction more than once.
6. **Deadlock freedom** - run concurrent transactions that acquire overlapping resources in opposite orders, and check that every transaction eventually commits or aborts.
7. **Completion** - drop and delay messages and check that every participant reaches the outcome and that unprepared participants abort within Tp.
8. **Cooperative termination** - crash the coordinator without restarting it after some participants learn the outcome, and check that every prepared participant still learns it.
9. **Randomized test** - enables all failure types together across many seeds and checks all eight properties.

### Performance benchmarks

*Which aspects of performance matter for your component? State the precise metrics your benchmarks will measure.*

1. **Commit latency** - median and 99th percentile time from `Commit` to its return as the number of participants grows from 1 to 8, measuring the cost of atomicity (property 1).
2. **Throughput** - committed transactions per second as concurrent clients increase, under low and high contention, measuring the cost of isolation (property 3).
3. **Abort rate** - fraction of transactions aborted by deadlock prevention as contention increases, measuring the cost of deadlock freedom (property 6).
4. **Logging cost** - fsync calls per transaction and the change in commit latency with durable logging on vs. off, measuring the cost of durability (property 4).
5. **Retry overhead** - messages sent per transaction and commit latency as the message loss rate increases, measuring the cost of idempotency and completion (properties 5 and 7).
6. **Recovery time** - time from coordinator restart until every in-flight transaction is resolved, as the number of in-flight transactions grows (property 7).
7. **Blocking time** - how long prepared participants wait for the outcome after the coordinator crashes, with vs. without cooperative termination (property 8).

## 6 Demonstration Application

### Description

*What does the application do?*

Our demonstration application is a travel booking assistant. A user makes a request such as "book a flight to NYC, a hotel near the venue, and move my 2pm meeting on Thursday." The front end splits the request into one operation per agent, in this case a flights agent, a hotels agent, and a calendar agent, and submits all three operations as a single transaction. During `Prepare`, each agent uses an LLM to choose an option for its part of the request, places a hold on that option with its mock backend, and votes. Each agent logs its chosen option together with its vote, so that if it crashes and recovers, it does not need to call the LLM again. The coordinator waits for every agent's vote. If all of them vote yes, every booking is made; otherwise, all of the holds are released.

To visualize the protocol, we will build a dashboard that shows the state of each node in real time. We will also add controls to crash and restart any node at a chosen point in the protocol, so that we can demonstrate different failure cases and show how the protocol handles each of them.

### Component features exercised

*Which interface operations and properties does the demo show off?*

1. **Successful booking** - the front end uses `Begin`, `Stage`, and `Commit` to submit the request across the three agents, and all three bookings commit together. This demonstrates atomicity.
2. **Sold-out hotel** - the hotels agent votes no, so the flight and calendar holds are released and nothing is booked. This demonstrates atomicity and consistency. To show why this matters, we run the same request side by side with a naive agent that books each step in order, which is left with a flight but no hotel.
3. **User cancels** - the user cancels the request before it is submitted, so the front end calls `Abort` and nothing is booked.
4. **Crash recovery** - we crash an agent while it is prepared, and then crash the coordinator right after it logs a commit decision. Both restart and finish the transaction without booking anything twice. This demonstrates durability and idempotency.
5. **Coordinator failure** - we crash the coordinator after one agent has received the decision, and show that the other agents learn the outcome from that agent before the coordinator restarts. We then restart the coordinator and show that it recovers to the same outcome. This demonstrates cooperative termination and durability.
6. **Competing requests** - two users try to book the last seat at the same time, and exactly one of the transactions commits. This demonstrates isolation.

## 7 Work Plan

### Sprint 1 (due Nov 16)

*Concrete, checkable goals.*

- Build the coordinator, client library, and participant library, and run two-phase commit end to end for a single transaction, including no votes, client aborts, and prepare timeouts.
- Implement write-ahead logs with fsync and checksums on both the coordinator and participants, with recovery after a restart.
- Build a fault-injecting network layer and crash hooks so that we can test every failure in our failure model.
- Write passing tests for Atomicity, Durability, and Completion with single transactions.

### Sprint 2 (due Nov 24)

*Concrete, checkable goals.*

- Build the lock manager with deadlock prevention and support concurrent transactions.
- Handle duplicate and retried messages on participants.
- Implement the cooperative termination protocol.
- Write crash tests that crash the coordinator and participants at every named point in the protocol.
- Write passing tests for Consistency, Isolation, Idempotency, Deadlock freedom, and Cooperative termination.
- Build the benchmark harness and collect first latency and throughput numbers.

### Final (due Dec 4)

*Remaining work: final tests, benchmarks, demo, presentation.*

- Run the randomized test across many seeds and check that all eight properties hold.
- Run the full benchmarks and produce graphs, including the comparison with the naive agent.
- Build the demo application, including the booking agents with LLM option selection, the front end, and the dashboard with crash controls.
- Finish the final write-up and presentation.

### Collaboration

*In-person or asynchronous? How often do you meet? How do you review each other's code?*

We will work together in person twice a week to discuss the designs of our protocol and will work on the implementation asynchronously. All the code will be pushed to GitHub through pull requests and each PR will be reviewed by the other partner before merging to main. Each partner will also write tests for the other's components.

### Division of work

*Who owns what?*

| Area                                                               | Owner   |
| ------------------------------------------------------------------ | ------- |
| Coordinator, client library, and coordinator recovery               | Su      |
| Cooperative termination                                             | Su      |
| Benchmarks and performance evaluation                               | Su      |
| Participant library, message deduplication, and participant recovery | Tiffany |
| Lock manager and deadlock prevention                                | Tiffany |
| Fault-injecting network layer and crash hooks                       | Tiffany |

Each partner will write failure-injection tests for their corresponding properties and review each other's tests. We will build the randomized test and the demo application together during the final sprint.

---

# TA Feedback

## Core Component

**TA 1 Feedback:** Your two-phase commit library is clear and reusable, with substantial work in logging, recovery, and coordination. Pay attention to the order of locking and validation: your Prepare handler checks operations before returning the resources for the library to lock. Acquire those locks before the final availability check, or repeat the check afterward, so two requests cannot both reserve the last seat.

**TA 2 Feedback:** Overall clear and well-defined, but it would be good to explain the deadlock prevention scheme that you are using (eg wait-die, wound-wait, or no-wait)

## Failure Model / Evaluation

**TA 1 Feedback:** Your planned network controls and crash hooks are a good foundation, but specify the exact points where tests can stop execution. For example, crash an agent after it makes a booking but before it records that processing is finished, and verify that restarting does not book it twice. Also check that recovery restores pending reservations and their locks before accepting new requests.

**TA 2 Feedback:** The failure model is good, just make sure that runs replay exactly from a seed. Also, consider adding an explicit test that splits the network, and a test that cuts off a log write halfway to check the handling of the corrupted entry.

**+ 3.5 pts**

## Demo / Work Plan

**TA 1 Feedback:** The protocol, lock manager, recovery, LLM integration, and dashboard make the schedule ambitious. Build a minimal booking demo before the final sprint, and provide fixed choices for testing when the LLM is slow or unavailable. Your planned standard-library dependencies should be sufficient; keep the interface simple so recovery and failure testing receive enough time.

**TA 2 Feedback:** I like the demo idea, but the AI and UI parts could take some time away from the testing part. So I think the Final sprint is a bit overloaded, especially with the LLM API aspect. I think it would be good to decide exactly which demo pieces are must-have (scripted agents + status view) and which are nice-to-have (e.g. live LLM choices, a nice-looking front end).
