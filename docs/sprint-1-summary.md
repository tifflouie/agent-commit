# P3 Sprint Summary Template

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | [1 or 2] |
|---|---|
| **Partner 1** | Tiffany Louie, tlouie2 |
| **Partner 2** | Su Li, suli |
| **Commit summarized** | [Commit hash of the state this summary describes] |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| 2PC end-to-end for a single transaction | Done |
| WALs with fsync and checksums on both coordinator and participants | Done |
| Build fault-injecting network and crash hooks | Done |
| Test Atomicity, Durability, and Completion | Done |
| Choose benchmark metrics | Done |

*For any goal not done, say briefly why and what you will do about it.*

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

The participant wraps a Handler and runs on one event loop. We use no-wait locks ensure that if another transaction already holds a resource, the participant votes no instead of waiting. When the coordinator sends a Prepare message to the participants, each participant locks its resources, checks their availability, and fsyncs PREPARED before voting. When the coordinator makes a decision, each participant logs the decision, applies it, marks it as DONE, and acks. Note that if a message is sent multiple times, the receiver will send the same answer but will not apply it twice. One design choice we made is that when a participant restarts after a crash and if it looks at its log and see that it previously voted yes but has no decision, it sets the transaction's state to in-doubt, re-takes its locks, and asks the coordinator for the final decision. One change we made to our specification is that we divided our Handler into Resources and Prepare so that we lock the resources before checking availability, which keeps us from overbooking. We also check the Tp timeout when Prepare returns, to abort transactions that are taking too long.

Our next steps include adding cooperative termination, so that an in-doubt participant can ask the other participants for the decision when the coordinator is down. We will also expand our testing to more than one transaction at a time.

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

In our network simulation (simnet), we simulated dropped, duplicated, delayed, and reordered, partitioned messages. To make failures reproducible during testing, we have one seed that produces every fault, so rerunning a test with the same seed reproduces its faults. We also created crash points and placed them before the vote is logged, after the vote is logged but before it is sent, and after a commit is applied but before DONE is logged. We also wrote a total of 51 unit tests for simnet, mockbook, and the participant. Reviewing each other's code and writing edge-case tests found several bugs, which are fixed now.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

We have not started the demo application. We plan to have a minimal working dashboard in Sprint 2, which will show booking agents (flight, hotel, calendar) as participants and crash controls, which we will use to demonstrate how our system handles faults during our presentation.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| Tiffany | Participant library (Handles locks, Tp, crash points, recovery) |
| Tiffany | Fault-injecting simulation network (simnet), mock booking service (mockbook)|
| Tiffany | Tp system tests |
| Su | WAL, coordinator, client library |
| Su | Benchmarks and performance evaluation |
| Su | Cluster harness and system tests |
| Both | Shared interfaces and reviewed each other's PRs |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Cooperative termination protocol | Su |
| Benchmarks for blocking participants after a coordinator crash, with and without cooperative termination | Su |
| Consistency, Isolation, Idempotency, and Deadlock freedom tests | Tiffany |
| Lock manager for concurrent transactions | Tiffany |
| Crash tests on every named point in the protocol | Both |
| Minimal demo | Both |

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

Our proposal plans to use an LLM to select which option to book. This design introduces two risks. First, the LLM call will occur during Prepare, which could increase latency, so the participant's timeout could elapse and abort the transaction. Second, the demo needs LLM API access and credits. We can mitigate both risks by using our agent simulations with fixed choices.
