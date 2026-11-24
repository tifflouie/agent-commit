# P3 design freeze (Sprints 1 and 2)

Decisions both partners code against. Change only by agreement.

## Packages and owners

| Package | What it is | Owner |
| --- | --- | --- |
| `proto` | Shared types: Message, Transport, Log, Handler, Client, Config | Both |
| `crash` | Named crash points and per-node Hooks | Both |
| `memlog` | In-memory Log for unit tests before `wal` lands | Both |
| `wal` | Durable Log: framing, fsync, checksums, torn-tail truncation | Su |
| `coord` | Coordinator; implements `proto.Client` in-process | Su |
| `harness` | Starts a cluster on `simnet`; Kill and Restart nodes | Su |
| `simnet` | Seeded fault-injecting network: drop, duplicate, delay, partition | Tiffany |
| `participant` | Participant library around a Handler | Tiffany |
| `lockmanager` | The participant's no-wait lock manager, with an optional lock history for tests | Tiffany |
| `mockbook` | Booking service used as the Handler in tests | Tiffany |
| `agents` | The demo's scripted flight, hotel and calendar agents: Handlers that pick an option from a seeded generator | Tiffany |
| `demo` | `go run ./demo`: a cluster of the three agents with the status page and the crash controls | Tiffany |
| `demo/status` | The demo's status page: books trips and shows what each node has logged | Tiffany |
| `demo/controls` | Demo crash controls: kill, restart, isolate, heal over HTTP | Su |

## Concurrency model

Each node runs in one event-loop goroutine. Timers, incoming messages, and client calls are events sent into that loop; nothing else touches node state. A crash point panics with `crash.Crashed`, the loop recovers it, and the node stops for good. The harness restarts it by calling `New` again with the same Log, Hooks, and (for participants) Handler and lock Recorder.

## Messages

No message IDs. A message is identified by (Tx, Type, From). Each transaction sends one Prepare per participant (Stage collects ops, Commit sends them), and resends are exact copies. Prepare also carries `Participants`, every participant in the transaction, so an in-doubt participant knows whom to ask. Receivers don't modify `Ops` or `Participants`.

| Message | When a repeat arrives |
| --- | --- |
| Prepare | Resend the logged vote; don't call the Handler again |
| Vote | Already recorded; ignore |
| Decision | Already logged and applied; ack again |
| Ack | Already counted; ignore |
| Query | Answer with the decision again |
| PeerQuery | Answer again from the same state (see Cooperative termination); a peer that aborted on its own the first time answers abort again without logging anything new |
| PeerAnswer | Decision already logged and applied; ignore |

Other rules:

- A Prepare that arrives after the participant already aborted gets a no vote.
- An abort Decision for a transaction the participant never prepared is logged and acked, so a late Prepare for it gets a no vote. A commit for one is a coordinator bug and is not acked.
- A Query for a transaction with no logged decision gets abort (presumed abort), except while the coordinator is still collecting votes for it: then it gets no answer, so the answer can never contradict the outcome.

## Cooperative termination

A participant is in doubt from the moment it votes yes, or restarts with a yes vote and no decision, until it learns the decision. One that restarted in doubt sends Query to the coordinator every ResendInterval; before a restart it doesn't need to, since the coordinator resends decisions until acked. Once a participant has been in doubt for TermTimeout, it also sends PeerQuery every ResendInterval to every other participant in the transaction, taken from its PREPARED record.

A peer answers from its own state:

| Peer's state for the transaction | Peer answers | Peer logs first |
| --- | --- | --- |
| Knows the decision (DECISION or DONE logged) | PeerAnswer with that decision | Nothing new |
| Voted no | PeerAnswer abort | Nothing new |
| No record at all (never got Prepare) | PeerAnswer abort | A DECISION(abort) record, so a later Prepare gets a no vote |
| Voted yes, no decision (also in doubt) | Nothing; the asker keeps asking | Nothing |

The asker treats the first PeerAnswer like a Decision: log DECISION, apply it, log DONE. It acks only the coordinator, when the coordinator resends the decision after it comes back. Two answers can never differ: the coordinator logs commit only after every participant voted yes, and a participant that voted yes never answers abort unless it learned abort.

If every participant voted yes and none knows the decision, all of them keep waiting for the coordinator. That is the blocking case 2PC can't avoid, and why the failure model excludes a coordinator that never recovers.

## Logs

- Framing: `[length uint32][crc32 uint32][payload]`. Replay stops at the first short or bad record and truncates there.
- Payload: one JSON-encoded `Record` per Append (`coord.Record`, `participant.Record`).
- Coordinator: BEGIN(tx, participants) before any Prepare; DECISION fsynced before any Decision is sent; END once every participant acks.
- Participant: PREPARED(tx, resources, participants, vote) fsynced before the vote is sent; DECISION before calling Commit or Abort, and before answering a PeerQuery with an abort of its own; DONE after.

## Handler and locking

- The library calls `Resources`, takes the locks, then calls `Prepare`, so the final availability check runs under the locks (TA 1).
- Locking is no-wait (TA 2): if another transaction holds any resource, the participant votes no at once. Nothing waits, so nothing can deadlock.
- Each run of a participant gets a fresh `lockmanager.Manager`, so a crash drops every lock, as a real crash would. Recovery re-takes only the in-doubt transactions' locks.
- For the Isolation test, the harness gives each participant a `lockmanager.Recorder` that survives restarts; `cl.LockHistory(id)` reads it. Each new Manager records an OpReset, meaning every earlier lock is gone. Outside tests the Recorder is nil and nothing is recorded.
- Handler state lives outside the node, like a real booking service, and survives restarts.
- `Commit` and `Abort` must be safe to call more than once for the same tx.

## Recovery

- Coordinator: DECISION without END means resend the decision; BEGIN without DECISION means log abort and send it. `New` returns only after recovery, so no message or client call is handled first. TxIDs resume after the highest logged ID.
- Participant: restore prepared transactions, their participant lists, and their locks from the log before accepting any message (TA 1), then send Query for each in-doubt transaction, and PeerQuery once it has been in doubt for TermTimeout.

## Crash points

| Point | Where |
| --- | --- |
| `coord/before-decision-log` | Votes collected, decision not yet logged |
| `coord/after-decision-log` | Decision logged, nothing sent (Sprint 1 test) |
| `coord/after-partial-decision-send` | Decision sent to some participants |
| `part/before-vote-log` | Handler placed the hold, vote not yet logged |
| `part/after-vote-log` | Vote logged, not yet sent (Sprint 1 test) |
| `part/after-commit-apply` | Commit applied, DONE not yet logged (Sprint 1 double-booking test) |
| `part/after-peer-abort-log` | Logged its own abort for a peer's PeerQuery, answer not yet sent (Sprint 2) |

## Timeouts

All in `proto.Config`: PrepareTimeout, Tp, ResendInterval, TermTimeout. Around 100ms in tests; timeout assertions allow 3x slack so they don't flake under `-race`.

- TermTimeout is how long a participant stays in doubt before it also asks its peers. 0 turns cooperative termination off. Otherwise it must be longer than PrepareTimeout, and `participant.New` refuses anything else: by then a live coordinator has decided or timed out, so a peer that hasn't voted can abort without undoing a transaction the coordinator could still commit.
- The harness fills each zero timeout of a partly set Config from DefaultConfig, except TermTimeout, where 0 means off.
- `harness.DefaultConfig` leaves TermTimeout at 0, so the Sprint 1 tests that expect an in-doubt participant to wait still hold. Tests of cooperative termination set it to 2 × PrepareTimeout.
- Harness tests on wal files use a 1s PrepareTimeout (`diskConfig`). Every vote there waits for an fsync, and an fsync occasionally takes well over 100ms.
