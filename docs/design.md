# P3 design freeze (Sprint 1)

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
| `mockbook` | Booking service used as the Handler in tests | Tiffany |

## Concurrency model

Each node runs in one event-loop goroutine. Timers, incoming messages, and client calls are events sent into that loop; nothing else touches node state. A crash point panics with `crash.Crashed`, the loop recovers it, and the node stops for good. The harness restarts it by calling `New` again with the same Log, Hooks, and (for participants) Handler.

## Messages

No message IDs. A message is identified by (Tx, Type, From). Each transaction sends one Prepare per participant (Stage collects ops, Commit sends them), and resends are exact copies.

| Message | When a repeat arrives |
| --- | --- |
| Prepare | Resend the logged vote; don't call the Handler again |
| Vote | Already recorded; ignore |
| Decision | Already logged and applied; ack again |
| Ack | Already counted; ignore |
| Query | Answer with the decision again |

Other rules:

- A Prepare that arrives after the participant already aborted gets a no vote.
- A Decision for a transaction the participant never prepared just gets an ack.
- A Query for a transaction with no logged decision gets abort (presumed abort).

## Logs

- Framing: `[length uint32][crc32 uint32][payload]`. Replay stops at the first short or bad record and truncates there.
- Payload: one JSON-encoded `Record` per Append (`coord.Record`, `participant.Record`).
- Coordinator: BEGIN(tx, participants) before any Prepare; DECISION fsynced before any Decision is sent; END once every participant acks.
- Participant: PREPARED(tx, resources, vote) fsynced before the vote is sent; DECISION before calling Commit or Abort; DONE after.

## Handler and locking

- The library calls `Resources`, takes the locks, then calls `Prepare`, so the final availability check runs under the locks (TA 1). The lock manager is a stub in Sprint 1.
- Handler state lives outside the node, like a real booking service, and survives restarts.
- `Commit` and `Abort` must be safe to call more than once for the same tx.

## Recovery

- Coordinator: DECISION without END means resend the decision; BEGIN without DECISION means log abort and send it. New transactions are refused until recovery finishes. TxIDs resume after the highest logged ID.
- Participant: restore prepared transactions and re-take their locks from the logged resources before accepting any message (TA 1), then send Query for each in-doubt transaction.

## Crash points

| Point | Where |
| --- | --- |
| `coord/before-decision-log` | Votes collected, decision not yet logged |
| `coord/after-decision-log` | Decision logged, nothing sent (Sprint 1 test) |
| `coord/after-partial-decision-send` | Decision sent to some participants |
| `part/before-vote-log` | Handler placed the hold, vote not yet logged |
| `part/after-vote-log` | Vote logged, not yet sent (Sprint 1 test) |
| `part/after-commit-apply` | Commit applied, DONE not yet logged (Sprint 1 double-booking test) |

## Timeouts

All in `proto.Config`: PrepareTimeout, Tp, ResendInterval. Around 100ms in tests; timeout assertions allow 3x slack so they don't flake under `-race`.
