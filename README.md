# Atomic Commit for Multi-Agent Bookings

15440 Fall 2026, Project 3. Tiffany Louie (tlouie2) and Su Li (suli)

## Problem Statement
Let’s say you need to go on a business trip, so you ask your agent to book a flight, a hotel, and a meeting through separate services. If one fails halfway, the traveler is left with a flight and no hotel. 

## Solution
We built a two-phase commit (2PC) component in Go. A coordinator books a flight, a hotel and a meeting through three separate booking agents as one transaction. So all three book, or none do. 

Key design choices:
- **Durable**: every node logs each step before it acts, and rebuilds its state from that log after a crash. With a log directory set, the log is a checksummed write-ahead log, fsynced on every append; the demo and the default test harness keep logs in memory instead.
- **Concurrent**: participants lock what a transaction touches before checking availability, with no-wait locks, so nothing overbooks and nothing deadlocks. 
- **Fault tolerant**: lost messages are resent, timeouts end stuck votes, and with cooperative termination, in-doubt participants can learn the outcome from each other while the coordinator is down. 
- **Tested under faults**: A seeded simulated network drops, duplicates, delays and partitions messages, and every named crash point in the protocol has a full-cluster test. 

The design doc is in [`docs/design.md`](docs/design.md) and the measurements are in
[`docs/benchmarks.md`](docs/benchmarks.md).

## Requirements
Go 1.22 or later. The Go module (`p3`) is in `src/`, so run every command
below from `src/`.

## Run the demo
```
cd src
go run ./demo
```

Then open http://127.0.0.1:8440.

The page has four parts:
- **Trip buttons**: book a trip, book with a sold-out hotel (one agent votes no, so the whole trip aborts), or crash the coordinator mid-trip. 
- **Node cards**: each node's state, and each agent's options with how many are booked and held. 
- **Crash controls**: Kill, Restart and Isolate on each node's card, and Heal network next to the trip buttons.
    - **Kill** crashes the node: it stops and loses its memory, keeping only its log (in the demo, an in-memory log the harness holds on to). 
    - **Restart** brings a killed or crashed node back; it recovers from its log. 
    - **Isolate** cuts the node off from the network while it keeps running, like a partition.
    - **Heal network** reconnects isolated nodes; messages lost while they were cut off are resent.
- **Trips table**: what each node has logged about every trip, read from its log. 

Things to try:
1. **Coordinator crashes mid-trip**: the flight commits, and the hotel and calendar wait, then commit about 3s later by asking the flight agent. Click Restart on the coordinator: it reads its commit decision from its log, and its column turns from "committed, waiting for acks" to "committed". The Outcome column still says "coordinator crashed", because it shows what the client saw when the crash happened.
2. **Kill the hotel, then click Book a trip**: after about a second (the PrepareTimeout), the trip aborts with "prepare timeout" because the hotel never votes. Click Restart on the hotel, and the coordinator's column for that trip changes from "aborted, waiting for acks" to "aborted" once the hotel gets the abort. The next trip commits. 
3. **Isolate the calendar, then click Book a trip**: the calendar's card shows "isolated". It keeps running, but no messages reach it. After about a second, the trip aborts with "prepare timeout". Click Heal network: the "isolated" chip disappears, the coordinator's resent abort reaches the calendar, and the coordinator's column for that trip changes from "aborted, waiting for acks" to "aborted". The next trip commits. 

The demo never restocks: it's sized for about eight ordinary trips. After that, a pick starts landing on a full option and a plain Book a trip aborts with a no vote, so restart `go run ./demo` for a fresh run.

| Flag | Default | Meaning |
|---|---|---|
| `-seed` | `3` | Seed for the network and the agents' picks; the same seed replays the same picks |
| `-term` | `3s` | How long an in-doubt participant waits before asking its peers; `0` turns cooperative termination off, otherwise it must be longer than 1s (the PrepareTimeout) |
| `-addr` | `127.0.0.1:8440` | Where to serve the page; keep it on localhost, since the controls can kill nodes |

## Run the tests
```
cd src
go test ./...                       # everything
go test -race -count=1 ./...        # with the race detector, no cache
```
 
Useful variations:
 
```
go test -v -run '^TestIsolation$' ./harness                # one test
SEED=7 go test ./harness                                   # replay a run's network faults
SIMNET_TRACE=1 go test -v -run '^TestCompletionUnderMessageFaults$' ./harness   # print every message's fate
```
 
A failing test that runs on a random seed prints the `SEED=` command that reproduces it. Unit tests live next to
each package. The full-cluster tests are in `src/harness`: the property tests,
the crash tests for every named crash point, the torn-log test and the
cooperative termination tests.

## Run the benchmarks
```
cd src
go test -run '^$' -bench . -benchtime 1x ./bench/     # quick check that every benchmark runs
```
 
The commands that produced the numbers in `docs/benchmarks.md` (about 11
minutes in total):
 
```
go test -run '^$' -bench 'CommitLatency|Throughput|Logging|Retry' -benchtime 2s -count 5 ./bench/
go test -run '^$' -bench Recovery -benchtime 10x -count 3 ./bench/
go test -run '^$' -bench Blocking -benchtime 10x -count 3 ./bench/
```
 
They measure commit latency, throughput and abort rate, logging cost, retry
overhead under message loss, recovery time, and how long participants block
after a coordinator crash, with and without cooperative termination
(including the case where no participant knows the outcome).

## File structure
| Path | What it contains |
|---|---|
| `src/proto` | Types and interfaces shared by every package: messages, the `Handler` a booking service implements, the `Log` interface, and `Config` (all timeouts) |
| `src/coord` | The coordinator, plus the client API (`Begin`, `Stage`, `Commit`, `Abort`): logs BEGIN, DECISION and END, presumed abort, resends, and recovery from its log |
| `src/participant` | The participant library a service runs its `Handler` inside: locking, voting, the Tp timeout, recovery; `termination.go` is cooperative termination |
| `src/lockmanager` | No-wait, all-or-nothing lock manager, with an optional lock history for tests |
| `src/wal` | The durable log: checksummed records, fsync on every append, recovery from a torn tail |
| `src/memlog` | An in-memory log, used by unit tests, by the harness when no log directory is set, and by the demo |
| `src/simnet` | The seeded, fault-injecting network: drops, duplicates, delays and reordering, partitions |
| `src/crash` | Named crash points that tests (and the demo) can arm to stop a node at an exact step |
| `src/mockbook` | The booking service tests run against: capacity, holds and bookings per resource |
| `src/harness` | Starts a full cluster on simnet and can kill, restart and isolate nodes; holds the full-cluster tests (`properties_test.go`, `crash_coord_test.go`, `crash_part_test.go`, `torn_test.go`, `termination_test.go`, `harness_test.go`) |
| `src/agents` | The demo's scripted flight, hotel and calendar agents, which pick an option with a seeded generator |
| `src/demo` | `main.go` runs the demo; `status/` is the status page (`status.go`, `page.html`); `controls/` is the crash controls over HTTP |
| `src/bench` | Benchmarks for the seven performance metrics in our proposal |
| `docs/design.md` | The design: packages and owners, messages, logs, locking, recovery, cooperative termination, crash points and timeouts |
| `docs/benchmarks.md` | Benchmark results, setup and analysis |
| `docs/proposal.md`, `docs/P3 Proposal (from Gradescope).pdf` | Our project proposal |
| `docs/sprint-1-summary.md`, `docs/sprint-2-summary.md` | Sprint summaries |
| `AI_DISCLOSURE.md` | Each partner's AI tool usage disclosure |