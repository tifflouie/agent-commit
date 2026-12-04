# Atomic Commit for Multi-Agent Bookings

15440 Fall 2026, Project 3. Tiffany Louie (tlouie2) and Su Li (suli)

## Problem Statement
Let’s say you need to go on a business trip, so you ask your agent to book a flight, a hotel, and a meeting through separate services. If one fails halfway, the traveler is left with a flight and no hotel. 

## Solution
We built a two-phase commit (2PC) component in Go. A coordinator books a flight, a hotel and a meeting through three separate booking agents as one transaction. So all three books or none do. 

Key design choices:
- **Durable**: every node writes a checksummed write-ahead log, fysnced before it acts, and rebuilds its state from that log after a crash.
- **Concurrent**: participants lock what a transaction touches before checking availability, with no-wait locks, so nothing overbooks and nothing deadlocks. 
- **Fault tolerant**: lost messages are resent, timeouts end stuck votes, and with cooperative termination, in-doubt participants can learn the outcome from each other while the coordinator is down. 
- **Tested under faults**: A seeded simulated network drops, duplicates, delays and partitions messages, and every named crash point in the protocol has a full-cluster test. 

The design doc is in [`docs/design.md`](docs/design.md) and the measurements are in
[`docs/benchmarks.md`](docs/benchmarks.md).

## Requirements
Go 1.22 or later. The Go module (`p3`) is in `src/`, so run every command
below from `src/`.