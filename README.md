# Distributed Key-Value Store with Chaos Testing

A fault-tolerant, linearizable key-value store built from scratch in Go on top of
a hand-written implementation of the [Raft](https://raft.github.io/raft.pdf)
consensus algorithm, plus a chaos harness that injects partitions, message loss,
reordering, delays, and crashes, and checks the resulting history for
linearizability.

The project uses only the Go standard library unless a dependency is clearly
justified.

## Goals

- **Correctness first.** Every invariant from Raft's Figure 2 is enforced, and
  the chaos harness tests for it on every run.
- **Crash safety.** Persistent state is checksummed (CRC32C), `fsync`ed, and
  written atomically, so a torn write is detected and recovered from.
  Corrupt data is never silently accepted.
- **Deterministic testing.** Networking and storage sit behind interfaces. Tests
  run whole clusters in one process over an in-memory network that can drop,
  delay, duplicate, and partition traffic.
- **Exactly-once client semantics.** Retried client requests are deduplicated
  with `(ClientID, SeqNum)` sessions held in the replicated state machine.

## Layout

```
cmd/kvnode       single KV server process (Raft node + KV service)
cmd/cluster      CLI to launch, inspect, and break a local cluster
pkg/raft         consensus core: election, replication, commit, apply
pkg/transport    Transport interface; in-memory chaos network + TCP/HTTP transport
pkg/storage      Storage interface; durable WAL + hard state + snapshots
pkg/kv           replicated KV state machine, client sessions, dedup
pkg/chaos        fault injection + linearizability checker
docs/            design documents
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full design spec.

## 10-Day Roadmap

| Day | Milestone | Key deliverables |
|-----|-----------|------------------|
| 1 | **Foundations** | Module, tooling, architecture spec, core types and interfaces (`raft`, `transport`, `storage`) |
| 2 | **Transport** | In-memory interceptable network (partition, drop, delay, reorder, duplicate) and a TCP/HTTP transport behind the same `Transport` interface |
| 3 | **Raft leader election** | Follower/candidate/leader states, randomized election timeouts, `RequestVote`, term handling, heartbeats; election safety tests under partitions |
| 4 | **Log replication** | `AppendEntries` consistency check, fast conflict backtracking, `nextIndex`/`matchIndex`, commit by majority (current-term entries only), apply loop |
| 5 | **Durable storage** | CRC32C-framed WAL segments, atomic `HardState` (temp file + `fsync` + `rename` + dir `fsync`), torn-write recovery, crash/restart tests |
| 6 | **Snapshots & compaction** | State-machine snapshots, log prefix compaction, `InstallSnapshot`, catching up lagging followers |
| 7 | **KV state machine + dedup** | `Get`/`Put`/`Append`/`Delete`, client sessions (`ClientID`, `SeqNum`), exactly-once apply, leader redirection, linearizable reads |
| 8 | **Chaos harness + linearizability verifier** | Randomized fault schedules, concurrent client workloads, history recording, a linearizability checker for the KV model |
| 9 | **Cluster CLI / dashboard** | `cmd/kvnode`, `cmd/cluster`: start/stop nodes, show leader/term/commit index, inject faults from the CLI, live status view |
| 10 | **Benchmarks & CI** | Throughput/latency benchmarks, `-race` soak runs, GitHub Actions running `make check` and chaos suites |

## Development

```sh
make check   # gofmt check + go vet + go test -race -v ./...
make test    # quick unit tests
make fmt-fix # format all files in place
```

Every change must pass `make check` with zero warnings.
