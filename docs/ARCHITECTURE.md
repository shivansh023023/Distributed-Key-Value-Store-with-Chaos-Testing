# Architecture & Design Spec

Status: Day 1 baseline. The types and interfaces in this document match
`pkg/raft/types.go`, `pkg/transport/transport.go`, and `pkg/storage/storage.go`.
If the code and this document disagree, fix one of them in the same change.

---

## 1. System overview

```
        client (ClientID, SeqNum)
               │  Put/Get/Append/Delete
               ▼
   ┌───────────────────────────┐        ┌───────────────────────────┐
   │ kvnode (leader)           │  RPCs  │ kvnode (follower) × N-1   │
   │  ┌─────────┐ ApplyMsg     │◀──────▶│                           │
   │  │ pkg/kv  │◀──────┐      │        │  same stack               │
   │  └────┬────┘       │      │        └───────────────────────────┘
   │  Start(cmd)   ┌────┴────┐ │
   │       └──────▶│pkg/raft │ │
   │               └─┬─────┬─┘ │
   │      Transport  │     │ Storage
   │   ┌─────────────▼┐ ┌──▼──────────┐
   │   │pkg/transport │ │ pkg/storage │──▶ WAL + hardstate + snapshots (disk)
   │   └──────────────┘ └─────────────┘
   └───────────────────────────┘
```

Write path: the client sends a command to the leader. `kv` calls `raft.Start(cmd)`,
which appends to the local log (fsync) and replicates with `AppendEntries`. Once
a majority has the entry durably, the leader advances `commitIndex`. Every node
then delivers the entry on its apply channel as an `ApplyMsg`. `kv` applies it
deterministically, with dedup, and the leader answers the client.

## 2. Package layout

| Package | Responsibility | Depends on |
|---|---|---|
| `pkg/raft` | Shared types (`types.go`), then the consensus core: election, replication, commit, apply | stdlib only |
| `pkg/transport` | `Transport` / `RPCHandler` interfaces; in-memory chaos network; TCP/HTTP transport | `raft` (types) |
| `pkg/storage` | `Storage` interface; in-memory store; durable WAL + hard state + snapshots | `raft` (types) |
| `pkg/kv` | KV state machine, client sessions/dedup, snapshot encoding, client library | `raft` |
| `pkg/chaos` | Fault schedules, workload generator, history recorder, linearizability checker | all of the above |
| `cmd/kvnode` | One server process: wires TCP transport + disk storage + raft + kv | all `pkg/*` |
| `cmd/cluster` | Local cluster launcher, status view, CLI fault injection | `cmd/kvnode` binary, `pkg/kv` client |

**Dependency rule:** imports point toward `pkg/raft` and never the other way.
`transport` and `storage` import `raft` for its message types. As a result, the
consensus core cannot import them back. It declares the narrow interfaces it
consumes in `pkg/raft/raft.go`, following the Go idiom "accept interfaces,
define them at the consumer".

- **`raft.Transport`** has the three send methods. The lifecycle methods
  (`Serve`/`Close`) are omitted, because the wiring code owns the transport.
- **`raft.Storage`** has `LoadHardState`, `SaveHardState`, `LastIndex`, and
  `Term`. It grows as later milestones need more.
- **`HardState`** lives in `raft`, and `storage.HardState` is a type alias for
  it, so both packages name the same type.

Compile-time assertions keep the two sides in sync:

```go
// pkg/transport/raft_compat.go
var _ raft.Transport = (*MemTransport)(nil)
var _ raft.Transport = (*HTTPTransport)(nil)
var _ RPCHandler     = (*raft.Node)(nil)
// pkg/storage/storage.go
var _ raft.Storage = Storage(nil)
```

Tests that need concrete transports live in the external `raft_test` package
to avoid an import cycle. A test-only `export_test.go` exposes a leader hook
and the election deadline to them, without adding to the public API.
`cmd/kvnode` is the only place where concrete types are chosen and wired
together.

**Node concurrency model:**

- **One mutex** guards all consensus state.
- **Outbound RPCs** each run on their own goroutine and never hold the lock.
- **On reply,** the goroutine re-acquires the lock and re-checks
  `(state, currentTerm)` before acting.
- **`HardState` is written under the lock** before any RPC or reply reveals it.
  A failed write is fatal (panic, i.e. fail-stop).
- **Every goroutine is started through `goLocked`,** which refuses to start one
  after `Stop`. This makes `Stop`'s `WaitGroup.Wait` race-free, and `Stop`
  leaves no goroutines behind.

## 3. RPC & transport contract

### 3.1 RPC messages (`pkg/raft/types.go`)

```go
type NodeID string
const None NodeID = ""

type LogEntry struct {
    Index uint64    // 1-based; index 0/term 0 is a virtual sentinel
    Term  uint64
    Type  EntryType // EntryNormal | EntryNoop
    Data  []byte
}

type RequestVoteArgs struct {
    Term         uint64
    CandidateID  NodeID
    LastLogIndex uint64
    LastLogTerm  uint64
}
type RequestVoteReply struct {
    Term        uint64
    VoteGranted bool
}

type AppendEntriesArgs struct {
    Term         uint64
    LeaderID     NodeID
    PrevLogIndex uint64
    PrevLogTerm  uint64
    Entries      []LogEntry // empty = heartbeat
    LeaderCommit uint64
}
type AppendEntriesReply struct {
    Term          uint64
    Success       bool
    ConflictTerm  uint64 // fast backup (§5.3): 0 if follower log too short
    ConflictIndex uint64 // first index of ConflictTerm, or len(log)+1
}

type InstallSnapshotArgs struct {
    Term              uint64
    LeaderID          NodeID
    LastIncludedIndex uint64
    LastIncludedTerm  uint64
    Data              []byte // whole snapshot, single message (no Offset/Done chunking)
}
type InstallSnapshotReply struct {
    Term uint64
}

type ApplyMsg struct {
    CommandValid  bool
    Command       []byte
    CommandIndex  uint64
    CommandTerm   uint64
    SnapshotValid bool
    Snapshot      []byte
    SnapshotIndex uint64
    SnapshotTerm  uint64
}
```

Design notes:

- **Zero values are safe.** The zero `State` is `Follower`, the zero `NodeID` is
  `None`, and zero replies are negative (no vote, no success). The unit tests
  check this.
- **Fast backup.** On a failed `AppendEntries`, the follower returns
  `ConflictTerm`/`ConflictIndex`. The leader then jumps `nextIndex` past the
  whole conflicting term in one round trip instead of one entry at a time.
  Without this, a follower that is far behind takes O(log length) round trips
  to catch up.
- **Single-shot snapshots.** KV snapshots are small. A single message avoids
  tracking state for partial transfers. Chunking can be added later without
  changing `Transport`.
- **`EntryNoop`.** A new leader appends a no-op entry so it can commit an entry
  from its own term (Figure 8). This is also required before serving ReadIndex
  reads (§5.3).

### 3.2 Interfaces (`pkg/transport/transport.go`)

```go
type RPCHandler interface {
    HandleRequestVote(ctx context.Context, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
    HandleAppendEntries(ctx context.Context, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
    HandleInstallSnapshot(ctx context.Context, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error)
}

type Transport interface {
    LocalID() raft.NodeID
    RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
    AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
    InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error)
    Serve(h RPCHandler) error
    Close() error
}

var ErrUnreachable, ErrUnknownPeer, ErrClosed error
```

Contract:

1. All methods are safe for concurrent use. Outbound calls honor `ctx`.
2. **An error does not mean "not delivered".** The peer may have processed the
   request and only the reply was lost. Raft RPCs are idempotent, so the caller
   retries. This is the reason the RPC handlers must be idempotent.
3. There is no ordering or uniqueness guarantee. Raft must tolerate reordered,
   duplicated, and stale messages. A stale term is rejected, and a duplicate
   append of an identical entry is a no-op.
4. Neither side mutates or retains messages after handing them off.
5. Handler errors mean the node could not process the request (e.g. it is
   shutting down). A Raft "no" is a normal reply with a nil error.

### 3.3 Implementations (Day 2)

**In-memory network (`transport.Network`, `transport.MemTransport`).** One
`Network` holds an endpoint per node, created with `AddNode(id)`. Calling
`AddNode` again for a closed id simulates a restart.

Every RPC is planned in one critical section. That section draws exactly six
values from the network's seeded PCG RNG: request drop, request delay,
duplicate, duplicate delay, reply drop, and reply delay. The same seed with the
same call order gives the same faults. A failing chaos run prints its seed for
replay. The round trip runs on its own goroutine, so the caller can return as
soon as `ctx` is done while the message stays in flight, as a real packet
would.

| Fault | API | Semantics |
|---|---|---|
| Drop request | `LinkConfig.DropRequestProb` | Handler never runs. Caller gets `ErrUnreachable` after the sampled delay. |
| Drop reply | `LinkConfig.DropReplyProb` | Handler **runs**. Caller gets `ErrUnreachable` (exercises contract item 2). |
| Latency, reordering | `LinkConfig.MinLatency/MaxLatency` | Uniform per leg, per message. Jitter makes messages overtake each other. |
| Duplication | `LinkConfig.DuplicateProb` | A second copy is delivered later. Its reply is discarded. |
| One-way partition | `BlockLink(a, b)` | RPCs that **a initiates** to b fail. b→a RPCs still work. |
| Isolation | `Isolate(id)` / `Reconnect(id)` | All links to and from `id` are blocked. |
| Group split | `Partition([]{1,2}, []{3,4,5})` | No RPCs across groups. Unlisted nodes are unaffected. |
| Heal | `Heal()` | Clears partitions. Link fault configs are kept. |

Link configs apply per directed link (`SetLinkConfig`), with a fallback
(`SetDefaultLinkConfig`).

Partitions are modeled at the **connection** level because the real transport
uses TCP. A one-way packet loss on TCP breaks the connection in both
directions. A realistic asymmetric fault is something like a firewall that
blocks new connections from a to b while b's connections to a keep working.

Partition state is checked when each leg is **delivered**, so changing the
partition mid-flight affects messages already in transit.

Messages are deep-copied on send, on every delivery, and on reply. This
simulates serialization and catches aliasing bugs, such as a leader mutating
an `Entries` slice that a follower still holds.

`Network.Close` cancels every handler context, aborts every pending delay, and
waits for all delivery goroutines to exit, so tests can assert that no
goroutines leak.

**HTTP transport (`transport.HTTPTransport`).** Uses HTTP/1.1 with
`encoding/gob` bodies:

- **Routes:** `POST /raft/v1/{request-vote,append-entries,install-snapshot}`.
  The `v1` prefix allows rolling upgrades.
- **Status codes:** 200 carries a gob reply, 400 means the request could not be
  decoded, and 503 means the handler returned an error. Any non-200 status
  reaches the caller as `ErrUnreachable`.
- **Deadline propagation:** the caller's *remaining* budget is sent as
  `X-Raft-Timeout: 142.5ms`. This is a relative duration, because clocks on
  different nodes differ. The server derives the handler context from it. The
  client disconnecting also cancels the handler context.
- **Connections:** keep-alive, with `MaxIdleConnsPerHost: 64` instead of Go's
  default of 2, and no proxy. Request and reply bodies are capped by
  `MaxMessageBytes` (64 MiB by default).
- **Lifecycle:** `NewHTTPTransport` binds the listener immediately, so `Addr()`
  works with port 0. `Serve` starts the server in the background.
- **Graceful `Shutdown(ctx)`:** outbound calls fail with `ErrClosed` at once,
  and the listener stops. In-flight inbound handlers may finish until `ctx`
  ends. After that their contexts are canceled and connections are closed
  forcibly. `Close()` is `Shutdown` with no drain period.

### 3.4 Replication engine (Day 4)

- **Per-term leader state.** `nextIndex`, `matchIndex`, in-flight counts, and
  pending flags live in a `leaderState` created on each election win. RPC
  goroutines capture the pointer of the term they were sent in. A late reply
  for an older leadership fails the `n.lead == ls` check and is dropped.
- **Send triggers.**
  - Every heartbeat tick sends to every peer. The tick carries any missing
    entries, so it doubles as the retry for lost RPCs.
  - `Propose` sends immediately while a peer has fewer than 4 RPCs in flight.
    Otherwise it marks the peer pending.
  - Each reply sends the next batch at once (up to `MaxEntriesPerAppend`,
    default 64) while the follower is behind.
- **Reply handling tolerates any order.**
  - On success, `matchIndex = max(matchIndex, prev+len(entries))`, and
    `nextIndex` never moves backwards.
  - A rejection whose `PrevLogIndex <= matchIndex` is stale and ignored.
  - Backoff uses `ConflictTerm`/`ConflictIndex`, found by binary search over
    the log, since terms never decrease along a log. This is O(#terms) round
    trips.
- **Receiver.** Truncates only at the first entry whose term differs, so late
  or duplicated requests cause no writes. Appends durably before replying
  `Success`. Sets `commitIndex = min(LeaderCommit, prev+len(entries))`, and
  never lowers it. Truncating a committed entry panics: it would mean a safety
  bug.
- **Commitment.** The leader commits the highest N on a majority with
  `log[N].Term == currentTerm`. A no-op entry is appended on every election
  win so this happens without waiting for a client write.
- **Apply loop.** A single goroutine, the only writer of `lastApplied`, reads
  committed entries under the lock and sends them on `ApplyCh` without it.
  `Stop` unblocks a stuck send. No-op entries advance `lastApplied` but are not
  delivered, so the state machine sees only client commands, in increasing
  index order.

### 3.5 Snapshots in the consensus core (Day 6)

**Local snapshots.** The state machine calls `Node.Snapshot(index, data)`
after applying `index`. Raft rejects the call (`ErrSnapshotIndex`) in two
cases:

- `index` is past what has been handed to the state machine. This is tracked
  by `dispatched`, which is set *before* the `ApplyCh` send, so a consumer
  snapshotting right after receiving an entry is never wrongly refused.
- `index` is at or below the current snapshot.

**Index arithmetic.** `snapIndex`/`snapTerm` mirror storage, whose
`FirstIndex = snapIndex + 1`. Only the boundary `snapIndex` still answers
`Term`.

- The leader's backoff search covers `[snapIndex, upTo]`.
- The follower's conflict hint covers `(snapIndex, upTo]`.
- An `AppendEntries` whose `PrevLogIndex < snapIndex` drops the entries that
  overlap the snapshot, which are committed and therefore identical by Leader
  Completeness, and continues from the boundary.

**Leader side.** When `nextIndex <= snapIndex`, the leader sends
`InstallSnapshot` instead, with at most one in flight per peer. While it is
in flight, heartbeat ticks send bare `AppendEntries` anchored at the
snapshot boundary, so the follower keeps hearing from the leader. On a
successful reply, `matchIndex = max(matchIndex, LastIncludedIndex)` and
`nextIndex = max(nextIndex, matchIndex+1)`, with the same stale-reply
fencing as `AppendEntries`.

**Follower side.**

- Applies the term rules and resets the election timer for a valid leader.
- Ignores a snapshot at or below `commitIndex`. This makes duplicates and
  reorderings harmless, and keeps the state machine from moving backwards.
- Otherwise persists through `SaveSnapshot` before replying, raises
  `commitIndex`, and queues the snapshot as `pendingSnap`.

**Delivery.** `applyLoop` always delivers a pending snapshot before any
further entry, and moves `lastApplied` to its index. On restart, `New` loads
the stored snapshot and queues it, so the state machine receives it first,
followed by exactly the entries after it.

### 3.6 KV service (Day 7)

**Entries.** A `kv.Command` (`Op`, `Key`, `Value`, `ClientID`, `SeqNum`) is
the Raft entry payload. It uses a versioned, deterministic binary encoding.
The snapshot holds the KV map **and** the session table, encoded in sorted
key order, so identical states produce identical bytes.

**`Server.Do(ctx, cmd)` steps:**

1. Under the server lock, `Propose` the command. If this node is not the
   leader, reply `ErrWrongLeader` with a `LeaderHint`.
2. Register a waiter `(term, ClientID, SeqNum)` at the returned index, while
   still holding the same lock. The apply goroutine therefore cannot apply
   the entry before its waiter exists.
3. Wait for the waiter, `ctx`, or `Stop`. The lock order is the server
   lock, then Raft's lock. Raft never calls back into the server while
   holding its own lock.

**Waiter resolution.** A waiter gets a result only from *its own* entry:
same index, term, client, and sequence number. Otherwise it gets
`ErrWrongLeader`, never another client's result. Three paths resolve
waiters:

- **Apply, same index.** The entry at the index is checked against the
  waiter. A different entry means the request lost its slot.
- **Apply, later index.** Every waiter at a lower index whose entry was never
  delivered is resolved. That slot went to a new leader's no-op, which the
  state machine never sees, so without this rule such waiters would hang.
- **Leadership watcher** (every 50ms). Fails waiters as soon as the node is no
  longer leader of the term they were proposed in.

An installed snapshot resolves every waiter at or below its index.
Retrying is safe because the restored session table answers duplicates.

**Exactly once.** Writes (`Put`/`Append`/`Delete`) with
`SeqNum == lastSeq` return the cached reply. Writes with `SeqNum < lastSeq`
return `ErrStaleRequest`. `Get` is never cached: each execution reads the
state at its own commit point. Client `SeqNum`s still increase across all
operations.

**Snapshots.** After `SnapshotThreshold` applied commands, the apply
goroutine calls `node.Snapshot(index, encodeState(...))`.

**Client.** A random 64-bit `ClientID` and one outstanding operation at a
time, because the server caches only the latest reply per client.

- Every attempt at an operation reuses its `(ClientID, SeqNum)`.
- Each attempt has its own timeout, because a minority-side leader accepts a
  request it can never commit.
- A `LeaderHint` is followed directly, but at most once per server per round,
  so two confused servers can't bounce the client forever.
- Otherwise the client moves to the next server, backing off exponentially
  (10–200ms) after each full round.
- Transport is pluggable through `kv.Caller`.

## 4. On-disk persistence format (Day 5)

### 4.1 Directory layout

```
<data-dir>/
  hardstate                      current HardState (replaced atomically)
  wal/
    0000000000000001-0000000000000001.wal   <seq>-<firstIndex>, 16 hex digits each
    0000000000000002-0000000000001001.wal
  snapshot                       current snapshot + WAL cut-off (replaced atomically)
```

Segments are replayed in `seq` (creation) order, **not** by first index.
Logical truncation (§4.3) can make a newer segment start at a lower index than
an older one. Sorting by index would then replay history out of order.
(Changed from the Day 1 draft, which named segments by first index alone.)

Byte order is little-endian everywhere. All checksums are **CRC32C**
(Castagnoli, `hash/crc32.MakeTable(crc32.Castagnoli)`), which modern CPUs
compute in hardware via SSE4.2 or ARMv8 CRC instructions.

### 4.2 HardState: atomic replace

```
offset  size  field
0       4     magic "KVHS"
4       1     version (=1)
5       8     currentTerm  u64
13      2     votedForLen  u16
15      n     votedFor     bytes (UTF-8 NodeID; n=0 means None)
15+n    4     crc32c over bytes [0, 15+n)
```

Write protocol:

1. Write the full record to `hardstate.tmp` (`O_CREAT|O_TRUNC|O_WRONLY`).
2. Call `fsync(hardstate.tmp)` so the data is durable.
3. Call `rename(hardstate.tmp, hardstate)`. On POSIX this is atomic: a reader
   sees either the old file or the new one.
4. Call `fsync(<data-dir>)`. Without this step the rename itself may not
   survive a crash.

Load: a stale `hardstate.tmp` is deleted, since it was never committed by a
rename. If `hardstate` is missing and the WAL is empty, this is a fresh node
and the zero value is returned. If `hardstate` is missing but the WAL is not
empty, or if the CRC fails or the magic or version is bad, load returns
`ErrCorrupt`. Because of the rename protocol a torn write cannot appear in
`hardstate`, so a bad checksum there means media corruption, and the node
refuses to start.

### 4.3 WAL: framed, append-only records

Segment header (16 bytes): `magic "KVWL"` (4) · `version u32` (4) ·
`firstIndex u64` (8).

Each record:

```
┌──────────┬──────────┬────────────────────────────────────────────┐
│ len u32  │ crc u32  │ payload (len bytes)                        │
└──────────┴──────────┴────────────────────────────────────────────┘
payload = recType u8 | index u64 | term u64 | entryType u8 | data
crc     = crc32c(len bytes ‖ payload)   (covers the length so a corrupted
                                          length field is also detected)
```

- `len` is capped at `MaxRecordSize` (64 MiB). A larger value is treated as
  garbage, so a corrupted length never triggers a huge allocation.
- **`Append(entries)`** writes all records with one buffered `write`, then
  calls `fsync` once. This is group commit, and returns only after `fsync`
  succeeds.
- **Truncation is logical, not in-place.** When replay finds an entry whose
  `index ≤` the highest index seen so far, it discards every entry with index
  `≥` that index and keeps the new one. Conflict truncation is therefore just
  an append, and no bytes already on disk are ever modified.
- **Rotation:** when a segment exceeds 64 MiB, a new segment is created with the
  same temp → fsync → rename → dir-fsync sequence.
- **Compaction:** after a snapshot is durable, segments whose entries are all
  `≤ LastIncludedIndex` are deleted.

Recovery procedure (`storage.Open`), run in `seq` order over all segments:

1. **Check the segment header.** Its magic, version, and first index must
   match the file name. Segments are created via temp file, fsync, and rename,
   so a damaged header is always corruption.
2. **Decode frames until EOF.** EOF exactly at a frame boundary is a clean end.
3. **When a frame fails to decode,** classify the damage:
   - **Torn tail, repaired.** Only in the **newest** segment, and only if the
     damaged region runs to EOF and is either:
     - all zero bytes (allocated but never written), or
     - an incomplete frame (EOF inside its header or payload) with **no valid
       frame anywhere after it**. This test catches a bit flip in the length
       field of a *middle* frame, which also looks like "runs past EOF", but
       has intact frames following it.

     That `Append` never returned, so nothing was acknowledged. Truncate the
     file to the end of the last good frame, `fsync`, and continue.
   - **Corruption, fail-stop.** Everything else returns `ErrCorrupt`, and the
     node refuses to start:
     - a complete frame with a bad checksum, *even the final one*;
     - damage followed by valid data;
     - any damage in an older segment.

     With ordered-data journaling (the ext4 and XFS default), a crash leaves a
     short file, not garbage inside a full-length frame. So a bad complete
     frame means media corruption of a record that may already be
     acknowledged. (Tightened from the Day 1 draft, which treated any
     last-segment damage as torn.)
4. **Rebuild the log.** Apply the supersede rule, then check that the log
   has no gaps and that terms never decrease. Either violation returns
   `ErrCorrupt`.
5. **Check HardState.** Log entries without a `hardstate` file are
   `ErrCorrupt`, because Raft always persists its term before appending.

**fsync failures are fatal.** If `fsync` returns an error, the node stops
(fail-stop) and does not retry. After a failed fsync, Linux may mark dirty
pages clean and drop them, so a later "successful" fsync can hide lost data.
PostgreSQL hit exactly this in 2018 ("fsyncgate").

### 4.4 Snapshots and compaction (Day 6)

```
offset  size  field
0       4     magic "KVSN"
4       1     version (=1)
5       8     lastIncludedIndex
13      8     lastIncludedTerm
21      8     walSeq     WAL segments with seq < walSeq are void
29      8     dataLen
37      n     data
37+n    4     crc32c over bytes [0, 37+n)
```

There is a single `snapshot` file, replaced with the same temp → fsync →
rename → dir-fsync protocol as `hardstate`. There is no fallback to an older
snapshot. The WAL segments an older snapshot would need may already be
deleted, so a corrupt snapshot is `ErrCorrupt` and the node does not start.

`SaveSnapshot(snap)` follows §7. If the log has an entry at
`LastIncludedIndex` with `LastIncludedTerm`, the entries after it are kept.
Otherwise the whole log is discarded. The one atomic step is the snapshot
rename, which publishes `walSeq` along with the snapshot:

- **Matching entry (keep the suffix).** `walSeq` moves past the longest
  *prefix* of segments whose records are all `<= LastIncludedIndex`. Only a
  prefix is safe. A fully covered segment that comes *after* an uncovered one
  may hold the records that supersede stale entries in the older segment.
  Deleting it would bring them back.
- **No matching entry (discard everything).** A fresh segment S is created
  first, and the snapshot names it: `walSeq = S`. Once the rename lands, no
  old record can be replayed, including the conflicting ones above
  `LastIncludedIndex`. If a crash comes before the rename, the old snapshot
  still governs and S is simply empty.
- **Deleting void segments** afterwards is cleanup only. `Open` finishes it
  if a crash interrupts it.

`Open` loads `hardstate`, then `snapshot`, deletes void segments, and
replays the rest. A record at or below `LastIncludedIndex` is not kept, but
it still clears any post-snapshot entries replayed before it. That is the
supersede rule, anchored at the snapshot. Term order is checked once, on the
final log, starting from `LastIncludedTerm`.

### 4.5 Persist-before-respond ordering

| Event | Must be durable **before** |
|---|---|
| Candidate increments term and votes for itself | sending any `RequestVote` |
| Node sees a higher term or grants a vote | replying to the RPC |
| Follower appends or truncates entries | replying `Success=true` |
| Leader appends a client command | counting itself toward the commit majority |
| Snapshot installed (and log compacted) | replying to `InstallSnapshot` and delivering it on `ApplyCh` |

## 5. Core invariants & failure modes

### 5.1 Raft safety properties (Figure 3), and how each is enforced

| Property | Enforcement |
|---|---|
| **Election Safety:** at most one leader per term | `votedFor` is persisted before the vote is granted. A majority is needed to win, and any two majorities intersect. |
| **Leader Append-Only:** a leader never overwrites or deletes its own entries | Only the follower path truncates. The leader path only appends. |
| **Log Matching:** same (index, term) implies identical prefix | `AppendEntries` consistency check on `(PrevLogIndex, PrevLogTerm)`. A follower truncates only on a real conflict, never because of a stale or duplicate RPC. |
| **Leader Completeness:** committed entries are present in all future leaders | A vote is granted only if the candidate's log is at least as up to date: compare last term first, then last index (§5.4.1). |
| **State Machine Safety:** no two nodes apply different commands at one index | Commit only by counting replicas of **current-term** entries (Figure 8). `lastApplied ≤ commitIndex` and both only increase. Entries are applied in order from a single goroutine. |

Other invariants checked by the test suite: `currentTerm` never decreases,
`commitIndex` never decreases, and a node in state `Leader` has
`votedFor == self` for its term.

### 5.2 Split-brain prevention

A partitioned old leader can still believe it is leader, but it cannot
**commit**: commit needs a majority, and the majority is on the other side
electing a newer term. When the partition heals, the old leader sees the
higher term in a reply or request, steps down, and its uncommitted entries are
overwritten. Its clients get errors or time out, then retry against the new
leader, and dedup (§5.4) makes those retries safe.

**CheckQuorum:** a leader that has not heard from a majority within an election
timeout steps down on its own. This limits how long clients can be stuck
talking to a leader that cannot make progress.

### 5.3 Stale leader reads

Serving a `Get` from local state on a node that *thinks* it is leader can return
stale data if a newer leader exists. Options:

1. **Reads through the log (default, Day 7).** A `Get` is a log entry. It is
   linearizable because the read is ordered with writes by consensus. Cost: one
   replication round plus an fsync per read.
2. **ReadIndex (optimization).** The leader records `readIndex = commitIndex`,
   confirms it is still leader with a heartbeat round acknowledged by a
   majority, waits until `lastApplied ≥ readIndex`, then reads locally. This
   requires that the leader has already committed an entry in its own term,
   which the no-op guarantees.
3. **Leader leases: rejected.** Leases assume bounded clock drift and pause
   time. The chaos harness deliberately violates that (GC pauses, frozen
   nodes), and correctness must not depend on clocks.

### 5.4 Client retry deduplication

Each client has a random 64-bit `ClientID` and a `SeqNum` that increases with
every request. The client has at most one request outstanding and retries the
same `(ClientID, SeqNum)` until it gets an answer.

The state machine keeps `sessions map[ClientID]{LastSeq, LastResult}`. On apply:

- `seq ≤ LastSeq`: this is a duplicate. Do not re-execute. If `seq == LastSeq`,
  return the cached `LastResult`.
- `seq > LastSeq`: execute the command, then record `LastSeq` and `LastResult`.

Only writes are deduplicated. A `Get` re-executes at its own commit point,
which is still linearizable, and it never touches the session table.

Dedup runs **inside the deterministic apply path**, so every replica makes the
same decision. The session table is **part of the snapshot**, because otherwise
a node restored from a snapshot would re-execute retries. Without dedup,
"timeout and retry" on `Append` would apply the append twice.
Known limitation: sessions are never evicted, so memory grows with the number
of distinct clients.

### 5.5 Failure-mode matrix

| Failure | Expected behavior |
|---|---|
| Crash before `fsync` returns | The write was never acknowledged. A torn tail is truncated on recovery. |
| Crash after `fsync`, before reply | The state is durable. The peer retries, and the idempotent handler returns the same result. |
| Torn or corrupted last WAL record | Detected by CRC or short read, then truncated. Startup continues. |
| Corruption in a sealed segment or in `hardstate` | `ErrCorrupt`. The node refuses to start and needs an operator or re-replication. |
| `fsync` error | Fail-stop. Never retried. |
| Leader in minority partition | Cannot commit. Steps down via CheckQuorum or on seeing a higher term. |
| Follower with divergent log | Fast backup locates the conflict. The follower truncates and accepts the leader's suffix. |
| Lost, duplicated, or reordered RPCs | Term checks plus idempotent handlers. Retries are driven by heartbeats. |
| Lost client reply | Client retries with the same `SeqNum`. Dedup returns the cached result. |
| Leader paused (GC, SIGSTOP) | Others elect a new leader in a higher term. On resume the old leader is fenced by term. |
| Follower lags past the compaction point | Leader sends `InstallSnapshot`. |
| Rejoining node with inflated term (disruption) | Correct but disruptive: it forces a re-election. PreVote (§9.6 of the Raft thesis) is a stretch goal for Day 3. |

## 6. Testing strategy

- **Unit tests** for each package, using the in-memory transport and in-memory
  storage.
- **Cluster tests** run 3 or 5 nodes in one process over `transport.Network`,
  with partitions and crash/restart. A crash is simulated by discarding the
  node's in-memory state and keeping only its `Storage`.
- **Chaos and linearizability (Day 8):** a seeded random fault schedule plus
  concurrent clients. Every operation's `[invoke, return]` interval is
  recorded, and the history is checked against a sequential KV model.
- **Gate:** `make check` (gofmt, `go vet`, `go test -race ./...`) must pass on
  every commit.
