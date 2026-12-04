// Package storage persists the Raft state that must survive crashes: the
// HardState (currentTerm, votedFor), the log, and the latest snapshot.
//
// The durable implementation (Day 5) uses CRC32C-framed WAL segments for the
// log and an atomically replaced file for HardState. An in-memory
// implementation backs unit tests and simulated crashes in the chaos harness.
// See docs/ARCHITECTURE.md §4 for the on-disk format.
package storage

import (
	"errors"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// Sentinel errors returned by Storage implementations. Callers compare with
// errors.Is.
var (
	// ErrCompacted means the requested index precedes FirstIndex because it
	// was folded into a snapshot. The leader must send InstallSnapshot.
	ErrCompacted = errors.New("storage: requested index is compacted")
	// ErrUnavailable means the requested index is beyond LastIndex.
	ErrUnavailable = errors.New("storage: requested index is unavailable")
	// ErrCorrupt means persisted data failed checksum or structural
	// validation in a way that cannot be explained by a torn final write.
	// The node must refuse to start rather than run on bad state.
	ErrCorrupt = errors.New("storage: data corruption detected")
	// ErrClosed means the storage has been closed.
	ErrClosed = errors.New("storage: closed")
)

// HardState is the Raft state that must be durable before a node answers any
// RPC. It is defined in package raft, which consumes it, and aliased here so
// storage implementations can name it without qualification.
type HardState = raft.HardState

// Storage implementations automatically satisfy the narrower interface the
// consensus core depends on.
var _ raft.Storage = Storage(nil)

// SnapshotMeta describes the log position a snapshot replaces.
type SnapshotMeta struct {
	LastIncludedIndex uint64 // last log index folded into the snapshot
	LastIncludedTerm  uint64 // term of LastIncludedIndex
}

// Storage is the durability boundary for a single Raft node.
//
// Durability contract: when a mutating method returns nil, its effect has
// been made durable (fsynced). Raft depends on this. It may not reply
// VoteGranted or AppendEntries Success until the corresponding state is on
// stable storage.
//
// Implementations need not be safe for concurrent use. The Raft core
// serializes all calls through its own lock.
type Storage interface {
	// LoadHardState returns the persisted HardState, or the zero value if
	// none has ever been saved.
	LoadHardState() (HardState, error)
	// SaveHardState durably and atomically replaces the HardState. After a
	// crash, either the old or the new value is observed, never a mix.
	SaveHardState(hs HardState) error

	// FirstIndex returns the index of the first entry still in the log,
	// i.e. snapshot LastIncludedIndex + 1 (1 if there is no snapshot).
	FirstIndex() (uint64, error)
	// LastIndex returns the index of the last entry in the log, or the
	// snapshot's LastIncludedIndex if the log is empty.
	LastIndex() (uint64, error)
	// Term returns the term of the entry at index i. It also answers for
	// i == snapshot LastIncludedIndex (and i == 0, returning 0), which
	// AppendEntries needs for the PrevLogTerm check.
	Term(i uint64) (uint64, error)
	// Entries returns the entries in the half-open range [lo, hi).
	// It returns ErrCompacted if lo < FirstIndex and ErrUnavailable if
	// hi > LastIndex+1. The returned slice and each entry's Data are
	// owned by the caller: later Appends must not modify them, because
	// Raft hands them to RPC goroutines and the state machine.
	Entries(lo, hi uint64) ([]raft.LogEntry, error)

	// Append durably appends entries, which must be contiguous. If
	// entries[0].Index <= LastIndex, every existing entry at or after
	// entries[0].Index is discarded first (conflict truncation, Figure 2
	// AppendEntries step 3). Appending with a gap returns an error.
	Append(entries []raft.LogEntry) error

	// SaveSnapshot durably stores a snapshot and discards all log entries
	// with index <= meta.LastIncludedIndex. Entries after it are kept if
	// their prefix matches (Raft §7, InstallSnapshot steps 6-7).
	SaveSnapshot(meta SnapshotMeta, data []byte) error
	// LoadSnapshot returns the most recent snapshot. It returns a zero meta
	// and nil data if no snapshot exists.
	LoadSnapshot() (SnapshotMeta, []byte, error)

	// Close releases resources. Further calls return ErrClosed.
	Close() error
}
