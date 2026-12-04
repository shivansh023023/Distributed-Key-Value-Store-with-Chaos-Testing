package transport

import (
	"context"
	"errors"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// ErrAlreadyServing is returned when Serve is called more than once.
var ErrAlreadyServing = errors.New("transport: Serve already called")

// errNilArgs is returned when an outbound call is given nil args.
var errNilArgs = errors.New("transport: nil args")

// rpc describes one RPC type so that both transports can share a single
// generic code path for all three Raft RPCs instead of triplicating it.
type rpc[A, R any] struct {
	name   string // human-readable, for errors
	path   string // HTTP route suffix
	cloneA func(*A) *A
	cloneR func(*R) *R
	invoke func(RPCHandler, context.Context, *A) (*R, error)
}

var (
	rpcRequestVote = rpc[raft.RequestVoteArgs, raft.RequestVoteReply]{
		name:   "RequestVote",
		path:   "request-vote",
		cloneA: cloneRequestVoteArgs,
		cloneR: cloneRequestVoteReply,
		invoke: RPCHandler.HandleRequestVote,
	}
	rpcAppendEntries = rpc[raft.AppendEntriesArgs, raft.AppendEntriesReply]{
		name:   "AppendEntries",
		path:   "append-entries",
		cloneA: cloneAppendEntriesArgs,
		cloneR: cloneAppendEntriesReply,
		invoke: RPCHandler.HandleAppendEntries,
	}
	rpcInstallSnapshot = rpc[raft.InstallSnapshotArgs, raft.InstallSnapshotReply]{
		name:   "InstallSnapshot",
		path:   "install-snapshot",
		cloneA: cloneInstallSnapshotArgs,
		cloneR: cloneInstallSnapshotReply,
		invoke: RPCHandler.HandleInstallSnapshot,
	}
)

// Deep-copy helpers. The in-memory transport copies every message at each
// hop to mimic serialization. Without that, a leader that reuses an
// Entries slice after sending would silently corrupt the follower's log in
// tests, but not in production, and the bug would hide until deployment.
//
// nil is preserved as nil so that copies are indistinguishable from the
// originals (reflect.DeepEqual distinguishes nil from empty slices).

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append(make([]byte, 0, len(b)), b...)
}

func cloneEntries(es []raft.LogEntry) []raft.LogEntry {
	if es == nil {
		return nil
	}
	out := make([]raft.LogEntry, len(es))
	for i, e := range es {
		out[i] = e
		out[i].Data = cloneBytes(e.Data)
	}
	return out
}

func cloneRequestVoteArgs(a *raft.RequestVoteArgs) *raft.RequestVoteArgs {
	if a == nil {
		return nil
	}
	c := *a // all fields are values
	return &c
}

func cloneRequestVoteReply(r *raft.RequestVoteReply) *raft.RequestVoteReply {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}

func cloneAppendEntriesArgs(a *raft.AppendEntriesArgs) *raft.AppendEntriesArgs {
	if a == nil {
		return nil
	}
	c := *a
	c.Entries = cloneEntries(a.Entries)
	return &c
}

func cloneAppendEntriesReply(r *raft.AppendEntriesReply) *raft.AppendEntriesReply {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}

func cloneInstallSnapshotArgs(a *raft.InstallSnapshotArgs) *raft.InstallSnapshotArgs {
	if a == nil {
		return nil
	}
	c := *a
	c.Data = cloneBytes(a.Data)
	return &c
}

func cloneInstallSnapshotReply(r *raft.InstallSnapshotReply) *raft.InstallSnapshotReply {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}
