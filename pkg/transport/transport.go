// Package transport moves Raft RPCs between nodes.
//
// Two implementations will satisfy Transport:
//
//   - an in-memory network, used by tests and the chaos harness, that can
//     partition, drop, delay, reorder, and duplicate messages
//     deterministically; and
//   - a real network transport over TCP/HTTP, used by cmd/kvnode.
//
// The consensus core cannot tell which one it is talking to. That is what
// lets the same Raft code run under adversarial, reproducible fault schedules
// in tests and over real sockets in production.
package transport

import (
	"context"
	"errors"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// Sentinel errors returned by Transport implementations. Callers compare
// with errors.Is.
var (
	// ErrUnreachable means the RPC could not be delivered or no reply
	// arrived, e.g. due to a partition, dropped message, or dead peer.
	ErrUnreachable = errors.New("transport: peer unreachable")
	// ErrUnknownPeer means the target NodeID is not part of the cluster
	// configuration known to this transport.
	ErrUnknownPeer = errors.New("transport: unknown peer")
	// ErrClosed means the transport has been shut down.
	ErrClosed = errors.New("transport: closed")
)

// RPCHandler is implemented by a Raft node to serve inbound RPCs. The
// transport calls these methods, possibly concurrently, when a request
// arrives from a peer.
//
// A handler must not retain or mutate args after returning: the in-memory
// transport may share buffers. A non-nil error means the node could not
// process the request (e.g. it is shutting down). It never encodes a Raft
// outcome; a rejected vote is a reply with VoteGranted=false and a nil error.
type RPCHandler interface {
	HandleRequestVote(ctx context.Context, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
	HandleAppendEntries(ctx context.Context, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
	HandleInstallSnapshot(ctx context.Context, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error)
}

// Transport sends Raft RPCs to peers and delivers inbound RPCs to the
// registered RPCHandler.
//
// Contract every implementation must honor:
//
//   - All methods are safe for concurrent use.
//   - Outbound calls respect ctx cancellation and deadlines.
//   - An error from an outbound call says nothing about whether the peer
//     processed the request. The request may have been applied and only the
//     reply lost. Raft RPCs are idempotent, so callers simply retry.
//   - No ordering or uniqueness guarantee: messages between the same pair of
//     nodes may be reordered or duplicated. Raft tolerates both.
//   - Implementations must not mutate args. Raft must not mutate args or
//     replies after handing them to the transport.
type Transport interface {
	// LocalID returns the NodeID this transport sends from and serves as.
	LocalID() raft.NodeID

	// RequestVote sends a RequestVote RPC to peer `to`.
	RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
	// AppendEntries sends an AppendEntries RPC to peer `to`.
	AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
	// InstallSnapshot sends an InstallSnapshot RPC to peer `to`.
	InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error)

	// Serve registers h to receive inbound RPCs and begins accepting them.
	// It returns once the transport is ready (it does not block for the
	// transport's lifetime). Calling Serve more than once is an error.
	Serve(h RPCHandler) error

	// Close stops accepting inbound RPCs and fails pending and future
	// outbound calls with ErrClosed. It is idempotent.
	Close() error
}
