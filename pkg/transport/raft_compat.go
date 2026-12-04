package transport

import "github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"

// Compile-time contract checks between this package and the consensus core.
// pkg/raft declares the narrow interfaces it consumes. These lines fail the
// build if the concrete transports drift from them, or if raft.Node stops
// being servable.
var (
	_ raft.Transport = (*MemTransport)(nil)
	_ raft.Transport = (*HTTPTransport)(nil)
	_ raft.Transport = Transport(nil)
	_ RPCHandler     = (*raft.Node)(nil)
)
