package raft

import "time"

// This file is compiled only with tests. It gives the external raft_test
// package controlled access to internals without widening the public API.

// SetLeaderHook installs f to be called, with the node's lock held, on every
// transition to leader. f must not call back into the node.
func (n *Node) SetLeaderHook(f func(term uint64, id NodeID)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onLeader = f
}

// ElectionDeadline returns when the node's election timer will fire.
func (n *Node) ElectionDeadline() time.Time {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.electionDeadline
}
