package raft

import (
	"context"
	"errors"
	"fmt"
)

// This file implements log compaction (§7): local snapshots requested by
// the state machine, and the InstallSnapshot RPC that brings a follower up
// to date when the entries it needs have been compacted away.

// ErrSnapshotIndex is returned by Snapshot for an index that the state
// machine cannot have applied yet, or that is already compacted.
var ErrSnapshotIndex = errors.New("raft: invalid snapshot index")

// Snapshot tells Raft that the state machine has captured its state
// through index in data, so the log through index can be discarded. It is
// called by the ApplyCh consumer, typically right after applying index.
// Raft persists the snapshot and compacts the log before returning.
//
// It returns ErrSnapshotIndex if index has not been handed to the state
// machine yet (data cannot reflect it), or if the log is already compacted
// through index (for example, a snapshot from the leader arrived first).
func (n *Node) Snapshot(index uint64, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	// dispatched, not lastApplied: the consumer may call this as soon as
	// it receives entry index, before applyLoop records the send as done.
	if index > max(n.lastApplied, n.dispatched) {
		return fmt.Errorf("%w: %d not yet applied (applied through %d)", ErrSnapshotIndex, index, max(n.lastApplied, n.dispatched))
	}
	if index <= n.snapIndex {
		return fmt.Errorf("%w: %d already compacted (snapshot at %d)", ErrSnapshotIndex, index, n.snapIndex)
	}
	snap := Snapshot{LastIncludedIndex: index, LastIncludedTerm: n.termLocked(index), Data: append([]byte(nil), data...)}
	n.saveSnapshotLocked(snap)
	n.logger.Debug("compacted log", "through", index)
	return nil
}

func (n *Node) saveSnapshotLocked(snap Snapshot) {
	if err := n.store.SaveSnapshot(snap); err != nil {
		panic(fmt.Sprintf("raft: node %s: save snapshot at %d: %v", n.id, snap.LastIncludedIndex, err))
	}
	n.snapIndex, n.snapTerm = snap.LastIncludedIndex, snap.LastIncludedTerm
}

// sendSnapshotLocked sends the current snapshot to peer. At most one
// snapshot is in flight per peer. Meanwhile, heartbeat ticks keep asserting
// leadership with bare AppendEntries (see sendAppendLocked).
func (n *Node) sendSnapshotLocked(ls *leaderState, peer NodeID) {
	snap, err := n.store.LoadSnapshot()
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: load snapshot: %v", n.id, err))
	}
	args := &InstallSnapshotArgs{
		Term:              ls.term,
		LeaderID:          n.id,
		LastIncludedIndex: snap.LastIncludedIndex,
		LastIncludedTerm:  snap.LastIncludedTerm,
		Data:              snap.Data,
	}
	ls.inflight[peer]++
	ls.snapInflight[peer] = true
	n.goLocked(func() { n.snapshotTo(ls, peer, args) })
}

func (n *Node) snapshotTo(ls *leaderState, peer NodeID, args *InstallSnapshotArgs) {
	ctx, cancel := context.WithTimeout(n.ctx, n.rpcTimeout)
	reply, err := n.trans.InstallSnapshot(ctx, peer, args)
	cancel()

	n.mu.Lock()
	defer n.mu.Unlock()
	ls.inflight[peer]--
	ls.snapInflight[peer] = false
	if n.stopped || err != nil {
		return // retried by the next heartbeat tick
	}
	n.onSnapshotReplyLocked(ls, peer, args, reply)
}

// onSnapshotReplyLocked applies an InstallSnapshot reply. Like
// onAppendReplyLocked, a late or duplicated reply can only fail to help.
func (n *Node) onSnapshotReplyLocked(ls *leaderState, peer NodeID, args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.persistLocked()
		return
	}
	if n.lead != ls || n.state != Leader || n.currentTerm != args.Term {
		return
	}
	// The follower now holds everything through LastIncludedIndex. Either
	// it installed the snapshot or it already had those entries committed.
	if args.LastIncludedIndex > ls.matchIndex[peer] {
		ls.matchIndex[peer] = args.LastIncludedIndex
		n.advanceCommitLocked()
	}
	ls.nextIndex[peer] = max(ls.nextIndex[peer], ls.matchIndex[peer]+1)
	if last, _ := n.lastLogLocked(); ls.nextIndex[peer] <= last && ls.inflight[peer] < maxInflightPerPeer {
		n.sendAppendLocked(ls, peer)
	}
}

// HandleInstallSnapshot implements the InstallSnapshot receiver (§7,
// Figure 13).
func (n *Node) HandleInstallSnapshot(_ context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	if args.Term < n.currentTerm {
		return &InstallSnapshotReply{Term: n.currentTerm}, nil // stale leader: no timer reset
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	switch n.state {
	case Leader:
		panic(fmt.Sprintf("raft: Election Safety violated: %s and %s both leaders in term %d",
			n.id, args.LeaderID, n.currentTerm))
	case Candidate:
		n.becomeFollowerLocked(args.Term)
	}
	n.leader = args.LeaderID
	n.resetElectionTimerLocked()
	n.persistLocked()
	reply := &InstallSnapshotReply{Term: n.currentTerm}

	// A snapshot that does not reach past what we have already committed
	// adds nothing, and installing it could move the state machine back
	// in time. This covers duplicated and reordered deliveries.
	if args.LastIncludedIndex <= n.commitIndex || args.LastIncludedIndex <= n.snapIndex {
		return reply, nil
	}

	// Durable before we reply. Storage keeps the log suffix if it has
	// the snapshot's last entry with the same term, and otherwise
	// discards the whole log.
	snap := Snapshot{
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Data:              append([]byte(nil), args.Data...),
	}
	n.saveSnapshotLocked(snap)
	n.setCommitIndexLocked(snap.LastIncludedIndex)
	// The apply loop delivers it to the state machine, in order: after
	// any entry it is already delivering and before any later one. A newer
	// snapshot replaces an undelivered older one.
	n.pendingSnap = &snap
	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
	return reply, nil
}
