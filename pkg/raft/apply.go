package raft

import "fmt"

// applyBatch bounds how many committed entries the apply loop reads per lock
// acquisition, so a large backlog does not hold the lock for long.
const applyBatch = 256

// applyLoop delivers committed entries, and snapshots to install, to
// ApplyCh in strict log order.
//
// It is the only writer of lastApplied, so the sequence is never broken by
// concurrency. Entries are read under the lock and sent without it. A slow
// consumer therefore blocks only this goroutine, never elections or
// replication. It also lets the consumer call back into the node (Propose,
// Snapshot) without deadlocking. Reading committed entries and releasing
// the lock is safe because committed entries are never modified.
//
// A pending snapshot is always delivered before any further entry, and it
// moves lastApplied to its index. Entries it covers are skipped, so the
// loop never reads a compacted range.
//
// No-op entries advance lastApplied but are not delivered. The state
// machine sees only client commands and snapshots, in increasing index
// order.
func (n *Node) applyLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.applyNotify:
		}
		for {
			n.mu.Lock()
			if n.stopped {
				n.mu.Unlock()
				return
			}
			if snap := n.pendingSnap; snap != nil {
				n.pendingSnap = nil
				n.dispatched = max(n.dispatched, snap.LastIncludedIndex)
				n.mu.Unlock()
				if !n.deliver(ApplyMsg{
					SnapshotValid: true,
					Snapshot:      snap.Data,
					SnapshotIndex: snap.LastIncludedIndex,
					SnapshotTerm:  snap.LastIncludedTerm,
				}) {
					return
				}
				n.mu.Lock()
				n.lastApplied = max(n.lastApplied, snap.LastIncludedIndex)
				n.mu.Unlock()
				continue
			}
			if n.lastApplied >= n.commitIndex {
				n.mu.Unlock()
				break
			}
			lo := n.lastApplied + 1
			hi := min(n.commitIndex, lo+applyBatch-1)
			entries, err := n.store.Entries(lo, hi+1)
			if err != nil {
				panic(fmt.Sprintf("raft: node %s: read committed entries [%d, %d]: %v", n.id, lo, hi, err))
			}
			n.mu.Unlock()

			for _, e := range entries {
				n.mu.Lock()
				if n.pendingSnap != nil {
					// A snapshot arrived mid-batch. It covers the rest of
					// this batch (it is past commitIndex as of the read),
					// so deliver it next.
					n.mu.Unlock()
					break
				}
				n.dispatched = e.Index
				n.mu.Unlock()
				if e.Type == EntryNormal {
					if !n.deliver(ApplyMsg{CommandValid: true, Command: e.Data, CommandIndex: e.Index, CommandTerm: e.Term}) {
						return
					}
				}
				n.mu.Lock()
				n.lastApplied = e.Index
				n.mu.Unlock()
			}
		}
	}
}

// deliver sends m on ApplyCh (if any), returning false if the node stops
// first.
func (n *Node) deliver(m ApplyMsg) bool {
	if n.applyCh == nil {
		return true
	}
	select {
	case n.applyCh <- m:
		return true
	case <-n.ctx.Done():
		return false
	}
}
