package raft

import "fmt"

// applyBatch bounds how many committed entries the apply loop reads per lock
// acquisition, so a large backlog does not hold the lock for long.
const applyBatch = 256

// applyLoop delivers committed entries to ApplyCh in strict index order.
//
// It is the only writer of lastApplied, so the sequence is never broken by
// concurrency. Entries are read under the lock and sent without it. A slow
// consumer therefore blocks only this goroutine, never elections or
// replication. Reading committed entries and releasing the lock is safe
// because committed entries are never modified.
//
// No-op entries advance lastApplied but are not delivered. The state
// machine sees only client commands, still in increasing index order.
func (n *Node) applyLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.applyNotify:
		}
		for {
			n.mu.Lock()
			if n.stopped || n.lastApplied >= n.commitIndex {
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
				if e.Type == EntryNormal && n.applyCh != nil {
					msg := ApplyMsg{CommandValid: true, Command: e.Data, CommandIndex: e.Index, CommandTerm: e.Term}
					select {
					case n.applyCh <- msg:
					case <-n.ctx.Done():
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
