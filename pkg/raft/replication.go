package raft

import (
	"context"
	"fmt"
	"sort"
)

// This file implements log replication (§5.3), the commitment rule
// (§5.4.2 and Figure 8), and client proposals.

// maxInflightPerPeer bounds event-driven AppendEntries (from proposals and
// replies) in flight to one peer. Heartbeat ticks are not counted against
// it, so a peer that swallows RPCs still gets probed every tick. Their
// number is bounded anyway by RPCTimeout / HeartbeatInterval.
const maxInflightPerPeer = 4

// leaderState is the volatile state a leader keeps for one term (Figure 2,
// "Volatile state on leaders"). A fresh one is created on every election
// win. RPC goroutines capture the pointer of the term that sent them, so a
// late reply from an earlier term can never touch the current term's
// bookkeeping.
type leaderState struct {
	term       uint64
	nextIndex  map[NodeID]uint64 // next log index to send to each peer
	matchIndex map[NodeID]uint64 // highest index known replicated on each peer; never decreases
	inflight   map[NodeID]int    // outstanding AppendEntries/InstallSnapshot per peer
	pending    map[NodeID]bool   // a send was suppressed by maxInflightPerPeer
	// snapInflight marks a peer with an InstallSnapshot in flight. Snapshots
	// can be large, so at most one is sent at a time.
	snapInflight map[NodeID]bool
}

// Propose appends command to the leader's log and starts replicating it.
// It returns the index and term the command will occupy if it commits, and
// whether this node is the leader. It does not wait for commitment: the
// command appears on ApplyCh once committed. Because leadership can be lost
// first, a caller must check that the ApplyMsg at index carries term term.
//
// The command is copied; the caller may reuse the slice.
func (n *Node) Propose(command []byte) (index, term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped || n.state != Leader {
		return 0, n.currentTerm, false
	}
	data := append([]byte(nil), command...)
	index = n.appendLocalLocked(EntryNormal, data)
	n.advanceCommitLocked() // a single-node cluster commits immediately
	n.replicateLocked()
	return index, n.currentTerm, true
}

// appendLocalLocked durably appends one entry in the current term to the
// leader's own log and returns its index. Leaders never overwrite or delete
// their own entries (Leader Append-Only), so this only ever extends the log.
func (n *Node) appendLocalLocked(typ EntryType, data []byte) uint64 {
	last, _ := n.lastLogLocked()
	e := LogEntry{Index: last + 1, Term: n.currentTerm, Type: typ, Data: data}
	if err := n.store.Append([]LogEntry{e}); err != nil {
		panic(fmt.Sprintf("raft: node %s: append entry %d: %v", n.id, e.Index, err))
	}
	return e.Index
}

// initLeaderLocked sets up a new term's leader state and appends the no-op.
func (n *Node) initLeaderLocked() {
	last, _ := n.lastLogLocked()
	ls := &leaderState{
		term:       n.currentTerm,
		nextIndex:  make(map[NodeID]uint64, len(n.peers)),
		matchIndex: make(map[NodeID]uint64, len(n.peers)),
		inflight:   make(map[NodeID]int, len(n.peers)),
		pending:    make(map[NodeID]bool, len(n.peers)),

		snapInflight: make(map[NodeID]bool, len(n.peers)),
	}
	for _, p := range n.peers {
		ls.nextIndex[p] = last + 1 // optimistic; backs off on rejection
		ls.matchIndex[p] = 0       // pessimistic; proven by successful replies
	}
	n.lead = ls

	// Figure 8: a leader may only commit entries from its own term by
	// counting replicas. A no-op in the new term makes that possible right
	// away. Committing it also commits every earlier entry, and tells the
	// leader its true commit index without waiting for a client write.
	n.appendLocalLocked(EntryNoop, nil)
	n.advanceCommitLocked()
}

// replicateLocked starts an AppendEntries to every peer that has room under
// maxInflightPerPeer. Peers without room are marked pending and get a send
// as soon as a reply frees a slot.
func (n *Node) replicateLocked() {
	ls := n.lead
	for _, p := range n.peers {
		if ls.inflight[p] < maxInflightPerPeer {
			ls.pending[p] = false
			n.sendAppendLocked(ls, p)
		} else {
			ls.pending[p] = true
		}
	}
}

// sendAppendLocked sends peer the entries starting at nextIndex[peer] (up
// to maxBatch), or an empty heartbeat if it is up to date. If the entries
// the peer needs have been compacted, it sends the snapshot instead.
func (n *Node) sendAppendLocked(ls *leaderState, peer NodeID) {
	next := ls.nextIndex[peer]
	heartbeatOnly := false
	if next <= n.snapIndex {
		if !ls.snapInflight[peer] {
			n.sendSnapshotLocked(ls, peer)
			return
		}
		// A snapshot is already on its way. Keep asserting leadership
		// with a bare heartbeat anchored at the snapshot boundary, the
		// oldest point whose term we still know. The follower resets its
		// election timer even if it rejects the heartbeat.
		next, heartbeatOnly = n.snapIndex+1, true
	}
	prev := next - 1
	last, _ := n.lastLogLocked()
	var entries []LogEntry
	if next <= last && !heartbeatOnly {
		hi := min(last, next+uint64(n.maxBatch)-1)
		var err error
		if entries, err = n.store.Entries(next, hi+1); err != nil {
			panic(fmt.Sprintf("raft: node %s: read entries [%d, %d]: %v", n.id, next, hi, err))
		}
	}
	args := &AppendEntriesArgs{
		Term:         ls.term,
		LeaderID:     n.id,
		PrevLogIndex: prev,
		PrevLogTerm:  n.termLocked(prev),
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	ls.inflight[peer]++
	n.goLocked(func() { n.replicateTo(ls, peer, args) })
}

// replicateTo performs one AppendEntries RPC without holding the lock, then
// processes the reply under it.
func (n *Node) replicateTo(ls *leaderState, peer NodeID, args *AppendEntriesArgs) {
	ctx, cancel := context.WithTimeout(n.ctx, n.rpcTimeout)
	reply, err := n.trans.AppendEntries(ctx, peer, args)
	cancel()

	n.mu.Lock()
	defer n.mu.Unlock()
	ls.inflight[peer]--
	if n.stopped || err != nil {
		return // a lost RPC is retried by the next heartbeat tick
	}
	n.onAppendReplyLocked(ls, peer, args, reply)
}

// onAppendReplyLocked applies one AppendEntries reply. Replies can arrive
// late, duplicated, or out of order. Each update below is written so that a
// stale reply can only fail to help, never move state backwards.
func (n *Node) onAppendReplyLocked(ls *leaderState, peer NodeID, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.persistLocked()
		return
	}
	// Re-verify after re-acquiring the lock: is this reply about the
	// leadership we still hold?
	if n.lead != ls || n.state != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		// The follower's log now matches ours through the last entry of
		// this request. That is the only fact a success proves.
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > ls.matchIndex[peer] {
			ls.matchIndex[peer] = match // monotonic: an older, shorter success cannot lower it
			n.advanceCommitLocked()
		}
		ls.nextIndex[peer] = max(ls.nextIndex[peer], match+1)
	} else if args.PrevLogIndex > ls.matchIndex[peer] {
		// A real conflict. A rejection at or below matchIndex is stale:
		// that prefix is already proven to match.
		next := n.backoffLocked(args, reply)
		ls.nextIndex[peer] = max(min(ls.nextIndex[peer], next), ls.matchIndex[peer]+1)
	}

	// Keep the pipe full while the peer is behind or a send was deferred.
	last, _ := n.lastLogLocked()
	if ls.nextIndex[peer] <= last || ls.pending[peer] {
		if ls.inflight[peer] < maxInflightPerPeer {
			ls.pending[peer] = false
			n.sendAppendLocked(ls, peer)
		} else {
			ls.pending[peer] = true
		}
	}
}

// backoffLocked computes nextIndex after a rejection, using the follower's
// conflict hint. It skips a whole term per round trip instead of one entry,
// so a divergent follower is fixed in O(#terms) RPCs, not O(#entries):
//
//   - Follower log too short (ConflictTerm 0): resume at its end.
//   - Leader also has ConflictTerm: our entries of that term match the
//     follower's up to our last one (Log Matching), so resume after it.
//   - Leader lacks ConflictTerm: skip the follower's whole term.
func (n *Node) backoffLocked(args *AppendEntriesArgs, reply *AppendEntriesReply) uint64 {
	if reply.ConflictTerm != 0 {
		if i, ok := n.lastIndexOfTermLocked(reply.ConflictTerm, args.PrevLogIndex); ok {
			return i + 1
		}
	}
	return max(reply.ConflictIndex, 1)
}

// lastIndexOfTermLocked returns the last index in [snapIndex, upTo] whose
// entry has the given term. Terms never decrease along a log, so binary
// search works. The snapshot boundary is included because its term is
// known. Earlier entries are compacted, so their terms are unknown and the
// search reports "not found".
func (n *Node) lastIndexOfTermLocked(term, upTo uint64) (uint64, bool) {
	lo := n.snapIndex
	if upTo < lo {
		return 0, false
	}
	// k = number of positions in [lo, upTo] whose term is <= term.
	k := sort.Search(int(upTo-lo+1), func(i int) bool { return n.termLocked(lo+uint64(i)) > term })
	if k == 0 {
		return 0, false
	}
	if i := lo + uint64(k) - 1; n.termLocked(i) == term && i > 0 {
		return i, true
	}
	return 0, false
}

// firstIndexOfTermLocked returns the first index in (snapIndex, upTo] whose
// entry has the given term, given that the entry at upTo has it. If the
// term starts at or before the snapshot, the first log index is returned:
// everything up to the snapshot is committed and matches the leader.
func (n *Node) firstIndexOfTermLocked(term, upTo uint64) uint64 {
	lo := n.snapIndex + 1
	if upTo < lo {
		return lo
	}
	return lo + uint64(sort.Search(int(upTo-lo+1), func(i int) bool { return n.termLocked(lo+uint64(i)) >= term }))
}

// advanceCommitLocked implements the leader's commitment rule: commit the
// highest N > commitIndex stored on a majority, but only if log[N] is from
// the current term (§5.4.2). Committing such an N commits every earlier
// entry by the Log Matching property.
//
// Figure 8 shows why the term check is needed. An entry from an earlier
// term can sit on a majority and still be overwritten by a future leader
// that never had it. Once an entry of the current term is on a majority,
// no such leader can be elected.
func (n *Node) advanceCommitLocked() {
	if n.state != Leader {
		return
	}
	last, _ := n.lastLogLocked()
	for N := last; N > n.commitIndex; N-- {
		if n.termLocked(N) != n.currentTerm {
			break // all lower entries are from earlier terms too
		}
		votes := 1 // the leader's own log, which is durable
		for _, p := range n.peers {
			if n.lead.matchIndex[p] >= N {
				votes++
			}
		}
		if votes >= n.quorum() {
			n.setCommitIndexLocked(N)
			return
		}
	}
}

// setCommitIndexLocked raises commitIndex (never lowers it) and wakes the
// apply loop.
func (n *Node) setCommitIndexLocked(i uint64) {
	if i <= n.commitIndex {
		return
	}
	n.commitIndex = i
	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
}

// HandleAppendEntries implements the AppendEntries receiver (Figure 2).
func (n *Node) HandleAppendEntries(_ context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	// 1. Reply false if term < currentTerm. Do not reset the timer: a
	//    deposed leader must not suppress the election that replaces it.
	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	// args.Term == currentTerm, so the sender is this term's one leader.
	switch n.state {
	case Leader:
		panic(fmt.Sprintf("raft: Election Safety violated: %s and %s both leaders in term %d",
			n.id, args.LeaderID, n.currentTerm))
	case Candidate:
		n.becomeFollowerLocked(args.Term) // §5.2: yield to the legitimate leader
	}
	n.leader = args.LeaderID
	n.resetElectionTimerLocked()
	n.persistLocked()
	reply := &AppendEntriesReply{Term: n.currentTerm}

	// 2. Reply false if the log has no entry at PrevLogIndex with
	//    PrevLogTerm, with a hint for fast backup.
	last, _ := n.lastLogLocked()
	if args.PrevLogIndex > last {
		reply.ConflictIndex = last + 1 // ConflictTerm 0: "too short"
		return reply, nil
	}
	entries := args.Entries
	if args.PrevLogIndex < n.snapIndex {
		// The request starts inside our snapshot. Everything through
		// snapIndex is committed, so (Leader Completeness) the leader's
		// entries there equal what our snapshot holds. Drop the overlap
		// and continue from the snapshot boundary, which needs no check.
		skip := min(n.snapIndex-args.PrevLogIndex, uint64(len(entries)))
		entries = entries[skip:]
	} else if t := n.termLocked(args.PrevLogIndex); t != args.PrevLogTerm {
		reply.ConflictTerm = t
		reply.ConflictIndex = n.firstIndexOfTermLocked(t, args.PrevLogIndex)
		return reply, nil
	}

	// 3-4. Find the first new entry that is missing or conflicts (same
	//      index, different term). Truncate from there and append the
	//      rest. If every entry is already present, as with a late or
	//      duplicated request, change nothing. Truncating a matching
	//      suffix would delete entries the leader may already count as
	//      replicated here.
	for i, e := range entries {
		if e.Index <= last && n.termLocked(e.Index) == e.Term {
			continue
		}
		if e.Index <= n.commitIndex {
			panic(fmt.Sprintf("raft: node %s: leader %s would overwrite committed entry %d (commitIndex %d)",
				n.id, args.LeaderID, e.Index, n.commitIndex))
		}
		// Durable before we reply Success (the leader will count it).
		if err := n.store.Append(entries[i:]); err != nil {
			panic(fmt.Sprintf("raft: node %s: append entries from %d: %v", n.id, e.Index, err))
		}
		break
	}

	// 5. Advance commitIndex, but only through entries this request proves
	//    match the leader. Entries beyond it may be stale leftovers.
	lastNew := args.PrevLogIndex + uint64(len(args.Entries))
	n.setCommitIndexLocked(min(args.LeaderCommit, lastNew))
	reply.Success = true
	return reply, nil
}
