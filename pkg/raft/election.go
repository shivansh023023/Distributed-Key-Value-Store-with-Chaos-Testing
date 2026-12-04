package raft

import (
	"context"
	"fmt"
	"time"
)

// This file implements leader election (§5.2), the voting restriction
// (§5.4.1), term handling ("Rules for Servers" in Figure 2), and leader
// heartbeats. Log replication and commitment arrive on Day 4.

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

// resetElectionTimerLocked picks a fresh random timeout. Per Figure 2, it is
// called only when (a) granting a vote, (b) accepting AppendEntries from the
// current leader, or (c) starting an election, plus once when a leader steps
// down, since leaders run no election timer and the old deadline is stale.
func (n *Node) resetElectionTimerLocked() {
	d := n.electionMin
	if span := n.electionMax - n.electionMin; span > 0 {
		d += time.Duration(n.rng.Int64N(int64(span) + 1))
	}
	n.electionDeadline = time.Now().Add(d)
	select {
	case n.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// electionLoop starts an election whenever the deadline passes without the
// node being leader. It sleeps until the deadline or until woken by a reset.
func (n *Node) electionLoop() {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		n.mu.Lock()
		wait := time.Hour // leaders sleep until woken by stepping down
		if n.state != Leader {
			if !time.Now().Before(n.electionDeadline) {
				n.startElectionLocked()
			}
			if n.state != Leader { // a single-node cluster wins at once
				wait = time.Until(n.electionDeadline)
			}
		}
		n.mu.Unlock()

		timer.Reset(wait) // Go ≥1.23: Reset needs no drain
		select {
		case <-n.ctx.Done():
			return
		case <-timer.C:
		case <-n.wake:
		}
	}
}

// ---------------------------------------------------------------------------
// Role transitions
// ---------------------------------------------------------------------------

// becomeFollowerLocked applies the all-server rule from Figure 2: if
// term > currentTerm, adopt term, forget the vote, and revert to follower.
// It also handles a candidate yielding to a same-term leader. The caller
// must persistLocked before revealing the new state to any peer.
func (n *Node) becomeFollowerLocked(term uint64) {
	if term < n.currentTerm {
		panic(fmt.Sprintf("raft: node %s: term regression %d -> %d", n.id, n.currentTerm, term))
	}
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = None
		n.leader = None
	}
	wasLeader := n.state == Leader
	n.state = Follower
	if wasLeader {
		n.resetElectionTimerLocked()
		n.logger.Debug("stepped down", "term", n.currentTerm)
	}
}

// startElectionLocked begins a new term as candidate and solicits votes.
func (n *Node) startElectionLocked() {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leader = None
	// The vote for ourselves must be durable before any RequestVote
	// leaves. Otherwise a crash and restart could let us vote for someone
	// else in this same term.
	n.persistLocked()
	n.resetElectionTimerLocked()

	lastIndex, lastTerm := n.lastLogLocked()
	args := &RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
	n.logger.Debug("starting election", "term", args.Term)

	// granted is a set, not a counter: with retries and a network that
	// duplicates messages, one peer may grant us its vote more than once.
	granted := map[NodeID]bool{n.id: true}
	if len(granted) >= n.quorum() {
		n.becomeLeaderLocked()
		return
	}
	for _, peer := range n.peers {
		n.goLocked(func() { n.solicitVote(peer, args, granted) })
	}
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leader = n.id
	n.logger.Debug("became leader", "term", n.currentTerm)
	if n.onLeader != nil {
		n.onLeader(n.currentTerm, n.id)
	}
	term := n.currentTerm
	n.goLocked(func() { n.heartbeatLoop(term) })
}

// ---------------------------------------------------------------------------
// Candidate side
// ---------------------------------------------------------------------------

// solicitVote requests peer's vote for the election in args.Term, retrying
// failed RPCs until the election is decided or superseded. granted is
// shared by all solicitVote goroutines of one election and guarded by n.mu.
func (n *Node) solicitVote(peer NodeID, args *RequestVoteArgs, granted map[NodeID]bool) {
	retry := time.NewTimer(0)
	defer retry.Stop()
	for {
		ctx, cancel := context.WithTimeout(n.ctx, n.rpcTimeout)
		reply, err := n.trans.RequestVote(ctx, peer, args)
		cancel()

		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if err == nil && reply.Term > n.currentTerm {
			n.becomeFollowerLocked(reply.Term)
			n.persistLocked()
			n.mu.Unlock()
			return
		}
		// Re-verify: the world may have moved on while the RPC was in
		// flight. We may have won, lost, or started a newer election.
		if n.state != Candidate || n.currentTerm != args.Term {
			n.mu.Unlock()
			return
		}
		if err == nil {
			if reply.VoteGranted {
				granted[peer] = true
				if len(granted) >= n.quorum() {
					n.becomeLeaderLocked()
				}
			}
			n.mu.Unlock()
			return // answered, yes or no; a "no" is final for this term
		}
		n.mu.Unlock()

		// Lost request or reply: retry while the election is still open.
		retry.Reset(n.heartbeat)
		select {
		case <-n.ctx.Done():
			return
		case <-retry.C:
		}
	}
}

// ---------------------------------------------------------------------------
// Leader side
// ---------------------------------------------------------------------------

// heartbeatLoop sends empty AppendEntries to every peer immediately and then
// every heartbeat interval, for as long as this node leads term.
func (n *Node) heartbeatLoop(term uint64) {
	ticker := time.NewTicker(n.heartbeat)
	defer ticker.Stop()
	for {
		n.mu.Lock()
		if n.stopped || n.state != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		n.broadcastHeartbeatLocked()
		n.mu.Unlock()

		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (n *Node) broadcastHeartbeatLocked() {
	lastIndex, lastTerm := n.lastLogLocked()
	args := &AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: lastIndex,
		PrevLogTerm:  lastTerm,
	}
	for _, peer := range n.peers {
		n.goLocked(func() { n.sendHeartbeat(peer, args) })
	}
}

// sendHeartbeat sends one heartbeat. Failures are not retried: the next
// tick sends another. The reply matters only if it reveals a higher term.
func (n *Node) sendHeartbeat(peer NodeID, args *AppendEntriesArgs) {
	ctx, cancel := context.WithTimeout(n.ctx, n.rpcTimeout)
	reply, err := n.trans.AppendEntries(ctx, peer, args)
	cancel()
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.persistLocked()
	}
}

// ---------------------------------------------------------------------------
// RPC handlers (receiver side). Node implements transport.RPCHandler.
// ---------------------------------------------------------------------------

// HandleRequestVote implements the RequestVote receiver rules (Figure 2).
func (n *Node) HandleRequestVote(_ context.Context, args *RequestVoteArgs) (*RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	reply := &RequestVoteReply{Term: n.currentTerm}
	if args.Term == n.currentTerm &&
		(n.votedFor == None || n.votedFor == args.CandidateID) &&
		n.candidateUpToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		n.votedFor = args.CandidateID
		n.resetElectionTimerLocked()
		reply.VoteGranted = true
	}
	// One write covers both a term change and a new vote. It completes
	// before the reply leaves this function.
	n.persistLocked()
	return reply, nil
}

// candidateUpToDateLocked implements §5.4.1. A candidate's log is at least
// as up to date as ours if its last term is higher, or if the last terms
// are equal and its log is at least as long. Without this check, a
// candidate missing committed entries could win and overwrite them.
func (n *Node) candidateUpToDateLocked(candLastIndex, candLastTerm uint64) bool {
	myIndex, myTerm := n.lastLogLocked()
	if candLastTerm != myTerm {
		return candLastTerm > myTerm
	}
	return candLastIndex >= myIndex
}

// HandleAppendEntries implements the AppendEntries receiver rules that
// matter for election: term handling, recognizing the leader, and resetting
// the election timer. Appending entries arrives on Day 4. Until then a
// non-empty Entries is answered with Success=false.
func (n *Node) HandleAppendEntries(_ context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	if args.Term < n.currentTerm {
		// A deposed leader. Do not reset the timer: a stale leader must
		// not be able to suppress the election that replaces it.
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	// args.Term == currentTerm, so the sender is this term's leader.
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

	return &AppendEntriesReply{
		Term:    n.currentTerm,
		Success: len(args.Entries) == 0 && n.logMatchesLocked(args.PrevLogIndex, args.PrevLogTerm),
	}, nil
}

// logMatchesLocked reports whether our log contains an entry at index with
// the given term (the AppendEntries consistency check).
func (n *Node) logMatchesLocked(index, term uint64) bool {
	last, _ := n.lastLogLocked()
	if index > last {
		return false
	}
	t, err := n.store.Term(index)
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: read term of index %d: %v", n.id, index, err))
	}
	return t == term
}

// HandleInstallSnapshot will be implemented with snapshots (Day 6). For
// now it applies only the term rules, so that a newer leader's snapshot
// still deposes a stale node.
func (n *Node) HandleInstallSnapshot(_ context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
		n.persistLocked()
	}
	return &InstallSnapshotReply{Term: n.currentTerm}, nil
}
