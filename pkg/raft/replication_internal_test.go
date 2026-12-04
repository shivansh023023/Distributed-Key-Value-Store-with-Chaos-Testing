package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// These tests drive the leader's reply handling directly, with hand-built
// replies, so each scenario is exact rather than timing dependent.

// sliceStore is a minimal in-memory Storage for internal tests.
type sliceStore struct {
	mu  sync.Mutex
	hs  HardState
	log []LogEntry
}

func storeWithTerms(hs HardState, terms ...uint64) *sliceStore {
	s := &sliceStore{hs: hs}
	for i, t := range terms {
		s.log = append(s.log, LogEntry{Index: uint64(i + 1), Term: t, Data: []byte(fmt.Sprint(i + 1))})
	}
	return s
}

func (s *sliceStore) LoadHardState() (HardState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, nil
}
func (s *sliceStore) SaveHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hs = hs
	return nil
}
func (s *sliceStore) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.log)), nil
}

func (s *sliceStore) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i == 0 {
		return 0, nil
	}
	if i > uint64(len(s.log)) {
		return 0, fmt.Errorf("index %d > last %d", i, len(s.log))
	}
	return s.log[i-1].Term, nil
}

func (s *sliceStore) Entries(lo, hi uint64) ([]LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]LogEntry(nil), s.log[lo-1:hi-1]...), nil
}

// The internal tests never compact, so the snapshot methods are trivial.
func (s *sliceStore) FirstIndex() (uint64, error)     { return 1, nil }
func (s *sliceStore) LoadSnapshot() (Snapshot, error) { return Snapshot{}, nil }
func (s *sliceStore) SaveSnapshot(Snapshot) error     { return errors.New("sliceStore: no snapshots") }

func (s *sliceStore) Append(es []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log[:es[0].Index-1], es...)
	return nil
}

// failTransport fails every RPC, so the only replies the leader sees are
// the ones a test feeds it.
type failTransport struct{}

var errDown = errors.New("down")

func (failTransport) RequestVote(context.Context, NodeID, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errDown
}

func (failTransport) AppendEntries(context.Context, NodeID, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errDown
}

func (failTransport) InstallSnapshot(context.Context, NodeID, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, errDown
}

// newTestLeader makes node "a" of {a, b, c} leader of term `term` over the
// given store, as if it had just won an election. The no-op is appended.
func newTestLeader(t *testing.T, store *sliceStore, term uint64) *Node {
	t.Helper()
	n, err := New(Config{
		ID: "a", Peers: []NodeID{"a", "b", "c"},
		Transport: failTransport{}, Storage: store,
		ElectionTimeoutMin: time.Hour, ElectionTimeoutMax: time.Hour, HeartbeatInterval: time.Minute,
		Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm, n.votedFor, n.state = term, "a", Leader
	n.persistLocked()
	n.becomeLeaderLocked()
	return n
}

func successReply(term uint64) *AppendEntriesReply {
	return &AppendEntriesReply{Term: term, Success: true}
}

// Figure 8. A leader in term 4 holds an entry from term 2 that is now on a
// majority (leader + b). It must NOT commit it by counting replicas: a
// future leader that never saw it could still overwrite it. Only once an
// entry of term 4 (here, the no-op) is on a majority does index 2, and
// everything before it, commit.
func TestFigure8LeaderDoesNotCommitPriorTermEntryByCounting(t *testing.T) {
	store := storeWithTerms(HardState{CurrentTerm: 3}, 1, 2) // [1:t1, 2:t2]
	n := newTestLeader(t, store, 4)                          // appends no-op at 3:t4

	n.mu.Lock()
	defer n.mu.Unlock()
	if last, _ := n.lastLogLocked(); last != 3 || n.termLocked(3) != 4 {
		t.Fatalf("expected no-op at index 3 in term 4; last=%d", last)
	}

	// b acknowledges entries 1..2 only (e.g. a reply to an earlier batch).
	ls := n.lead
	n.onAppendReplyLocked(ls, "b", &AppendEntriesArgs{
		Term: 4, PrevLogIndex: 0, Entries: []LogEntry{{Index: 1, Term: 1}, {Index: 2, Term: 2}},
	}, successReply(4))
	if ls.matchIndex["b"] != 2 {
		t.Fatalf("matchIndex[b] = %d, want 2", ls.matchIndex["b"])
	}
	if n.commitIndex != 0 {
		t.Fatalf("committed index %d (term %d entry) by counting replicas; Figure 8 forbids it",
			n.commitIndex, n.termLocked(n.commitIndex))
	}

	// b acknowledges the no-op. Index 3 (term 4) is on a majority, which
	// commits 3 and, by Log Matching, 1 and 2 with it.
	n.onAppendReplyLocked(ls, "b", &AppendEntriesArgs{
		Term: 4, PrevLogIndex: 2, PrevLogTerm: 2, Entries: []LogEntry{{Index: 3, Term: 4}},
	}, successReply(4))
	if n.commitIndex != 3 {
		t.Fatalf("commitIndex = %d after current-term entry reached a majority, want 3", n.commitIndex)
	}
}

// Replies arrive late, duplicated, and reordered. matchIndex never
// decreases, stale rejections are ignored, and a reply addressed to an
// earlier leadership is ignored entirely.
func TestLeaderReplyHandlingIsOrderInsensitive(t *testing.T) {
	store := storeWithTerms(HardState{CurrentTerm: 1}, 1, 1, 1, 1, 1) // 5 entries
	n := newTestLeader(t, store, 2)                                   // no-op at 6:t2
	n.mu.Lock()
	defer n.mu.Unlock()
	ls := n.lead
	es := func(lo, hi uint64) []LogEntry { e, _ := n.store.Entries(lo, hi+1); return e }

	// Newer, longer success first.
	n.onAppendReplyLocked(ls, "b", &AppendEntriesArgs{Term: 2, PrevLogIndex: 0, Entries: es(1, 6)}, successReply(2))
	if ls.matchIndex["b"] != 6 || ls.nextIndex["b"] != 7 {
		t.Fatalf("after full success: match=%d next=%d, want 6/7", ls.matchIndex["b"], ls.nextIndex["b"])
	}
	if n.commitIndex != 6 {
		t.Fatalf("commitIndex = %d, want 6", n.commitIndex)
	}

	// Older, shorter success arrives late: must not lower anything.
	n.onAppendReplyLocked(ls, "b", &AppendEntriesArgs{Term: 2, PrevLogIndex: 0, Entries: es(1, 2)}, successReply(2))
	if ls.matchIndex["b"] != 6 || ls.nextIndex["b"] != 7 {
		t.Fatalf("stale success lowered state: match=%d next=%d", ls.matchIndex["b"], ls.nextIndex["b"])
	}

	// Stale rejection for a probe below matchIndex: that prefix is proven,
	// so the rejection must be ignored.
	n.onAppendReplyLocked(ls, "b", &AppendEntriesArgs{Term: 2, PrevLogIndex: 4, PrevLogTerm: 1},
		&AppendEntriesReply{Term: 2, ConflictIndex: 1})
	if ls.nextIndex["b"] != 7 {
		t.Fatalf("stale rejection moved nextIndex to %d, want 7", ls.nextIndex["b"])
	}

	// A reply for a previous leadership (another leaderState) is ignored.
	old := &leaderState{term: 2, nextIndex: map[NodeID]uint64{}, matchIndex: map[NodeID]uint64{},
		inflight: map[NodeID]int{}, pending: map[NodeID]bool{}}
	n.onAppendReplyLocked(old, "c", &AppendEntriesArgs{Term: 2, Entries: es(1, 6)}, successReply(2))
	if ls.matchIndex["c"] != 0 {
		t.Fatal("reply addressed to an old leaderState updated the current one")
	}

	// A higher term in any reply deposes the leader.
	n.onAppendReplyLocked(ls, "c", &AppendEntriesArgs{Term: 2}, &AppendEntriesReply{Term: 9})
	if n.state != Follower || n.currentTerm != 9 || n.lead != nil {
		t.Fatalf("after higher-term reply: state=%v term=%d lead=%v", n.state, n.currentTerm, n.lead)
	}
	if hs, _ := n.store.LoadHardState(); hs.CurrentTerm != 9 || hs.VotedFor != None {
		t.Fatalf("higher term not persisted: %+v", hs)
	}
}

// The leader's side of fast backup. The leader's log has terms
// [1 1 1 4 4 5 5 6]:
//   - follower conflict in term 4, which the leader has: resume after the
//     leader's last term-4 entry;
//   - conflict in term 3, which the leader lacks: skip to the follower's
//     first term-3 index;
//   - follower too short: resume at its end.
func TestBackoffUsesConflictHints(t *testing.T) {
	store := storeWithTerms(HardState{CurrentTerm: 6}, 1, 1, 1, 4, 4, 5, 5, 6)
	n := newTestLeader(t, store, 7)
	n.mu.Lock()
	defer n.mu.Unlock()

	cases := []struct {
		name  string
		prev  uint64
		reply AppendEntriesReply
		want  uint64
	}{
		{"leader has ConflictTerm", 7, AppendEntriesReply{ConflictTerm: 4, ConflictIndex: 4}, 6},
		{"leader lacks ConflictTerm", 7, AppendEntriesReply{ConflictTerm: 3, ConflictIndex: 2}, 2},
		{"follower too short", 8, AppendEntriesReply{ConflictIndex: 3}, 3},
		{"ConflictTerm below all leader terms", 7, AppendEntriesReply{ConflictTerm: 0, ConflictIndex: 1}, 1},
	}
	for _, tc := range cases {
		got := n.backoffLocked(&AppendEntriesArgs{PrevLogIndex: tc.prev}, &tc.reply)
		if got != tc.want {
			t.Errorf("%s: nextIndex = %d, want %d", tc.name, got, tc.want)
		}
	}

	// The follower side: the first index of a term.
	for term, want := range map[uint64]uint64{1: 1, 4: 4, 5: 6, 6: 8} {
		last, _ := n.lastIndexOfTermLocked(term, 8)
		if got := n.firstIndexOfTermLocked(term, last); got != want {
			t.Errorf("firstIndexOfTerm(%d) = %d, want %d", term, got, want)
		}
	}
}

// An InstallSnapshot reply advances matchIndex to the snapshot (never
// backwards) and points nextIndex just past it. Replies for an old
// leadership, or carrying a higher term, are handled like AppendEntries
// replies.
func TestSnapshotReplyAdvancesMatchIndex(t *testing.T) {
	store := storeWithTerms(HardState{CurrentTerm: 1}, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1) // 10 entries
	n := newTestLeader(t, store, 2)                                                  // no-op at 11
	n.mu.Lock()
	defer n.mu.Unlock()
	ls := n.lead
	ls.nextIndex["b"], ls.matchIndex["b"] = 1, 0

	n.onSnapshotReplyLocked(ls, "b", &InstallSnapshotArgs{Term: 2, LastIncludedIndex: 8, LastIncludedTerm: 1},
		&InstallSnapshotReply{Term: 2})
	if ls.matchIndex["b"] != 8 || ls.nextIndex["b"] != 9 {
		t.Fatalf("after snapshot reply: match=%d next=%d, want 8/9", ls.matchIndex["b"], ls.nextIndex["b"])
	}
	// An older snapshot's reply arriving late does not lower anything.
	n.onSnapshotReplyLocked(ls, "b", &InstallSnapshotArgs{Term: 2, LastIncludedIndex: 4, LastIncludedTerm: 1},
		&InstallSnapshotReply{Term: 2})
	if ls.matchIndex["b"] != 8 || ls.nextIndex["b"] < 9 {
		t.Fatalf("stale snapshot reply lowered state: match=%d next=%d", ls.matchIndex["b"], ls.nextIndex["b"])
	}
	// Reply addressed to an earlier leadership: ignored.
	old := &leaderState{term: 2, nextIndex: map[NodeID]uint64{}, matchIndex: map[NodeID]uint64{},
		inflight: map[NodeID]int{}, pending: map[NodeID]bool{}, snapInflight: map[NodeID]bool{}}
	n.onSnapshotReplyLocked(old, "c", &InstallSnapshotArgs{Term: 2, LastIncludedIndex: 10}, &InstallSnapshotReply{Term: 2})
	if ls.matchIndex["c"] != 0 {
		t.Fatal("snapshot reply for an old leaderState updated the current one")
	}
	// Higher term deposes the leader.
	n.onSnapshotReplyLocked(ls, "c", &InstallSnapshotArgs{Term: 2, LastIncludedIndex: 10}, &InstallSnapshotReply{Term: 7})
	if n.state != Follower || n.currentTerm != 7 {
		t.Fatalf("after higher-term snapshot reply: state=%v term=%d", n.state, n.currentTerm)
	}
}
