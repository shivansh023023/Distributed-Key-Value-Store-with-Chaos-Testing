package raft_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/transport"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newSnapshotStore(hs raft.HardState, index, term uint64, data string) *memStore {
	return &memStore{hs: hs, snap: raft.Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Data: []byte(data)}}
}

// newApplyNode starts a node whose ApplyCh is a buffered channel the test
// reads directly. Its election timeout is effectively infinite unless it is
// alone, in which case it elects itself quickly.
func newApplyNode(t *testing.T, store raft.Storage, peers []raft.NodeID) (*raft.Node, chan raft.ApplyMsg) {
	t.Helper()
	applyCh := make(chan raft.ApplyMsg, 256)
	min, max := 10*time.Second, 20*time.Second
	if len(peers) == 1 {
		min, max = 20*time.Millisecond, 40*time.Millisecond
	}
	n, err := raft.New(raft.Config{
		ID: peers[0], Peers: peers, Transport: deadTransport{}, Storage: store, ApplyCh: applyCh,
		ElectionTimeoutMin: min, ElectionTimeoutMax: max, HeartbeatInterval: min / 4, Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n, applyCh
}

func recv(t *testing.T, ch <-chan raft.ApplyMsg) raft.ApplyMsg {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("no ApplyMsg within 2s")
		return raft.ApplyMsg{}
	}
}

func expectNoMsg(t *testing.T, ch <-chan raft.ApplyMsg) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("unexpected ApplyMsg %+v", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// ---------------------------------------------------------------------------
// Local Snapshot()
// ---------------------------------------------------------------------------

// The state machine may snapshot only what it has applied, and only past
// the current snapshot. After a restart, the snapshot is the first thing
// the state machine receives, followed by exactly the entries after it.
func TestLocalSnapshotAndRestart(t *testing.T) {
	store := newMemStore(raft.HardState{})
	solo := []raft.NodeID{"solo"}
	n, ch := newApplyNode(t, store, solo)
	eventually(t, 2*time.Second, "single node leads", func() bool { _, l := n.State(); return l })
	for i := range 5 {
		if _, _, ok := n.Propose(fmt.Appendf(nil, "c%d", i)); !ok {
			t.Fatal("proposal refused")
		}
	}
	var applied []raft.ApplyMsg
	for range 5 {
		applied = append(applied, recv(t, ch))
	}
	idx := applied[2].CommandIndex // the 3rd command

	if err := n.Snapshot(applied[4].CommandIndex+5, []byte("future")); !errors.Is(err, raft.ErrSnapshotIndex) {
		t.Fatalf("snapshot past lastApplied: %v, want ErrSnapshotIndex", err)
	}
	if err := n.Snapshot(idx, []byte("state-through-c2")); err != nil {
		t.Fatal(err)
	}
	if st := n.Status(); st.SnapshotIndex != idx {
		t.Fatalf("SnapshotIndex = %d, want %d", st.SnapshotIndex, idx)
	}
	if first, _ := store.FirstIndex(); first != idx+1 {
		t.Fatalf("storage FirstIndex = %d, want %d (log compacted)", first, idx+1)
	}
	for _, bad := range []uint64{idx, idx - 1} {
		if err := n.Snapshot(bad, nil); !errors.Is(err, raft.ErrSnapshotIndex) {
			t.Fatalf("Snapshot(%d) at or below current snapshot %d: %v", bad, idx, err)
		}
	}
	// Replication keeps working on a compacted log.
	if _, _, ok := n.Propose([]byte("c5")); !ok {
		t.Fatal("proposal after compaction refused")
	}
	last := recv(t, ch)
	n.Stop()

	// Restart on the same storage: snapshot first, then c3, c4, c5.
	n2, ch2 := newApplyNode(t, store, solo)
	first := recv(t, ch2)
	if !first.SnapshotValid || first.SnapshotIndex != idx || string(first.Snapshot) != "state-through-c2" {
		t.Fatalf("first message after restart = %+v, want the snapshot at %d", first, idx)
	}
	want := []raft.ApplyMsg{applied[3], applied[4], last}
	for _, w := range want {
		if got := recv(t, ch2); got.CommandIndex != w.CommandIndex || string(got.Command) != string(w.Command) {
			t.Fatalf("after snapshot got %d/%q, want %d/%q", got.CommandIndex, got.Command, w.CommandIndex, w.Command)
		}
	}
	eventually(t, time.Second, "lastApplied caught up", func() bool { return n2.Status().LastApplied >= last.CommandIndex })
}

// ---------------------------------------------------------------------------
// InstallSnapshot receiver, driven directly
// ---------------------------------------------------------------------------

func TestInstallSnapshotReceiver(t *testing.T) {
	// Follower log: 20 entries of term 1. Its current term is 2.
	store := newMemStore(raft.HardState{CurrentTerm: 2}, slices.Repeat([]uint64{1}, 20)...)
	n, ch := newApplyNode(t, store, []raft.NodeID{"f", "L", "x"})
	ctx := context.Background()
	install := func(term, idx, lastTerm uint64, data string) *raft.InstallSnapshotReply {
		t.Helper()
		r, err := n.HandleInstallSnapshot(ctx, &raft.InstallSnapshotArgs{
			Term: term, LeaderID: "L", LastIncludedIndex: idx, LastIncludedTerm: lastTerm, Data: []byte(data),
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	// Stale leader: rejected with our term. No save, no timer reset.
	d0 := n.ElectionDeadline()
	time.Sleep(5 * time.Millisecond)
	if r := install(1, 10, 1, "stale-term"); r.Term != 2 {
		t.Fatalf("stale-term reply %+v", r)
	}
	if store.snapSaveCount() != 0 || !n.ElectionDeadline().Equal(d0) {
		t.Fatal("stale-term InstallSnapshot had an effect")
	}

	// Matching entry at 10 (term 1): keep 11..20.
	install(2, 10, 1, "snap10")
	if m := recv(t, ch); !m.SnapshotValid || m.SnapshotIndex != 10 || string(m.Snapshot) != "snap10" {
		t.Fatalf("ApplyMsg = %+v, want snapshot 10", m)
	}
	st := n.Status()
	if st.SnapshotIndex != 10 || st.CommitIndex != 10 || st.LastLogIndex != 20 || st.Leader != "L" {
		t.Fatalf("after snapshot 10: %+v", st)
	}
	if !n.ElectionDeadline().After(d0) {
		t.Fatal("valid InstallSnapshot did not reset the election timer")
	}

	// Duplicate and older snapshots: ignored entirely.
	saves := store.snapSaveCount()
	install(2, 10, 1, "dup")
	install(2, 5, 1, "older")
	if store.snapSaveCount() != saves {
		t.Fatal("stale or duplicate snapshot was persisted")
	}
	expectNoMsg(t, ch)

	// Conflicting entry at 15 (we have term 1, snapshot says 3): discard
	// the whole log.
	install(3, 15, 3, "snap15")
	if m := recv(t, ch); !m.SnapshotValid || m.SnapshotIndex != 15 {
		t.Fatalf("ApplyMsg = %+v, want snapshot 15", m)
	}
	if st := n.Status(); st.LastLogIndex != 15 || st.SnapshotIndex != 15 || st.Term != 3 {
		t.Fatalf("after conflicting snapshot: %+v", st)
	}

	// AppendEntries whose PrevLogIndex lies inside the snapshot: the
	// overlap is skipped, the rest appended, and entries after the
	// snapshot are delivered in order.
	var es []raft.LogEntry
	for i := uint64(13); i <= 18; i++ {
		es = append(es, raft.LogEntry{Index: i, Term: 3, Data: fmt.Appendf(nil, "e%d", i)})
	}
	r, err := n.HandleAppendEntries(ctx, &raft.AppendEntriesArgs{
		Term: 3, LeaderID: "L", PrevLogIndex: 12, PrevLogTerm: 3, Entries: es, LeaderCommit: 18,
	})
	if err != nil || !r.Success {
		t.Fatalf("AppendEntries overlapping snapshot: %+v, %v", r, err)
	}
	for i := uint64(16); i <= 18; i++ {
		if m := recv(t, ch); !m.CommandValid || m.CommandIndex != i || string(m.Command) != fmt.Sprintf("e%d", i) {
			t.Fatalf("got %+v, want command e%d", m, i)
		}
	}
}

// §5.4.1 with a compacted log: a node whose log is empty except for its
// snapshot compares candidates against the snapshot's index and term.
func TestVoteAgainstSnapshotOnlyLog(t *testing.T) {
	store := newSnapshotStore(raft.HardState{CurrentTerm: 3}, 50, 3, "s")
	n := newSoloNode(t, store)
	cases := []struct {
		lastTerm, lastIdx uint64
		want              bool
	}{
		{3, 49, false}, // same term, shorter than our snapshot
		{2, 100, false},
		{3, 50, true},
		{4, 1, true},
	}
	for i, tc := range cases {
		r, err := n.HandleRequestVote(context.Background(), &raft.RequestVoteArgs{
			Term: uint64(10 + i), CandidateID: raft.NodeID(fmt.Sprintf("c%d", i)), LastLogTerm: tc.lastTerm, LastLogIndex: tc.lastIdx,
		})
		if err != nil {
			t.Fatal(err)
		}
		if r.VoteGranted != tc.want {
			t.Errorf("candidate last %d/term %d: granted=%v, want %v", tc.lastIdx, tc.lastTerm, r.VoteGranted, tc.want)
		}
	}
}

// ---------------------------------------------------------------------------
// Cluster behaviour
// ---------------------------------------------------------------------------

// A follower misses 120 commands while the leader compacts its log. On
// reconnection the entries it needs are gone, so it must be brought up to
// date with InstallSnapshot and then continue with normal replication.
func TestLaggingFollowerCatchesUpViaInstallSnapshot(t *testing.T) {
	c := newClusterOpts(t, 3, 601, clusterOpts{snapEvery: 10})
	for i := range 5 {
		c.one(fmt.Sprintf("early-%d", i), 3, c.ids)
	}
	leader, _ := c.checkOneLeader(c.ids)
	lagger := without(c.ids, leader)[0]
	c.net.Isolate(lagger)

	others := without(c.ids, lagger)
	for i := range 120 {
		c.one(fmt.Sprintf("missed-%d", i), 2, others)
	}
	leader, _ = c.checkOneLeader(others)
	lagLast := c.node(lagger).Status().LastLogIndex
	if snap := c.node(leader).Status().SnapshotIndex; snap <= lagLast {
		t.Fatalf("leader snapshot %d does not cover the lagger's gap (lagger at %d)", snap, lagLast)
	}

	c.net.Reconnect(lagger)
	last := c.one("after", 3, c.ids)
	c.waitApplied(c.ids, last)

	if n := c.handler(lagger).installs.Load(); n == 0 {
		t.Fatal("lagging follower caught up without InstallSnapshot")
	}
	if c.applies.snapshotsInstalled(lagger) == 0 {
		t.Fatal("snapshot was never delivered to the lagger's state machine")
	}
	if got, want := c.applies.sequence(lagger), c.applies.sequence(leader); !slices.Equal(got, want) {
		t.Fatalf("lagger state differs from leader: %d vs %d commands", len(got), len(want))
	}
	t.Logf("lagger installed %d snapshot(s); its log now starts at %d",
		c.handler(lagger).installs.Load(), c.node(lagger).Status().SnapshotIndex+1)
}

// Nodes on DiskStorage snapshot as they go, crash, and restart. Each
// restart recovers snapshot + post-snapshot WAL, delivers the snapshot to
// the state machine first, and continues. Old WAL segments get deleted, so
// disk usage stays bounded.
func TestSnapshotsSurviveCrashRestartOnDisk(t *testing.T) {
	base := t.TempDir()
	c := newClusterOpts(t, 3, 602, clusterOpts{open: diskOpener(t, base), snapEvery: 7})
	var cmds []string
	commit := func(n, expected int, among []raft.NodeID) uint64 {
		var last uint64
		for range n {
			cmd := fmt.Sprintf("cmd-%d", len(cmds))
			last = c.one(cmd, expected, among)
			cmds = append(cmds, cmd)
		}
		return last
	}
	commit(40, 3, c.ids)

	leader, _ := c.checkOneLeader(c.ids)
	st := crashAndVerify(t, c, base, leader)
	commit(20, 2, without(c.ids, leader))
	restartAndVerify(t, c, leader, st)
	last := commit(10, 3, c.ids)
	c.waitApplied(c.ids, last)

	before := map[raft.NodeID]raft.Status{}
	for _, id := range c.ids {
		before[id] = crashAndVerify(t, c, base, id)
		if before[id].SnapshotIndex == 0 {
			t.Fatalf("%s never took a snapshot", id)
		}
	}
	for _, id := range c.ids {
		restartAndVerify(t, c, id, before[id])
	}
	last = commit(10, 3, c.ids)
	c.waitApplied(c.ids, last)

	ref := c.applies.sequence(c.ids[0])
	for _, id := range c.ids {
		if got := c.applies.sequence(id); !slices.Equal(got, ref) {
			t.Fatalf("%s state differs after restarts", id)
		}
		if st := c.node(id).Status(); st.LastApplied < st.SnapshotIndex {
			t.Fatalf("%s: lastApplied %d behind its snapshot %d", id, st.LastApplied, st.SnapshotIndex)
		}
	}
	for _, cmd := range cmds {
		if !slices.Contains(ref, cmd) {
			t.Fatalf("committed %q lost", cmd)
		}
	}
	segs, _ := filepath.Glob(filepath.Join(base, string(c.ids[0]), "wal", "*.wal"))
	if len(segs) > 4 {
		t.Fatalf("%d WAL segments remain on %s: compaction is not deleting covered segments", len(segs), c.ids[0])
	}
	t.Logf("%d commands; %s keeps %d WAL segment(s) after compaction", len(ref), c.ids[0], len(segs))
}

// Snapshots move across a lossy, duplicating, delaying network while two
// followers are cut off and then return.
func TestInstallSnapshotUnderUnreliableNetwork(t *testing.T) {
	c := newClusterOpts(t, 5, 603, clusterOpts{snapEvery: 5})
	if err := c.net.SetDefaultLinkConfig(transport.LinkConfig{
		DropRequestProb: 0.1, DropReplyProb: 0.1, DuplicateProb: 0.1, MaxLatency: 10 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}
	c.one("first", 5, c.ids)
	leader, _ := c.checkOneLeader(c.ids)
	away := without(c.ids, leader)[:2]
	for _, id := range away {
		c.net.Isolate(id)
	}
	for i := range 40 {
		c.one(fmt.Sprintf("x%d", i), 3, without(c.ids, away...))
	}
	for _, id := range away {
		c.net.Reconnect(id)
	}
	for i := range 10 {
		c.one(fmt.Sprintf("y%d", i), 3, c.ids)
	}
	c.net.ClearLinkConfigs()
	last := c.one("final", 5, c.ids)
	c.waitApplied(c.ids, last)

	ref := c.applies.sequence(c.ids[0])
	for _, id := range c.ids {
		if got := c.applies.sequence(id); !slices.Equal(got, ref) {
			t.Fatalf("%s state differs", id)
		}
	}
	for _, id := range away {
		if c.handler(id).installs.Load() == 0 {
			t.Errorf("%s returned without installing a snapshot", id)
		}
	}
}

// With a snapshot after every command, logs are nearly empty and the
// up-to-date check runs against snapshot boundaries. Leadership must still
// move correctly and safely.
func TestElectionAfterCompaction(t *testing.T) {
	c := newClusterOpts(t, 3, 604, clusterOpts{snapEvery: 1})
	for i := range 10 {
		c.one(fmt.Sprintf("a%d", i), 3, c.ids)
	}
	for _, id := range c.ids {
		eventually(t, 2*time.Second, string(id)+" compacted", func() bool { return c.node(id).Status().SnapshotIndex >= 5 })
	}
	for round := range 3 {
		old, oldTerm := c.checkOneLeader(c.ids)
		c.net.Isolate(old)
		rest := without(c.ids, old)
		c.one(fmt.Sprintf("r%d", round), 2, rest)
		if l, term := c.checkOneLeader(rest); term <= oldTerm || l == old {
			t.Fatalf("round %d: no new leader after isolating %s", round, old)
		}
		c.net.Reconnect(old)
	}
	last := c.one("end", 3, c.ids)
	c.waitApplied(c.ids, last)
	ref := c.applies.sequence(c.ids[0])
	for _, id := range c.ids[1:] {
		if got := c.applies.sequence(id); !slices.Equal(got, ref) {
			t.Fatalf("%s state differs", id)
		}
	}
}
