package raft_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/transport"
)

// Every test here also runs the cluster's built-in checkers at shutdown:
// Election Safety, State Machine Safety (same index, same command, on every
// node, across restarts), in-order application, Log Matching over every pair
// of logs, and persist-before-reply on every AppendEntries success.

func TestBasicReplication(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d-nodes", size), func(t *testing.T) {
			c := newCluster(t, size, uint64(100+size), nil)
			leader, _ := c.checkOneLeader(c.ids)

			// Followers refuse proposals.
			for _, id := range without(c.ids, leader) {
				if _, _, ok := c.node(id).Propose([]byte("nope")); ok {
					t.Fatalf("follower %s accepted a proposal", id)
				}
			}

			var want []string
			var last uint64
			for i := range 20 {
				cmd := fmt.Sprintf("cmd-%d", i)
				idx := c.one(cmd, size, c.ids)
				if idx <= last {
					t.Fatalf("command %q committed at %d, not after previous %d", cmd, idx, last)
				}
				last = idx
				want = append(want, cmd)
			}
			c.waitApplied(c.ids, last)
			for _, id := range c.ids {
				if got := c.applies.sequence(id); !slices.Equal(got, want) {
					t.Fatalf("%s applied %v\nwant %v", id, got, want)
				}
			}
		})
	}
}

// Propose must start replication itself instead of waiting for the next
// heartbeat tick. With a 400ms heartbeat, a commit well under 200ms on a
// zero-latency network is only possible if Propose triggered the send.
func TestProposeReplicatesWithoutWaitingForHeartbeat(t *testing.T) {
	const hb = 400 * time.Millisecond
	net := transport.NewNetwork(107)
	t.Cleanup(func() { _ = net.Close() })
	ids := []raft.NodeID{"a", "b", "c"}
	nodes := map[raft.NodeID]*raft.Node{}
	for _, id := range ids {
		ep, _ := net.AddNode(id)
		n, err := raft.New(raft.Config{
			ID: id, Peers: ids, Transport: ep, Storage: newMemStore(raft.HardState{}),
			ElectionTimeoutMin: 3 * hb, ElectionTimeoutMax: 6 * hb, HeartbeatInterval: hb,
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = ep.Serve(n)
		nodes[id] = n
		t.Cleanup(n.Stop)
	}
	for _, n := range nodes {
		_ = n.Start()
	}
	var leader *raft.Node
	eventually(t, 10*hb, "leader", func() bool {
		for _, n := range nodes {
			if _, ok := n.State(); ok {
				leader = n
				return true
			}
		}
		return false
	})
	// Let the no-op commit, so the next proposal starts from a quiet state.
	eventually(t, 3*hb, "no-op committed", func() bool { return leader.Status().CommitIndex >= 1 })

	var worst time.Duration
	for i := range 5 {
		start := time.Now()
		idx, _, ok := leader.Propose(fmt.Appendf(nil, "fast-%d", i))
		if !ok {
			t.Fatal("leader refused proposal")
		}
		eventually(t, hb, "commit", func() bool { return leader.Status().CommitIndex >= idx })
		worst = max(worst, time.Since(start))
	}
	if worst >= hb/2 {
		t.Fatalf("slowest commit took %v with a %v heartbeat: Propose is waiting for the tick", worst, hb)
	}
	t.Logf("slowest of 5 commits: %v (heartbeat %v)", worst, hb)
}

func TestNoopCommitsPriorTermEntries(t *testing.T) {
	// All three logs hold two uncommitted term-1 commands. Nobody proposes
	// anything. The new leader's no-op alone must get them committed.
	pre := []raft.LogEntry{
		{Index: 1, Term: 1, Data: []byte("p1")},
		{Index: 2, Term: 1, Data: []byte("p2")},
	}
	hs := raft.HardState{CurrentTerm: 1}
	c := newCluster(t, 3, 108, map[raft.NodeID]*memStore{
		"n1": newMemStoreEntries(hs, pre), "n2": newMemStoreEntries(hs, pre), "n3": newMemStoreEntries(hs, pre),
	})
	c.checkOneLeader(c.ids)
	c.waitApplied(c.ids, 3) // 1, 2 and the no-op at 3
	for _, id := range c.ids {
		if got := c.applies.sequence(id); !slices.Equal(got, []string{"p1", "p2"}) {
			t.Fatalf("%s applied %v, want [p1 p2] (no-ops are not delivered)", id, got)
		}
	}
}

// An isolated leader accepts writes it can never commit. Meanwhile the
// majority elects a new leader and commits different writes at the same
// indices. On healing, the old leader's uncommitted suffix is truncated and
// replaced, and its writes are never applied anywhere.
func TestPartitionedLeaderUncommittedEntriesAreReplaced(t *testing.T) {
	c := newCluster(t, 5, 109, nil)
	c.one("a", 5, c.ids)
	old, oldTerm := c.checkOneLeader(c.ids)

	c.net.Isolate(old)
	var lost []uint64
	for i := range 3 {
		idx, term, ok := c.node(old).Propose(fmt.Appendf(nil, "lost-%d", i))
		if !ok || term != oldTerm {
			t.Fatalf("isolated leader refused proposal %d", i)
		}
		lost = append(lost, idx)
	}

	majority := without(c.ids, old)
	b := c.one("b", 4, majority)
	cc := c.one("c", 4, majority)
	if st := c.node(old).Status(); st.CommitIndex >= lost[0] {
		t.Fatalf("isolated leader committed index %d", st.CommitIndex)
	}

	c.net.Reconnect(old)
	d := c.one("d", 5, c.ids)
	c.waitApplied(c.ids, d)
	for i := range 3 {
		if c.applies.everApplied(fmt.Sprintf("lost-%d", i)) {
			t.Fatalf("uncommitted write lost-%d from the deposed leader was applied", i)
		}
	}
	want := []string{"a", "b", "c", "d"}
	for _, id := range c.ids {
		if got := c.applies.sequence(id); !slices.Equal(got, want) {
			t.Fatalf("%s applied %v, want %v", id, got, want)
		}
	}
	// Every index the deposed leader wrote to now holds an entry from a
	// later term, identical to the new leader's.
	newLeader, _ := c.checkOneLeader(c.ids)
	ol, nl := c.stores[old].snapshotLog(), c.stores[newLeader].snapshotLog()
	for _, i := range append(lost, b, cc) {
		if ol[i-1].Term <= oldTerm || ol[i-1].Term != nl[i-1].Term || string(ol[i-1].Data) != string(nl[i-1].Data) {
			t.Fatalf("index %d: old leader has %+v, new leader %+v", i, ol[i-1], nl[i-1])
		}
	}
}

// A follower whose log diverges from the leader's by 240 entries spread
// over three terms catches up in a handful of rejections, not hundreds,
// thanks to ConflictTerm/ConflictIndex.
func TestFastBacktrackingOverManyTerms(t *testing.T) {
	var common, logA, logB []raft.LogEntry
	for i := 1; i <= 10; i++ {
		common = append(common, raft.LogEntry{Index: uint64(i), Term: 1, Data: fmt.Appendf(nil, "common-%d", i)})
	}
	logA = append(logA, common...) // n1, n2: 100 more entries in term 5
	for i := 11; i <= 110; i++ {
		logA = append(logA, raft.LogEntry{Index: uint64(i), Term: 5, Data: fmt.Appendf(nil, "A-%d", i)})
	}
	logB = append(logB, common...) // n3: 240 entries in terms 2, 3, 4 (never committed)
	for i := 11; i <= 250; i++ {
		term := uint64(2 + (i-11)/80)
		logB = append(logB, raft.LogEntry{Index: uint64(i), Term: term, Data: fmt.Appendf(nil, "B-%d", i)})
	}
	hs := raft.HardState{CurrentTerm: 5}
	c := newCluster(t, 3, 110, map[raft.NodeID]*memStore{
		"n1": newMemStoreEntries(hs, logA),
		"n2": newMemStoreEntries(hs, logA),
		"n3": newMemStoreEntries(hs, logB), // last term 4 < 5: cannot win
	})
	leader, _ := c.checkOneLeader(c.ids)
	if leader == "n3" {
		t.Fatal("n3 won despite a stale log")
	}
	// Index 111 is the leader's no-op. Once n3 applies it, n3 has been
	// repaired: its B entries were replaced by the leader's.
	c.waitApplied([]raft.NodeID{"n3"}, 111)

	rejects := c.handler("n3").rejects.Load()
	t.Logf("n3 caught up across %d divergent entries with %d rejections", len(logB)-10, rejects)
	// Naive decrement-by-one would need ~100 rejections. Fast backup needs
	// about one per divergent term (≈2-3), plus duplicates from heartbeat
	// ticks that race with the catch-up.
	if rejects > 12 {
		t.Fatalf("%d rejections to repair a 3-term divergence: backtracking is not O(terms)", rejects)
	}
	seq := c.applies.sequence("n3")
	if len(seq) != 110 || seq[10] != "A-11" || seq[109] != "A-110" {
		t.Fatalf("n3 applied %d commands (first divergent %q); want the leader's 110", len(seq), seq[10])
	}
	for _, cmd := range seq {
		if cmd[0] == 'B' {
			t.Fatalf("n3 applied its uncommitted entry %q", cmd)
		}
	}
}

// Late, reordered, and duplicated AppendEntries must never truncate entries
// that a newer request already appended, and commitIndex must never
// decrease. Driven directly against the handler for exact control.
func TestLateAppendEntriesIsIdempotent(t *testing.T) {
	store := newMemStore(raft.HardState{CurrentTerm: 1})
	n := newSoloNode(t, store)
	ctx := context.Background()
	ent := func(i, term uint64) raft.LogEntry {
		return raft.LogEntry{Index: i, Term: term, Data: fmt.Appendf(nil, "e%d", i)}
	}
	send := func(prev, prevTerm, commit uint64, es ...raft.LogEntry) *raft.AppendEntriesReply {
		t.Helper()
		r, err := n.HandleAppendEntries(ctx, &raft.AppendEntriesArgs{
			Term: 1, LeaderID: "L", PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: es, LeaderCommit: commit,
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	if r := send(0, 0, 0, ent(1, 1), ent(2, 1), ent(3, 1), ent(4, 1), ent(5, 1)); !r.Success {
		t.Fatal("initial append rejected")
	}
	writes := store.appendCount()

	// The same request duplicated, and older, shorter requests arriving
	// after it. All succeed, none truncate, none write.
	send(0, 0, 0, ent(1, 1), ent(2, 1), ent(3, 1), ent(4, 1), ent(5, 1))
	send(0, 0, 0, ent(1, 1), ent(2, 1), ent(3, 1))
	if r := send(2, 1, 0, ent(3, 1)); !r.Success {
		t.Fatal("late request rejected")
	}
	if got := n.Status().LastLogIndex; got != 5 {
		t.Fatalf("late shorter AppendEntries truncated the log to %d entries", got)
	}
	if store.appendCount() != writes {
		t.Fatalf("redundant requests caused %d writes", store.appendCount()-writes)
	}

	// commitIndex is bounded by the last entry this request proves
	// (index 2 here), not by the follower's log length.
	send(0, 0, 5, ent(1, 1), ent(2, 1))
	if got := n.Status().CommitIndex; got != 2 {
		t.Fatalf("commitIndex = %d, want min(LeaderCommit=5, lastNew=2) = 2", got)
	}
	send(5, 1, 4)
	if got := n.Status().CommitIndex; got != 4 {
		t.Fatalf("commitIndex = %d, want 4", got)
	}
	// An older request with a smaller LeaderCommit arrives late.
	send(0, 0, 1, ent(1, 1))
	if got := n.Status().CommitIndex; got != 4 {
		t.Fatalf("commitIndex regressed to %d", got)
	}
}

// A real conflict (same index, different term) truncates exactly from the
// conflict, and a mismatched PrevLogIndex/PrevLogTerm returns the hints the
// leader's fast backup needs.
func TestAppendEntriesConflictAndHints(t *testing.T) {
	// Follower log terms: [1 1 2 2 2].
	store := newMemStore(raft.HardState{CurrentTerm: 2}, 1, 1, 2, 2, 2)
	n := newSoloNode(t, store)
	ctx := context.Background()
	ae := func(a raft.AppendEntriesArgs) *raft.AppendEntriesReply {
		t.Helper()
		a.LeaderID = "L"
		r, err := n.HandleAppendEntries(ctx, &a)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	// Prev beyond our log: "too short", resume at 6.
	if r := ae(raft.AppendEntriesArgs{Term: 3, PrevLogIndex: 9, PrevLogTerm: 3}); r.Success || r.ConflictTerm != 0 || r.ConflictIndex != 6 {
		t.Fatalf("too-short hint: %+v", r)
	}
	// Prev term mismatch at 4 (we have term 2 there): report term 2 and
	// its first index, 3.
	if r := ae(raft.AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 3}); r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 3 {
		t.Fatalf("term-mismatch hint: %+v", r)
	}
	// Leader (term 3) has [1 1 3]: entry 3 conflicts. Truncate from 3.
	r := ae(raft.AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1,
		Entries: []raft.LogEntry{{Index: 3, Term: 3, Data: []byte("new")}}})
	if !r.Success {
		t.Fatalf("append after conflict rejected: %+v", r)
	}
	log := store.snapshotLog()
	if len(log) != 3 || log[2].Term != 3 || string(log[2].Data) != "new" {
		t.Fatalf("log after conflict = %+v, want [1 1 3(new)]", log)
	}
}

// A crashed follower misses writes, restarts from its persisted log, and
// catches up. It re-applies its log from index 1, which must reproduce
// exactly the same commands.
func TestFollowerRestartCatchesUp(t *testing.T) {
	c := newCluster(t, 3, 111, nil)
	for i := range 5 {
		c.one(fmt.Sprintf("x%d", i), 3, c.ids)
	}
	leader, _ := c.checkOneLeader(c.ids)
	f := without(c.ids, leader)[0]
	c.crash(f)
	var last uint64
	for i := range 5 {
		last = c.one(fmt.Sprintf("y%d", i), 2, without(c.ids, f))
	}
	c.start(f)
	c.waitApplied([]raft.NodeID{f}, last)
	want := []string{"x0", "x1", "x2", "x3", "x4", "y0", "y1", "y2", "y3", "y4"}
	if got := c.applies.sequence(f); !slices.Equal(got, want) {
		t.Fatalf("restarted %s applied %v, want %v", f, got, want)
	}
}

// 60 commands from 6 concurrent clients over a network that drops requests
// and replies, duplicates messages, and adds latency, with a leader
// isolation partway through. Every node ends up having applied the same
// commands in the same order.
func TestReplicationUnderUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5, 112, nil)
	if err := c.net.SetDefaultLinkConfig(transport.LinkConfig{
		DropRequestProb: 0.1,
		DropReplyProb:   0.1,
		DuplicateProb:   0.1,
		MaxLatency:      10 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}

	const clients, perClient = 6, 10
	var wg sync.WaitGroup
	for cl := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perClient {
				c.one(fmt.Sprintf("c%d-%d", cl, i), 3, c.ids)
			}
		}()
	}
	// Partway through, depose the leader to force a takeover with
	// in-flight, half-replicated entries.
	time.Sleep(500 * time.Millisecond)
	if l, _ := c.checkOneLeader(c.ids); l != "" {
		c.net.Isolate(l)
		time.Sleep(time.Second)
		c.net.Reconnect(l)
	}
	wg.Wait()

	// Every command was committed (possibly more than once: client retries
	// are not deduplicated until Day 7).
	for cl := range clients {
		for i := range perClient {
			if cmd := fmt.Sprintf("c%d-%d", cl, i); !c.applies.everApplied(cmd) {
				t.Errorf("%s never applied", cmd)
			}
		}
	}
	// All nodes converge on the identical applied sequence.
	c.net.ClearLinkConfigs()
	final := c.one("final", 5, c.ids)
	c.waitApplied(c.ids, final)
	ref := c.applies.sequence(c.ids[0])
	for _, id := range c.ids[1:] {
		if got := c.applies.sequence(id); !slices.Equal(got, ref) {
			t.Fatalf("%s applied a different sequence than %s:\n%v\n%v", id, c.ids[0], got, ref)
		}
	}
	t.Logf("%d commands applied identically on all 5 nodes", len(ref))
}

// A consumer that stops reading ApplyCh must not make Stop hang or leak
// the apply goroutine.
func TestStopWithBlockedApplyConsumer(t *testing.T) {
	baseline := runtime.NumGoroutine()
	applyCh := make(chan raft.ApplyMsg) // never read
	n, err := raft.New(raft.Config{
		ID: "solo", Peers: []raft.NodeID{"solo"},
		Transport: deadTransport{}, Storage: newMemStore(raft.HardState{}),
		ApplyCh:            applyCh,
		ElectionTimeoutMin: 20 * time.Millisecond, ElectionTimeoutMax: 40 * time.Millisecond,
		HeartbeatInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "single node leads", func() bool { _, l := n.State(); return l })
	for i := range 3 {
		if _, _, ok := n.Propose(fmt.Appendf(nil, "%d", i)); !ok {
			t.Fatal("proposal refused")
		}
	}
	eventually(t, time.Second, "commit", func() bool { return n.Status().CommitIndex >= 4 })

	done := make(chan struct{})
	go func() { n.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop hung on a blocked ApplyCh send")
	}
	expectNoGoroutineLeak(t, baseline)
}
