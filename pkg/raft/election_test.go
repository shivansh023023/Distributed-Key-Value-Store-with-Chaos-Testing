package raft_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/transport"
)

// ---------------------------------------------------------------------------
// Cluster-level election behaviour
// ---------------------------------------------------------------------------

func TestInitialElection(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(map[int]string{3: "3-nodes", 5: "5-nodes"}[size], func(t *testing.T) {
			c := newCluster(t, size, uint64(size), nil)
			leader, term := c.checkOneLeader(c.ids)
			if term < 1 {
				t.Fatalf("leader %s has term %d, want >= 1", leader, term)
			}
			// Heartbeats reach every follower, which adopts the term and
			// learns the leader.
			c.checkTermsAgree(c.ids, term)
			for _, id := range c.ids {
				if got := c.node(id).Status().Leader; got != leader {
					t.Errorf("%s thinks leader is %q, want %s", id, got, leader)
				}
			}

			// Stability: no failures means no new elections. One second
			// is more than three maximum election timeouts.
			time.Sleep(time.Second)
			leader2, term2 := c.checkOneLeader(c.ids)
			if leader2 != leader || term2 != term {
				t.Fatalf("unnecessary re-election: leader %s/term %d became %s/term %d", leader, term, leader2, term2)
			}
			if n := c.leaders.terms(); n != 1 {
				t.Fatalf("%d terms had leaders on a fault-free network, want 1", n)
			}
		})
	}
}

func TestSingleNodeClusterElectsItself(t *testing.T) {
	c := newCluster(t, 1, 1, nil)
	if leader, _ := c.checkOneLeader(c.ids); leader != "n1" {
		t.Fatalf("leader = %s, want n1", leader)
	}
}

// Crash leaders one by one. A majority of survivors always elects a new
// leader. Once the majority is gone, nobody can lead. Restoring the majority
// restores a leader. A restarted node keeps its persisted term.
func TestReElectionAfterLeaderCrash(t *testing.T) {
	c := newCluster(t, 5, 11, nil)
	alive := c.ids

	l1, t1 := c.checkOneLeader(alive)
	c.crash(l1)
	alive = without(alive, l1)
	l2, t2 := c.checkOneLeader(alive)
	if t2 <= t1 {
		t.Fatalf("new leader term %d not greater than crashed leader's %d", t2, t1)
	}

	c.crash(l2)
	alive = without(alive, l2) // 3 of 5 left: still a majority
	_, t3 := c.checkOneLeader(alive)
	if t3 <= t2 {
		t.Fatalf("term did not advance: %d -> %d", t2, t3)
	}

	victim := alive[0]
	c.crash(victim)
	alive = without(alive, victim) // 2 of 5: no majority
	c.checkNoLeader(alive, time.Second)

	c.start(l1) // restart: 3 of 5 again
	if got, _ := c.node(l1).State(); got < t1 {
		t.Fatalf("restarted %s has term %d, lost persisted term %d", l1, got, t1)
	}
	alive = append(alive, l1)
	c.checkOneLeader(alive)
}

// An isolated leader keeps believing it leads. That belief is harmless
// because it cannot reach a majority. The rest elect a new leader. On
// reconnection the old leader sees the higher term and steps down.
func TestReElectionAfterLeaderIsolation(t *testing.T) {
	c := newCluster(t, 3, 21, nil)
	l1, t1 := c.checkOneLeader(c.ids)

	c.net.Isolate(l1)
	l2, t2 := c.checkOneLeader(without(c.ids, l1))
	if l2 == l1 || t2 <= t1 {
		t.Fatalf("expected new leader in higher term, got %s/term %d (old %s/term %d)", l2, t2, l1, t1)
	}
	if term, isLeader := c.node(l1).State(); !isLeader || term != t1 {
		t.Fatalf("isolated old leader: term=%d leader=%v; want still leader of term %d", term, isLeader, t1)
	}

	c.net.Reconnect(l1)
	eventually(t, electionWithin, "old leader steps down to the newer term", func() bool {
		term, isLeader := c.node(l1).State()
		return term >= t2 && !(isLeader && term == t1)
	})
	c.checkOneLeader(c.ids)
}

func TestMinorityPartitionCannotElect(t *testing.T) {
	c := newCluster(t, 5, 31, nil)
	l1, t1 := c.checkOneLeader(c.ids)

	// Phase A: two followers cut off. They campaign forever (their terms
	// climb) but never collect 3 votes. The majority side keeps its leader.
	followers := without(c.ids, l1)
	minority := followers[:2]
	if err := c.net.Partition(minority, without(c.ids, minority...)); err != nil {
		t.Fatal(err)
	}
	c.checkNoLeader(minority, time.Second)
	if l, term := c.checkOneLeader(without(c.ids, minority...)); l != l1 || term != t1 {
		t.Fatalf("majority side changed leader to %s/term %d without cause", l, term)
	}
	c.net.Heal() // the minority's inflated terms now force a re-election
	l2, t2 := c.waitStable()

	// Phase B: the current leader is in the minority. The majority elects
	// a new leader in a higher term. On healing, the old leader steps down.
	others := without(c.ids, l2)
	minority = []raft.NodeID{l2, others[0]}
	majority := without(c.ids, minority...)
	if err := c.net.Partition(minority, majority); err != nil {
		t.Fatal(err)
	}
	l3, t3 := c.checkOneLeader(majority)
	if t3 <= t2 {
		t.Fatalf("majority's new leader %s has term %d, want > %d", l3, t3, t2)
	}
	c.net.Heal()
	eventually(t, electionWithin, "old leader adopts higher term", func() bool {
		term, _ := c.node(l2).State()
		return term >= t3
	})
	c.checkOneLeader(c.ids)
}

// Nodes whose logs end in an older term can never become leader while a
// node with a newer log is available. Here n3 has the longest log, but its
// last entry is from term 1, while n1 and n2 end in term 2 (§5.4.1).
func TestStaleLogCandidateNeverWins(t *testing.T) {
	hs := raft.HardState{CurrentTerm: 2}
	c := newCluster(t, 3, 41, map[raft.NodeID]*memStore{
		"n1": newMemStore(hs, 1, 2),
		"n2": newMemStore(hs, 1, 2),
		"n3": newMemStore(hs, 1, 1, 1, 1),
	})
	// Repeatedly force elections that n3 takes part in. Each time the
	// winner must not be n3.
	for range 3 {
		l, _ := c.checkOneLeader(c.ids)
		if l == "n3" {
			t.Fatal("n3 (stale log) became leader")
		}
		c.net.Isolate(l)
		if l2, _ := c.checkOneLeader(without(c.ids, l)); l2 == "n3" {
			t.Fatal("n3 (stale log) became leader")
		}
		c.net.Reconnect(l)
	}
	if c.leaders.everLed("n3") {
		t.Fatal("n3 was leader at some point")
	}
}

// Under drops, lost replies, duplicates, latency, and constantly shifting
// partitions, there is never more than one leader per term, and once the
// partitions heal a single leader emerges even though packet loss
// continues.
func TestElectionSafetyUnderFaultyNetwork(t *testing.T) {
	c := newCluster(t, 5, 51, nil)
	if err := c.net.SetDefaultLinkConfig(transport.LinkConfig{
		DropRequestProb: 0.1,
		DropReplyProb:   0.1,
		DuplicateProb:   0.05,
		MaxLatency:      15 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}

	r := rand.New(rand.NewPCG(51, 51))
	end := time.Now().Add(5 * time.Second)
	for time.Now().Before(end) {
		switch r.IntN(5) {
		case 0, 4: // aim at whoever leads now, to force leadership changes
			c.net.Heal()
			target := c.ids[r.IntN(len(c.ids))]
			var best uint64
			for term, ls := range c.leadersByTerm(c.ids) {
				if term > best {
					best, target = term, ls[0]
				}
			}
			c.net.Isolate(target)
		case 1:
			perm := r.Perm(len(c.ids))
			var a, b []raft.NodeID
			for i, p := range perm {
				if i < 2 {
					a = append(a, c.ids[p])
				} else {
					b = append(b, c.ids[p])
				}
			}
			_ = c.net.Partition(a, b)
		case 2:
			c.net.BlockLink(c.ids[r.IntN(len(c.ids))], c.ids[r.IntN(len(c.ids))])
		default:
			c.net.Heal()
		}
		// Long enough, usually, for an election to complete before the next fault.
		time.Sleep(time.Duration(300+r.IntN(400)) * time.Millisecond)
	}

	c.net.Heal() // link-level loss stays on
	c.checkOneLeader(c.ids)
	c.leaders.check(t)
	t.Logf("%d terms had a leader during the run", c.leaders.terms())
}

// Stop cancels all background work, including RPCs stuck in injected
// latency, and leaves no goroutines behind.
func TestStopLeavesNoGoroutines(t *testing.T) {
	baseline := runtime.NumGoroutine()
	func() {
		c := newCluster(t, 5, 61, nil)
		if err := c.net.SetDefaultLinkConfig(transport.LinkConfig{MinLatency: 5 * time.Millisecond, MaxLatency: 40 * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
		l, _ := c.checkOneLeader(c.ids)
		node := c.node(l)

		c.shutdown()
		node.Stop() // idempotent

		if err := node.Start(); !errors.Is(err, raft.ErrStopped) {
			t.Errorf("Start after Stop: err = %v, want ErrStopped", err)
		}
		if _, err := node.HandleRequestVote(context.Background(), &raft.RequestVoteArgs{Term: 99}); !errors.Is(err, raft.ErrStopped) {
			t.Errorf("handler after Stop: err = %v, want ErrStopped", err)
		}
	}()
	expectNoGoroutineLeak(t, baseline)
}

// ---------------------------------------------------------------------------
// Handler-level unit tests: drive one node's RPC handlers directly, with
// no timers running (New without Start), so every assertion is exact.
// ---------------------------------------------------------------------------

// deadTransport fails every call: the node under test never hears replies.
type deadTransport struct{}

func (deadTransport) RequestVote(context.Context, raft.NodeID, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, transport.ErrUnreachable
}

func (deadTransport) AppendEntries(context.Context, raft.NodeID, *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return nil, transport.ErrUnreachable
}

func (deadTransport) InstallSnapshot(context.Context, raft.NodeID, *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return nil, transport.ErrUnreachable
}

func newSoloNode(t *testing.T, store *memStore) *raft.Node {
	t.Helper()
	n, err := raft.New(raft.Config{
		ID:                 "me",
		Peers:              []raft.NodeID{"me", "c1", "c2", "c3", "c4"},
		Transport:          deadTransport{},
		Storage:            store,
		ElectionTimeoutMin: 10 * time.Second, // never fires during a test
		ElectionTimeoutMax: 20 * time.Second,
		HeartbeatInterval:  time.Second,
		Seed:               1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n
}

// §5.4.1: compare last log term first, then last log index.
func TestRequestVoteUpToDateCheck(t *testing.T) {
	// Receiver's log: terms [1 1 2 3 3], so last index 5 and last term 3.
	store := newMemStore(raft.HardState{CurrentTerm: 3}, 1, 1, 2, 3, 3)
	n := newSoloNode(t, store)
	ctx := context.Background()

	cases := []struct {
		name              string
		lastTerm, lastIdx uint64
		wantGranted       bool
	}{
		{"older last term, much longer log", 2, 100, false},
		{"same last term, shorter log", 3, 4, false},
		{"same last term, same length", 3, 5, true},
		{"same last term, longer log", 3, 9, true},
		{"newer last term, shorter log", 4, 1, true},
	}
	term := uint64(10)
	for _, tc := range cases {
		term++ // a fresh term each time, so the vote is available
		cand := raft.NodeID("cand-" + tc.name[:4])
		r, err := n.HandleRequestVote(ctx, &raft.RequestVoteArgs{
			Term: term, CandidateID: cand, LastLogIndex: tc.lastIdx, LastLogTerm: tc.lastTerm,
		})
		if err != nil {
			t.Fatal(err)
		}
		if r.VoteGranted != tc.wantGranted || r.Term != term {
			t.Errorf("%s: reply %+v, want granted=%v term=%d", tc.name, r, tc.wantGranted, term)
		}
		// The higher term is adopted and persisted even when the vote is
		// refused. votedFor reflects exactly the decision.
		wantHS := raft.HardState{CurrentTerm: term}
		if tc.wantGranted {
			wantHS.VotedFor = cand
		}
		if got := store.hardState(); got != wantHS {
			t.Errorf("%s: durable state %+v, want %+v", tc.name, got, wantHS)
		}
	}
}

// At most one vote per term. Repeating the request from the same candidate
// is idempotent (it may be a retry whose reply was lost).
func TestRequestVoteOneVotePerTerm(t *testing.T) {
	store := newMemStore(raft.HardState{CurrentTerm: 1})
	n := newSoloNode(t, store)
	ctx := context.Background()
	vote := func(cand raft.NodeID) bool {
		r, err := n.HandleRequestVote(ctx, &raft.RequestVoteArgs{Term: 5, CandidateID: cand})
		if err != nil {
			t.Fatal(err)
		}
		return r.VoteGranted
	}
	if !vote("c1") {
		t.Fatal("first vote in term 5 refused")
	}
	if vote("c2") {
		t.Fatal("second candidate granted a vote in the same term")
	}
	if !vote("c1") {
		t.Fatal("retry from the same candidate refused")
	}
	if got := store.hardState(); got != (raft.HardState{CurrentTerm: 5, VotedFor: "c1"}) {
		t.Fatalf("durable state %+v", got)
	}
}

// Stale-term RPCs are rejected with our term and change nothing: no vote,
// no new leader, no timer reset, no write. Valid RPCs do reset the timer.
func TestStaleTermRPCsRejectedWithoutTimerReset(t *testing.T) {
	store := newMemStore(raft.HardState{CurrentTerm: 5, VotedFor: "c1"})
	n := newSoloNode(t, store)
	ctx := context.Background()

	d0 := n.ElectionDeadline()
	saves0 := store.saveCount()
	time.Sleep(5 * time.Millisecond) // so that any reset is visible as a later deadline

	vr, err := n.HandleRequestVote(ctx, &raft.RequestVoteArgs{Term: 4, CandidateID: "c2", LastLogTerm: 9, LastLogIndex: 9})
	if err != nil {
		t.Fatal(err)
	}
	if vr.VoteGranted || vr.Term != 5 {
		t.Errorf("stale RequestVote: reply %+v, want refused with term 5", vr)
	}
	ar, err := n.HandleAppendEntries(ctx, &raft.AppendEntriesArgs{Term: 4, LeaderID: "c2"})
	if err != nil {
		t.Fatal(err)
	}
	if ar.Success || ar.Term != 5 {
		t.Errorf("stale AppendEntries: reply %+v, want rejected with term 5", ar)
	}
	if d := n.ElectionDeadline(); !d.Equal(d0) {
		t.Errorf("stale RPC reset the election timer (%v -> %v)", d0, d)
	}
	st := n.Status()
	if st.Leader != raft.None || st.Term != 5 || st.VotedFor != "c1" || st.State != raft.Follower {
		t.Errorf("stale RPC changed state: %+v", st)
	}
	if store.saveCount() != saves0 {
		t.Errorf("stale RPC caused %d durable writes", store.saveCount()-saves0)
	}

	// Positive control: a current-term heartbeat resets the timer and
	// establishes the leader without rewriting HardState.
	ar, err = n.HandleAppendEntries(ctx, &raft.AppendEntriesArgs{Term: 5, LeaderID: "c1"})
	if err != nil || !ar.Success {
		t.Fatalf("valid heartbeat: %+v, %v", ar, err)
	}
	if d := n.ElectionDeadline(); !d.After(d0) {
		t.Error("valid heartbeat did not reset the election timer")
	}
	if n.Status().Leader != "c1" {
		t.Error("valid heartbeat did not establish the leader")
	}
	if store.saveCount() != saves0 {
		t.Error("same-term heartbeat rewrote HardState")
	}
}

// A refused vote, even in a higher term, does not reset the timer.
// Otherwise a stream of hopeless candidates could keep a node from ever
// timing out.
func TestRefusedVoteDoesNotResetTimer(t *testing.T) {
	store := newMemStore(raft.HardState{CurrentTerm: 1}, 1, 2)
	n := newSoloNode(t, store)
	d0 := n.ElectionDeadline()
	time.Sleep(5 * time.Millisecond)
	r, err := n.HandleRequestVote(context.Background(), &raft.RequestVoteArgs{Term: 7, CandidateID: "c1", LastLogIndex: 1, LastLogTerm: 1})
	if err != nil || r.VoteGranted {
		t.Fatalf("vote with stale log: %+v, %v; want refused", r, err)
	}
	if d := n.ElectionDeadline(); !d.Equal(d0) {
		t.Error("refused vote reset the election timer")
	}
	if got := store.hardState(); got != (raft.HardState{CurrentTerm: 7}) {
		t.Errorf("durable %+v, want term 7 with no vote", got)
	}
}

func TestHigherTermRPCClearsVote(t *testing.T) {
	store := newMemStore(raft.HardState{CurrentTerm: 3, VotedFor: "c1"})
	n := newSoloNode(t, store)
	r, err := n.HandleAppendEntries(context.Background(), &raft.AppendEntriesArgs{Term: 8, LeaderID: "c2"})
	if err != nil || r.Term != 8 {
		t.Fatalf("reply %+v, %v", r, err)
	}
	if got := store.hardState(); got != (raft.HardState{CurrentTerm: 8}) {
		t.Fatalf("durable %+v, want {8, None}", got)
	}
}

func TestConfigValidation(t *testing.T) {
	base := raft.Config{ID: "a", Peers: []raft.NodeID{"a", "b"}, Transport: deadTransport{}, Storage: newMemStore(raft.HardState{})}
	bad := map[string]func(*raft.Config){
		"no ID":             func(c *raft.Config) { c.ID = "" },
		"self not in peers": func(c *raft.Config) { c.Peers = []raft.NodeID{"b", "c"} },
		"duplicate peer":    func(c *raft.Config) { c.Peers = []raft.NodeID{"a", "b", "b"} },
		"no transport":      func(c *raft.Config) { c.Transport = nil },
		"heartbeat >= election": func(c *raft.Config) {
			c.HeartbeatInterval = 200 * time.Millisecond
			c.ElectionTimeoutMin = 200 * time.Millisecond
		},
		"inverted range": func(c *raft.Config) {
			c.ElectionTimeoutMin = 300 * time.Millisecond
			c.ElectionTimeoutMax = 200 * time.Millisecond
		},
	}
	for name, mutate := range bad {
		cfg := base
		mutate(&cfg)
		if _, err := raft.New(cfg); err == nil {
			t.Errorf("%s: New succeeded, want error", name)
		}
	}
	n, err := raft.New(base)
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	n.Stop()
}
