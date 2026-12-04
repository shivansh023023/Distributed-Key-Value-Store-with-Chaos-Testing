package raft_test

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/transport"
)

// Test timing. The election timeout is about 5x the heartbeat, so that a few
// lost heartbeats or a race-detector slowdown do not cause spurious
// elections.
const (
	testElectionMin = 150 * time.Millisecond
	testElectionMax = 300 * time.Millisecond
	testHeartbeat   = 30 * time.Millisecond
	electionWithin  = 3 * time.Second // generous bound for "a leader appears"
)

// ---------------------------------------------------------------------------
// memStore: in-memory raft.Storage stub for Day 3. It is replaced by the
// real storage package on Day 5.
// ---------------------------------------------------------------------------

type memStore struct {
	mu    sync.Mutex
	hs    raft.HardState
	terms []uint64 // terms[i-1] is the term of log index i
	saves int
}

func newMemStore(hs raft.HardState, logTerms ...uint64) *memStore {
	return &memStore{hs: hs, terms: logTerms}
}

func (s *memStore) LoadHardState() (raft.HardState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, nil
}

func (s *memStore) SaveHardState(hs raft.HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if hs.CurrentTerm < s.hs.CurrentTerm {
		return fmt.Errorf("memStore: term regression %d -> %d", s.hs.CurrentTerm, hs.CurrentTerm)
	}
	s.hs = hs
	s.saves++
	return nil
}

func (s *memStore) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.terms)), nil
}

func (s *memStore) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i == 0 {
		return 0, nil
	}
	if i > uint64(len(s.terms)) {
		return 0, fmt.Errorf("memStore: index %d beyond last %d", i, len(s.terms))
	}
	return s.terms[i-1], nil
}

func (s *memStore) hardState() raft.HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs
}

func (s *memStore) saveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saves
}

// ---------------------------------------------------------------------------
// Persist-before-reveal checkers. These wrap every node in a cluster and
// fail the test if any RPC leaves a node before the state it reveals is
// durable in its store.
// ---------------------------------------------------------------------------

// checkedTransport verifies outbound RPCs against the sender's store.
type checkedTransport struct {
	raft.Transport
	t     *testing.T
	id    raft.NodeID
	store *memStore
}

func (c *checkedTransport) RequestVote(ctx context.Context, to raft.NodeID, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	hs := c.store.hardState()
	if hs.CurrentTerm < a.Term || (hs.CurrentTerm == a.Term && hs.VotedFor != c.id) {
		c.t.Errorf("%s sent RequestVote(term %d) before persisting self-vote; durable state %+v", c.id, a.Term, hs)
	}
	return c.Transport.RequestVote(ctx, to, a)
}

func (c *checkedTransport) AppendEntries(ctx context.Context, to raft.NodeID, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if hs := c.store.hardState(); hs.CurrentTerm < a.Term {
		c.t.Errorf("%s sent AppendEntries(term %d) with durable term %d", c.id, a.Term, hs.CurrentTerm)
	}
	return c.Transport.AppendEntries(ctx, to, a)
}

// checkedHandler verifies replies against the receiver's store.
type checkedHandler struct {
	t     *testing.T
	node  *raft.Node
	store *memStore
}

func (h *checkedHandler) HandleRequestVote(ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	r, err := h.node.HandleRequestVote(ctx, a)
	if err == nil {
		hs := h.store.hardState()
		if hs.CurrentTerm < r.Term {
			h.t.Errorf("%s replied with term %d but durable term is %d", h.node.Status().ID, r.Term, hs.CurrentTerm)
		}
		if r.VoteGranted && hs.CurrentTerm == r.Term && hs.VotedFor != a.CandidateID {
			h.t.Errorf("%s granted vote to %s in term %d before persisting it; durable %+v",
				h.node.Status().ID, a.CandidateID, r.Term, hs)
		}
	}
	return r, err
}

func (h *checkedHandler) HandleAppendEntries(ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	r, err := h.node.HandleAppendEntries(ctx, a)
	if err == nil && h.store.hardState().CurrentTerm < r.Term {
		h.t.Errorf("AppendEntries reply term %d not durable", r.Term)
	}
	return r, err
}

func (h *checkedHandler) HandleInstallSnapshot(ctx context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return h.node.HandleInstallSnapshot(ctx, a)
}

// ---------------------------------------------------------------------------
// leaderLog: Election Safety checker. Every node reports every transition
// to leader, so this sees every leader that ever existed, including
// short-lived ones that polling would miss.
// ---------------------------------------------------------------------------

type leaderLog struct {
	mu         sync.Mutex
	byTerm     map[uint64]raft.NodeID
	violations []string
}

func (l *leaderLog) record(term uint64, id raft.NodeID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if prev, ok := l.byTerm[term]; ok && prev != id {
		l.violations = append(l.violations, fmt.Sprintf("term %d: leaders %s and %s", term, prev, id))
	}
	l.byTerm[term] = id
}

func (l *leaderLog) everLed(id raft.NodeID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.byTerm {
		if x == id {
			return true
		}
	}
	return false
}

func (l *leaderLog) terms() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.byTerm)
}

func (l *leaderLog) check(t *testing.T) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, v := range l.violations {
		t.Errorf("Election Safety violated: %s", v)
	}
}

// ---------------------------------------------------------------------------
// cluster
// ---------------------------------------------------------------------------

type cluster struct {
	t       *testing.T
	net     *transport.Network
	ids     []raft.NodeID
	seed    uint64
	leaders *leaderLog

	mu     sync.Mutex
	nodes  map[raft.NodeID]*raft.Node // live nodes only
	eps    map[raft.NodeID]*transport.MemTransport
	stores map[raft.NodeID]*memStore // survive crashes
}

// newCluster starts n nodes named n1..nN. Optional per-node stores let a
// test preload logs and hard state.
func newCluster(t *testing.T, n int, seed uint64, stores map[raft.NodeID]*memStore) *cluster {
	t.Helper()
	c := &cluster{
		t:       t,
		net:     transport.NewNetwork(seed),
		seed:    seed,
		leaders: &leaderLog{byTerm: make(map[uint64]raft.NodeID)},
		nodes:   make(map[raft.NodeID]*raft.Node),
		eps:     make(map[raft.NodeID]*transport.MemTransport),
		stores:  make(map[raft.NodeID]*memStore),
	}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		c.ids = append(c.ids, id)
		if s, ok := stores[id]; ok {
			c.stores[id] = s
		} else {
			c.stores[id] = newMemStore(raft.HardState{})
		}
	}
	t.Cleanup(c.shutdown)
	for _, id := range c.ids {
		c.start(id)
	}
	return c
}

func (c *cluster) start(id raft.NodeID) {
	c.t.Helper()
	ep, err := c.net.AddNode(id)
	if err != nil {
		c.t.Fatalf("AddNode(%s): %v", id, err)
	}
	store := c.stores[id]
	node, err := raft.New(raft.Config{
		ID:                 id,
		Peers:              c.ids,
		Transport:          &checkedTransport{Transport: ep, t: c.t, id: id, store: store},
		Storage:            store,
		ElectionTimeoutMin: testElectionMin,
		ElectionTimeoutMax: testElectionMax,
		HeartbeatInterval:  testHeartbeat,
		Seed:               c.seed,
	})
	if err != nil {
		c.t.Fatalf("raft.New(%s): %v", id, err)
	}
	node.SetLeaderHook(c.leaders.record)
	if err := ep.Serve(&checkedHandler{t: c.t, node: node, store: store}); err != nil {
		c.t.Fatal(err)
	}
	if err := node.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id], c.eps[id] = node, ep
	c.mu.Unlock()
}

// crash stops a node and takes it off the network. Its store survives.
func (c *cluster) crash(id raft.NodeID) {
	c.mu.Lock()
	node, ep := c.nodes[id], c.eps[id]
	delete(c.nodes, id)
	delete(c.eps, id)
	c.mu.Unlock()
	node.Stop()
	_ = ep.Close()
}

func (c *cluster) node(id raft.NodeID) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) shutdown() {
	c.mu.Lock()
	nodes := make([]*raft.Node, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	c.nodes = map[raft.NodeID]*raft.Node{}
	c.mu.Unlock()
	for _, n := range nodes {
		n.Stop()
	}
	_ = c.net.Close()
	c.leaders.check(c.t)
}

// leadersByTerm returns the live nodes among `among` that currently
// believe they are leader, grouped by term.
func (c *cluster) leadersByTerm(among []raft.NodeID) map[uint64][]raft.NodeID {
	out := map[uint64][]raft.NodeID{}
	for _, id := range among {
		if n := c.node(id); n != nil {
			if term, isLeader := n.State(); isLeader {
				out[term] = append(out[term], id)
			}
		}
	}
	return out
}

// checkOneLeader waits until some node among `among` is leader and returns
// the leader of the highest term. It fails on two leaders in one term.
func (c *cluster) checkOneLeader(among []raft.NodeID) (raft.NodeID, uint64) {
	c.t.Helper()
	deadline := time.Now().Add(electionWithin)
	for time.Now().Before(deadline) {
		byTerm := c.leadersByTerm(among)
		var best uint64
		for term, ls := range byTerm {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			best = max(best, term)
		}
		if len(byTerm) > 0 {
			return byTerm[best][0], best
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("no leader elected among %v within %v", among, electionWithin)
	return "", 0
}

// checkNoLeader asserts that no node among `among` is leader at any point
// during d.
func (c *cluster) checkNoLeader(among []raft.NodeID, d time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if byTerm := c.leadersByTerm(among); len(byTerm) > 0 {
			c.t.Fatalf("unexpected leader among %v: %v", among, byTerm)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// checkTermsAgree waits until every live node among `among` reports term,
// i.e. has heard from the leader of that term.
func (c *cluster) checkTermsAgree(among []raft.NodeID, term uint64) {
	c.t.Helper()
	eventually(c.t, electionWithin, fmt.Sprintf("all of %v at term %d", among, term), func() bool {
		for _, id := range among {
			if n := c.node(id); n != nil {
				if got, _ := n.State(); got != term {
					return false
				}
			}
		}
		return true
	})
}

// waitStable waits until one live node leads and every live node is at its
// term, i.e. any disruption (such as inflated terms after a heal) is over.
func (c *cluster) waitStable() (raft.NodeID, uint64) {
	c.t.Helper()
	var leader raft.NodeID
	var term uint64
	eventually(c.t, 2*electionWithin, "cluster stable under one leader", func() bool {
		leader, term = "", 0
		for _, id := range c.ids {
			n := c.node(id)
			if n == nil {
				continue
			}
			st := n.Status()
			if term != 0 && st.Term != term {
				return false
			}
			term = st.Term
			if st.State == raft.Leader {
				leader = id
			}
		}
		return leader != ""
	})
	return leader, term
}

func without(ids []raft.NodeID, drop ...raft.NodeID) []raft.NodeID {
	skip := map[raft.NodeID]bool{}
	for _, d := range drop {
		skip[d] = true
	}
	var out []raft.NodeID
	for _, id := range ids {
		if !skip[id] {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", timeout, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func expectNoGoroutineLeak(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			buf := make([]byte, 64<<10)
			n := runtime.Stack(buf, true)
			t.Fatalf("goroutine leak: %d alive, baseline %d\n%s", runtime.NumGoroutine(), baseline, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}
