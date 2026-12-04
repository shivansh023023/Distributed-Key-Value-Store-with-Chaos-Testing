package raft_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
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
// memStore: in-memory raft.Storage stub, used until the real storage package
// arrives on Day 5. Its state survives a node's crash, which is how tests
// simulate restarts.
// ---------------------------------------------------------------------------

type memStore struct {
	mu      sync.Mutex
	hs      raft.HardState
	log     []raft.LogEntry // log[i-1] has Index i
	saves   int             // SaveHardState calls
	appends int             // Append calls
}

// newMemStore builds a store whose log has one entry per given term.
func newMemStore(hs raft.HardState, logTerms ...uint64) *memStore {
	s := &memStore{hs: hs}
	for i, t := range logTerms {
		s.log = append(s.log, raft.LogEntry{Index: uint64(i + 1), Term: t})
	}
	return s
}

// newMemStoreEntries builds a store from explicit entries (indexed from 1).
func newMemStoreEntries(hs raft.HardState, entries []raft.LogEntry) *memStore {
	return &memStore{hs: hs, log: cloneEntries(entries)}
}

func cloneEntries(es []raft.LogEntry) []raft.LogEntry {
	out := make([]raft.LogEntry, len(es))
	for i, e := range es {
		out[i] = e
		out[i].Data = append([]byte(nil), e.Data...)
	}
	return out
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
	return uint64(len(s.log)), nil
}

func (s *memStore) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i == 0 {
		return 0, nil
	}
	if i > uint64(len(s.log)) {
		return 0, fmt.Errorf("memStore: index %d beyond last %d", i, len(s.log))
	}
	return s.log[i-1].Term, nil
}

func (s *memStore) Entries(lo, hi uint64) ([]raft.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo < 1 || hi < lo || hi > uint64(len(s.log))+1 {
		return nil, fmt.Errorf("memStore: Entries(%d, %d) out of range (last %d)", lo, hi, len(s.log))
	}
	return cloneEntries(s.log[lo-1 : hi-1]), nil // caller-owned copy
}

func (s *memStore) Append(entries []raft.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	if first < 1 || first > uint64(len(s.log))+1 {
		return fmt.Errorf("memStore: Append at %d leaves a gap (last %d)", first, len(s.log))
	}
	for i, e := range entries {
		if e.Index != first+uint64(i) {
			return fmt.Errorf("memStore: non-contiguous Append: %d at position %d", e.Index, i)
		}
	}
	s.log = append(s.log[:first-1], cloneEntries(entries)...)
	s.appends++
	return nil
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

func (s *memStore) appendCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appends
}

func (s *memStore) snapshotLog() []raft.LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneEntries(s.log)
}

// hardStateOf and logOf read any raft.Storage (memStore or DiskStorage).
func hardStateOf(s raft.Storage) raft.HardState {
	hs, err := s.LoadHardState()
	if err != nil {
		panic(err)
	}
	return hs
}

func logOf(s raft.Storage) []raft.LogEntry {
	last, err := s.LastIndex()
	if err != nil {
		panic(err)
	}
	es, err := s.Entries(1, last+1)
	if err != nil {
		panic(err)
	}
	return es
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
	store raft.Storage
}

func (c *checkedTransport) RequestVote(ctx context.Context, to raft.NodeID, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	hs := hardStateOf(c.store)
	if hs.CurrentTerm < a.Term || (hs.CurrentTerm == a.Term && hs.VotedFor != c.id) {
		c.t.Errorf("%s sent RequestVote(term %d) before persisting self-vote; durable state %+v", c.id, a.Term, hs)
	}
	return c.Transport.RequestVote(ctx, to, a)
}

func (c *checkedTransport) AppendEntries(ctx context.Context, to raft.NodeID, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if hs := hardStateOf(c.store); hs.CurrentTerm < a.Term {
		c.t.Errorf("%s sent AppendEntries(term %d) with durable term %d", c.id, a.Term, hs.CurrentTerm)
	}
	return c.Transport.AppendEntries(ctx, to, a)
}

// checkedHandler verifies replies against the receiver's store, and counts
// AppendEntries rejections.
type checkedHandler struct {
	t       *testing.T
	node    *raft.Node
	store   raft.Storage
	rejects atomic.Int64
}

func (h *checkedHandler) HandleRequestVote(ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	r, err := h.node.HandleRequestVote(ctx, a)
	if err == nil {
		hs := hardStateOf(h.store)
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
	if err != nil {
		return r, err
	}
	if hardStateOf(h.store).CurrentTerm < r.Term {
		h.t.Errorf("AppendEntries reply term %d not durable", r.Term)
	}
	if r.Success {
		// Success promises the leader that these entries are durable
		// here. Check that promise against the store.
		log := logOf(h.store)
		for _, e := range a.Entries {
			if e.Index > uint64(len(log)) || log[e.Index-1].Term != e.Term {
				h.t.Errorf("replied Success but entry %d/term %d is not in durable log", e.Index, e.Term)
				break
			}
		}
	} else if r.Term == a.Term {
		h.rejects.Add(1) // log-mismatch rejection (not a stale-term one)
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
// applyChecker: State Machine Safety checker. Sees every ApplyMsg from every
// node and fails on (a) two different commands at one index, anywhere,
// ever, including across restarts, and (b) a node applying out of order.
// ---------------------------------------------------------------------------

type applyChecker struct {
	mu         sync.Mutex
	byIndex    map[uint64]string                 // the one command allowed at each index
	applied    map[raft.NodeID]map[uint64]string // per node, current incarnation
	order      map[raft.NodeID][]uint64          // per node, indices in apply order
	violations []string
}

func newApplyChecker() *applyChecker {
	return &applyChecker{
		byIndex: map[uint64]string{},
		applied: map[raft.NodeID]map[uint64]string{},
		order:   map[raft.NodeID][]uint64{},
	}
}

func (a *applyChecker) record(id raft.NodeID, m raft.ApplyMsg) {
	a.mu.Lock()
	defer a.mu.Unlock()
	cmd := string(m.Command)
	if !m.CommandValid {
		a.violations = append(a.violations, fmt.Sprintf("%s: ApplyMsg without CommandValid at %d", id, m.CommandIndex))
		return
	}
	if ord := a.order[id]; len(ord) > 0 && m.CommandIndex <= ord[len(ord)-1] {
		a.violations = append(a.violations, fmt.Sprintf("%s applied index %d after %d", id, m.CommandIndex, ord[len(ord)-1]))
	}
	if prev, ok := a.byIndex[m.CommandIndex]; ok && prev != cmd {
		a.violations = append(a.violations, fmt.Sprintf(
			"State Machine Safety: index %d applied as %q and as %q (by %s)", m.CommandIndex, prev, cmd, id))
	}
	a.byIndex[m.CommandIndex] = cmd
	if a.applied[id] == nil {
		a.applied[id] = map[uint64]string{}
	}
	a.applied[id][m.CommandIndex] = cmd
	a.order[id] = append(a.order[id], m.CommandIndex)
}

// restart forgets a node's applied history: a restarted node re-applies
// its log from the beginning.
func (a *applyChecker) restart(id raft.NodeID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.applied, id)
	delete(a.order, id)
}

// nCommitted reports how many nodes have applied index, and the command.
func (a *applyChecker) nCommitted(index uint64) (int, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	count := 0
	for _, m := range a.applied {
		if _, ok := m[index]; ok {
			count++
		}
	}
	return count, a.byIndex[index]
}

func (a *applyChecker) everApplied(cmd string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range a.byIndex {
		if c == cmd {
			return true
		}
	}
	return false
}

// sequence returns the commands a node applied, in order.
func (a *applyChecker) sequence(id raft.NodeID) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	for _, i := range a.order[id] {
		out = append(out, a.applied[id][i])
	}
	return out
}

func (a *applyChecker) check(t *testing.T) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, v := range a.violations {
		t.Error(v)
	}
}

// checkLogMatching verifies the Log Matching Property over every pair of
// stores: if two logs have an entry with the same index and term, the logs
// are identical in all entries up through that index.
func checkLogMatching(t *testing.T, stores map[raft.NodeID]raft.Storage) {
	t.Helper()
	ids := make([]raft.NodeID, 0, len(stores))
	for id := range stores {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			a, b := logOf(stores[ids[i]]), logOf(stores[ids[j]])
			hi := 0 // highest position where both have the same term
			for k := 0; k < min(len(a), len(b)); k++ {
				if a[k].Term == b[k].Term {
					hi = k + 1
				}
			}
			for k := 0; k < hi; k++ {
				if a[k].Term != b[k].Term || a[k].Type != b[k].Type || !bytes.Equal(a[k].Data, b[k].Data) {
					t.Errorf("Log Matching violated between %s and %s: both have index %d/term %d, but index %d differs: %+v vs %+v",
						ids[i], ids[j], hi, a[hi-1].Term, k+1, a[k], b[k])
					break
				}
			}
		}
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
	applies *applyChecker

	mu       sync.Mutex
	nodes    map[raft.NodeID]*raft.Node // live nodes only
	eps      map[raft.NodeID]*transport.MemTransport
	handlers map[raft.NodeID]*checkedHandler
	stops    map[raft.NodeID]chan struct{} // stops a node's ApplyCh consumer
	stores   map[raft.NodeID]raft.Storage  // memStores survive crashes in memory
	// openStore, if set, opens a node's durable storage. Such stores are
	// closed on crash and re-opened from disk on restart, so a restart
	// exercises real recovery.
	openStore func(raft.NodeID) raft.Storage
	appWG     sync.WaitGroup // ApplyCh consumers
	closed    bool
}

// newCluster starts n nodes named n1..nN. Optional per-node stores let a
// test preload logs and hard state.
func newCluster(t *testing.T, n int, seed uint64, stores map[raft.NodeID]*memStore) *cluster {
	t.Helper()
	c := &cluster{
		t:        t,
		net:      transport.NewNetwork(seed),
		seed:     seed,
		leaders:  &leaderLog{byTerm: make(map[uint64]raft.NodeID)},
		applies:  newApplyChecker(),
		nodes:    make(map[raft.NodeID]*raft.Node),
		eps:      make(map[raft.NodeID]*transport.MemTransport),
		handlers: make(map[raft.NodeID]*checkedHandler),
		stops:    make(map[raft.NodeID]chan struct{}),
		stores:   make(map[raft.NodeID]raft.Storage),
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

// newDiskCluster starts n nodes whose storage is opened through open. Each
// crash closes the store, and each restart re-opens it from disk.
func newDiskCluster(t *testing.T, n int, seed uint64, open func(raft.NodeID) raft.Storage) *cluster {
	t.Helper()
	c := &cluster{
		t:         t,
		net:       transport.NewNetwork(seed),
		seed:      seed,
		leaders:   &leaderLog{byTerm: make(map[uint64]raft.NodeID)},
		applies:   newApplyChecker(),
		nodes:     make(map[raft.NodeID]*raft.Node),
		eps:       make(map[raft.NodeID]*transport.MemTransport),
		handlers:  make(map[raft.NodeID]*checkedHandler),
		stops:     make(map[raft.NodeID]chan struct{}),
		stores:    make(map[raft.NodeID]raft.Storage),
		openStore: open,
	}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, raft.NodeID(fmt.Sprintf("n%d", i)))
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
	if c.stores[id] == nil {
		c.stores[id] = c.openStore(id)
	}
	store := c.stores[id]
	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.New(raft.Config{
		ID:                 id,
		Peers:              c.ids,
		Transport:          &checkedTransport{Transport: ep, t: c.t, id: id, store: store},
		Storage:            store,
		ApplyCh:            applyCh,
		ElectionTimeoutMin: testElectionMin,
		ElectionTimeoutMax: testElectionMax,
		HeartbeatInterval:  testHeartbeat,
		Seed:               c.seed,
	})
	if err != nil {
		c.t.Fatalf("raft.New(%s): %v", id, err)
	}
	node.SetLeaderHook(c.leaders.record)
	h := &checkedHandler{t: c.t, node: node, store: store}
	if err := ep.Serve(h); err != nil {
		c.t.Fatal(err)
	}

	c.applies.restart(id)
	stop := make(chan struct{})
	c.appWG.Add(1)
	go func() {
		defer c.appWG.Done()
		for {
			select {
			case m := <-applyCh:
				c.applies.record(id, m)
			case <-stop:
				return
			}
		}
	}()

	if err := node.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id], c.eps[id], c.handlers[id], c.stops[id] = node, ep, h, stop
	c.mu.Unlock()
}

// crash stops a node and takes it off the network, returning its final
// Status (read before any store is closed). A memStore survives in memory.
// A durable store is closed, and restart re-opens it from disk.
func (c *cluster) crash(id raft.NodeID) raft.Status {
	st := c.stopNode(id).Status()
	if c.openStore != nil {
		if cl, ok := c.stores[id].(interface{ Close() error }); ok {
			if err := cl.Close(); err != nil {
				c.t.Errorf("close store of %s: %v", id, err)
			}
		}
		c.stores[id] = nil
	}
	return st
}

func (c *cluster) stopNode(id raft.NodeID) *raft.Node {
	c.mu.Lock()
	node, ep, stop := c.nodes[id], c.eps[id], c.stops[id]
	delete(c.nodes, id)
	delete(c.eps, id)
	delete(c.stops, id)
	c.mu.Unlock()
	node.Stop() // first, so the apply loop is not left blocked on a send
	close(stop)
	_ = ep.Close()
	return node
}

func (c *cluster) node(id raft.NodeID) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) handler(id raft.NodeID) *checkedHandler {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handlers[id]
}

func (c *cluster) shutdown() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	ids := make([]raft.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.stopNode(id)
	}
	_ = c.net.Close()
	c.appWG.Wait()
	c.leaders.check(c.t)
	c.applies.check(c.t)
	live := map[raft.NodeID]raft.Storage{}
	for id, s := range c.stores {
		if s != nil {
			live[id] = s
		}
	}
	checkLogMatching(c.t, live)
	for _, s := range live {
		if cl, ok := s.(interface{ Close() error }); ok {
			_ = cl.Close()
		}
	}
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

// one submits cmd through whichever node among `among` leads, and retries
// (possibly with a new leader) until at least `expected` nodes have applied
// cmd at the returned index. Like a real client, it may cause cmd to be
// committed more than once. Callers that care use unique commands.
func (c *cluster) one(cmd string, expected int, among []raft.NodeID) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		var index uint64
		proposed := false
		// Prefer the leader of the highest term: an isolated stale leader
		// would accept the command but never commit it.
		byTerm := c.leadersByTerm(among)
		var best uint64
		for term := range byTerm {
			best = max(best, term)
		}
		if ls, ok := byTerm[best]; ok {
			if n := c.node(ls[0]); n != nil {
				index, _, proposed = n.Propose([]byte(cmd))
			}
		}
		if !proposed {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		waitUntil := time.Now().Add(2 * time.Second)
		for time.Now().Before(waitUntil) {
			count, got := c.applies.nCommitted(index)
			if count > 0 && got != cmd {
				break // a different command won this index; resubmit
			}
			if count >= expected {
				return index
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%q) did not commit on %d nodes within 15s", cmd, expected)
	return 0
}

// waitApplied waits until every listed live node has applied through index.
func (c *cluster) waitApplied(among []raft.NodeID, index uint64) {
	c.t.Helper()
	eventually(c.t, 2*electionWithin, fmt.Sprintf("%v applied through %d", among, index), func() bool {
		for _, id := range among {
			if n := c.node(id); n != nil && n.Status().LastApplied < index {
				return false
			}
		}
		return true
	})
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
