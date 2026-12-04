package raft_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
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
	mu        sync.Mutex
	hs        raft.HardState
	snap      raft.Snapshot   // zero if none
	log       []raft.LogEntry // entries after snap; log[0].Index == snap.LastIncludedIndex+1
	saves     int             // SaveHardState calls
	appends   int             // Append calls
	snapSaves int             // SaveSnapshot calls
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

func (s *memStore) first() uint64 { return s.snap.LastIncludedIndex + 1 }
func (s *memStore) last() uint64  { return s.snap.LastIncludedIndex + uint64(len(s.log)) }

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

func (s *memStore) FirstIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first(), nil
}

func (s *memStore) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last(), nil
}

func (s *memStore) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case i == s.snap.LastIncludedIndex:
		return s.snap.LastIncludedTerm, nil
	case i < s.snap.LastIncludedIndex:
		return 0, fmt.Errorf("memStore: index %d compacted (snapshot at %d)", i, s.snap.LastIncludedIndex)
	case i > s.last():
		return 0, fmt.Errorf("memStore: index %d beyond last %d", i, s.last())
	}
	return s.log[i-s.first()].Term, nil
}

func (s *memStore) Entries(lo, hi uint64) ([]raft.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo < s.first() || hi < lo || hi > s.last()+1 {
		return nil, fmt.Errorf("memStore: Entries(%d, %d) out of range [%d, %d]", lo, hi, s.first(), s.last())
	}
	return cloneEntries(s.log[lo-s.first() : hi-s.first()]), nil // caller-owned copy
}

func (s *memStore) Append(entries []raft.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	if first < s.first() || first > s.last()+1 {
		return fmt.Errorf("memStore: Append at %d outside [%d, %d]", first, s.first(), s.last()+1)
	}
	for i, e := range entries {
		if e.Index != first+uint64(i) {
			return fmt.Errorf("memStore: non-contiguous Append: %d at position %d", e.Index, i)
		}
	}
	s.log = append(s.log[:first-s.first()], cloneEntries(entries)...)
	s.appends++
	return nil
}

func (s *memStore) SaveSnapshot(snap raft.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := snap.LastIncludedIndex
	if idx <= s.snap.LastIncludedIndex {
		return fmt.Errorf("memStore: stale snapshot %d (have %d)", idx, s.snap.LastIncludedIndex)
	}
	if idx <= s.last() && s.log[idx-s.first()].Term == snap.LastIncludedTerm {
		s.log = cloneEntries(s.log[idx-s.first()+1:])
	} else {
		s.log = nil
	}
	s.snap = raft.Snapshot{LastIncludedIndex: idx, LastIncludedTerm: snap.LastIncludedTerm, Data: append([]byte(nil), snap.Data...)}
	s.snapSaves++
	return nil
}

func (s *memStore) LoadSnapshot() (raft.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.snap
	out.Data = append([]byte(nil), s.snap.Data...)
	return out, nil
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

func (s *memStore) snapSaveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapSaves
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

// logOf returns the entries still in the log (after any snapshot).
func logOf(s raft.Storage) []raft.LogEntry {
	first, err := s.FirstIndex()
	if err != nil {
		panic(err)
	}
	last, err := s.LastIndex()
	if err != nil {
		panic(err)
	}
	es, err := s.Entries(first, last+1)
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
	t        *testing.T
	node     *raft.Node
	store    raft.Storage
	rejects  atomic.Int64
	installs atomic.Int64 // snapshots this node accepted and persisted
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
		first, _ := h.store.FirstIndex()
		for _, e := range a.Entries {
			if e.Index < first {
				continue // covered by our snapshot
			}
			if e.Index-first >= uint64(len(log)) || log[e.Index-first].Term != e.Term {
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
	before, _ := h.store.LoadSnapshot()
	r, err := h.node.HandleInstallSnapshot(ctx, a)
	if err == nil {
		after, _ := h.store.LoadSnapshot()
		if after.LastIncludedIndex > before.LastIncludedIndex {
			h.installs.Add(1)
			if after.LastIncludedIndex != a.LastIncludedIndex {
				h.t.Errorf("installed snapshot %d, leader sent %d", after.LastIncludedIndex, a.LastIncludedIndex)
			}
		}
		if hardStateOf(h.store).CurrentTerm < r.Term {
			h.t.Errorf("InstallSnapshot reply term %d not durable", r.Term)
		}
	}
	return r, err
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
// node and fails on
//   - two different commands at one index, anywhere, ever, including across
//     restarts and inside snapshots;
//   - a node applying out of order (commands and snapshots alike);
//   - a snapshot whose contents disagree with what was committed.
//
// The test "state machine" is the map index -> command a node has applied.
// A snapshot is that map, JSON-encoded. Installing one replaces the node's
// map wholesale, exactly as a real state machine would.
// ---------------------------------------------------------------------------

type applyChecker struct {
	mu         sync.Mutex
	byIndex    map[uint64]string                 // the one command allowed at each index
	applied    map[raft.NodeID]map[uint64]string // per node, current incarnation's state
	last       map[raft.NodeID]uint64            // per node, highest index applied (command or snapshot)
	snaps      map[raft.NodeID]int               // per node, snapshots installed via ApplyCh
	violations []string
}

func newApplyChecker() *applyChecker {
	return &applyChecker{
		byIndex: map[uint64]string{},
		applied: map[raft.NodeID]map[uint64]string{},
		last:    map[raft.NodeID]uint64{},
		snaps:   map[raft.NodeID]int{},
	}
}

func (a *applyChecker) violate(format string, args ...any) {
	a.violations = append(a.violations, fmt.Sprintf(format, args...))
}

func (a *applyChecker) record(id raft.NodeID, m raft.ApplyMsg) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case m.CommandValid && m.SnapshotValid:
		a.violate("%s: ApplyMsg with both CommandValid and SnapshotValid", id)
	case m.SnapshotValid:
		if m.SnapshotIndex <= a.last[id] {
			a.violate("%s installed snapshot %d after applying %d (moves state backwards)", id, m.SnapshotIndex, a.last[id])
		}
		var state map[uint64]string
		if err := json.Unmarshal(m.Snapshot, &state); err != nil {
			a.violate("%s: undecodable snapshot at %d: %v", id, m.SnapshotIndex, err)
			return
		}
		for i, cmd := range state {
			if i > m.SnapshotIndex {
				a.violate("%s: snapshot at %d contains index %d", id, m.SnapshotIndex, i)
			}
			if prev, ok := a.byIndex[i]; ok && prev != cmd {
				a.violate("State Machine Safety: snapshot on %s has %q at %d, committed was %q", id, cmd, i, prev)
			}
			a.byIndex[i] = cmd
		}
		a.applied[id] = state
		a.last[id] = m.SnapshotIndex
		a.snaps[id]++
	case m.CommandValid:
		cmd := string(m.Command)
		if m.CommandIndex <= a.last[id] {
			a.violate("%s applied index %d after %d", id, m.CommandIndex, a.last[id])
		}
		if prev, ok := a.byIndex[m.CommandIndex]; ok && prev != cmd {
			a.violate("State Machine Safety: index %d applied as %q and as %q (by %s)", m.CommandIndex, prev, cmd, id)
		}
		a.byIndex[m.CommandIndex] = cmd
		if a.applied[id] == nil {
			a.applied[id] = map[uint64]string{}
		}
		a.applied[id][m.CommandIndex] = cmd
		a.last[id] = m.CommandIndex
	default:
		a.violate("%s: empty ApplyMsg", id)
	}
}

// encode returns node id's state (its applied map) as snapshot data.
func (a *applyChecker) encode(id raft.NodeID) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, err := json.Marshal(a.applied[id])
	if err != nil {
		panic(err)
	}
	return b
}

// restart forgets a node's state: a restarted node rebuilds it from its
// snapshot and log.
func (a *applyChecker) restart(id raft.NodeID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.applied, id)
	delete(a.last, id)
}

// nCommitted reports how many nodes have index in their state, and the
// command.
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

// sequence returns the commands in a node's state, in index order.
func (a *applyChecker) sequence(id raft.NodeID) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	idx := make([]uint64, 0, len(a.applied[id]))
	for i := range a.applied[id] {
		idx = append(idx, i)
	}
	slices.Sort(idx)
	out := make([]string, 0, len(idx))
	for _, i := range idx {
		out = append(out, a.applied[id][i])
	}
	return out
}

func (a *applyChecker) snapshotsInstalled(id raft.NodeID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.snaps[id]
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
// are identical in all entries up through that index. Logs may start at
// different indices after compaction, so only the indices both still hold
// are compared. Compacted prefixes are checked through their snapshots by
// the applyChecker.
func checkLogMatching(t *testing.T, stores map[raft.NodeID]raft.Storage) {
	t.Helper()
	ids := make([]raft.NodeID, 0, len(stores))
	for id := range stores {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	byIdx := func(s raft.Storage) map[uint64]raft.LogEntry {
		m := map[uint64]raft.LogEntry{}
		for _, e := range logOf(s) {
			m[e.Index] = e
		}
		return m
	}
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			a, b := byIdx(stores[ids[i]]), byIdx(stores[ids[j]])
			var hi uint64 // highest common index with equal terms
			for k, ea := range a {
				if eb, ok := b[k]; ok && ea.Term == eb.Term && k > hi {
					hi = k
				}
			}
			for k, ea := range a {
				eb, ok := b[k]
				if !ok || k > hi {
					continue
				}
				if ea.Term != eb.Term || ea.Type != eb.Type || !bytes.Equal(ea.Data, eb.Data) {
					t.Errorf("Log Matching violated between %s and %s: both have index %d/term %d, but index %d differs: %+v vs %+v",
						ids[i], ids[j], hi, a[hi].Term, k, ea, eb)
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
	// snapEvery, if > 0, makes each node's state machine snapshot after
	// every snapEvery commands, as a real service would.
	snapEvery int
	barriers  map[raft.NodeID]chan chan struct{} // see waitApplied
	appWG     sync.WaitGroup                     // ApplyCh consumers
	closed    bool
}

// clusterOpts configures newClusterOpts.
type clusterOpts struct {
	stores    map[raft.NodeID]*memStore      // preloaded in-memory stores
	open      func(raft.NodeID) raft.Storage // durable stores, re-opened on restart
	snapEvery int
}

// newCluster starts n nodes named n1..nN. Optional per-node stores let a
// test preload logs and hard state.
func newCluster(t *testing.T, n int, seed uint64, stores map[raft.NodeID]*memStore) *cluster {
	t.Helper()
	return newClusterOpts(t, n, seed, clusterOpts{stores: stores})
}

// newDiskCluster starts n nodes whose storage is opened through open. Each
// crash closes the store, and each restart re-opens it from disk.
func newDiskCluster(t *testing.T, n int, seed uint64, open func(raft.NodeID) raft.Storage) *cluster {
	t.Helper()
	return newClusterOpts(t, n, seed, clusterOpts{open: open})
}

func newClusterOpts(t *testing.T, n int, seed uint64, o clusterOpts) *cluster {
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
		openStore: o.open,
		snapEvery: o.snapEvery,
		barriers:  make(map[raft.NodeID]chan chan struct{}),
	}
	for i := 1; i <= n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		c.ids = append(c.ids, id)
		switch {
		case o.open != nil:
			// opened in start
		case o.stores[id] != nil:
			c.stores[id] = o.stores[id]
		default:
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
	barrier := make(chan chan struct{})
	c.appWG.Add(1)
	go func() {
		defer c.appWG.Done()
		sinceSnap := 0
		for {
			select {
			case m := <-applyCh:
				c.applies.record(id, m)
				if m.SnapshotValid {
					sinceSnap = 0
				}
				if m.CommandValid && c.snapEvery > 0 {
					if sinceSnap++; sinceSnap >= c.snapEvery {
						// Rejected only if a leader's snapshot overtook us.
						if err := node.Snapshot(m.CommandIndex, c.applies.encode(id)); err == nil || errors.Is(err, raft.ErrSnapshotIndex) {
							sinceSnap = 0
						} else {
							c.t.Errorf("%s: Snapshot(%d): %v", id, m.CommandIndex, err)
						}
					}
				}
			case done := <-barrier:
				close(done)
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
	c.barriers[id] = barrier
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

// waitApplied waits until every listed live node has applied through
// index, and its ApplyCh consumer has finished recording it.
//
// LastApplied advances once the consumer has received a message, which can
// be just before the consumer records it. A barrier sent through the
// consumer goroutine closes that gap: the consumer handles messages in
// order, so once it answers the barrier, everything it received earlier
// has been recorded.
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
	for _, id := range among {
		c.mu.Lock()
		b, live := c.barriers[id], c.nodes[id] != nil
		c.mu.Unlock()
		if !live {
			continue
		}
		done := make(chan struct{})
		select {
		case b <- done:
			<-done
		case <-time.After(5 * time.Second):
			c.t.Fatalf("%s: ApplyCh consumer unresponsive", id)
		}
	}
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
