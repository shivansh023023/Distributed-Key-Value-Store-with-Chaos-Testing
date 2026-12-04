package raft

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// Transport is the subset of networking the consensus core needs. It is
// declared here, at the consumer, so that pkg/transport can import this
// package's message types without creating a cycle. transport.MemTransport
// and transport.HTTPTransport satisfy it, which compile-time assertions in
// pkg/transport check.
//
// The lifecycle (Serve/Close) is deliberately absent. Whoever wires a node
// together owns the transport. The node only sends through it.
type Transport interface {
	RequestVote(ctx context.Context, to NodeID, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to NodeID, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, to NodeID, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Storage is the subset of persistence the consensus core needs. Every
// storage.Storage satisfies it (asserted in pkg/storage).
//
// The log may be compacted: entries through the snapshot's
// LastIncludedIndex are gone. FirstIndex is the first entry still present.
// The boundary FirstIndex-1 still answers Term (with the snapshot's term).
// Raft never asks for anything earlier.
type Storage interface {
	// LoadHardState returns the persisted HardState, or the zero value.
	LoadHardState() (HardState, error)
	// SaveHardState durably replaces the HardState before returning.
	SaveHardState(HardState) error
	// FirstIndex returns the index of the first entry in the log, i.e.
	// the snapshot's LastIncludedIndex + 1 (1 without a snapshot).
	FirstIndex() (uint64, error)
	// LastIndex returns the index of the last log entry, or the
	// snapshot's LastIncludedIndex if the log is empty.
	LastIndex() (uint64, error)
	// Term returns the term of the entry at index i, for
	// FirstIndex-1 <= i <= LastIndex.
	Term(i uint64) (uint64, error)
	// Entries returns the entries in [lo, hi). The returned slice is owned
	// by the caller: later Appends must not modify it.
	Entries(lo, hi uint64) ([]LogEntry, error)
	// Append durably appends contiguous entries before returning. If
	// entries[0].Index <= LastIndex, every existing entry from that index
	// onward is discarded first.
	Append(entries []LogEntry) error
	// SaveSnapshot durably replaces the snapshot and compacts the log
	// through snap.LastIncludedIndex, retaining later entries only if
	// the log has a matching entry at LastIncludedIndex (§7).
	SaveSnapshot(snap Snapshot) error
	// LoadSnapshot returns the current snapshot (zero if none).
	LoadSnapshot() (Snapshot, error)
}

// ErrStopped is returned by RPC handlers and lifecycle methods once Stop has
// been called.
var ErrStopped = errors.New("raft: node stopped")

// Default timing. Following §5.6 of the paper, heartbeat interval ≪
// election timeout ≪ mean time between failures. The 150-300ms range is the
// paper's recommendation.
const (
	DefaultElectionTimeoutMin = 150 * time.Millisecond
	DefaultElectionTimeoutMax = 300 * time.Millisecond
	DefaultHeartbeatInterval  = 50 * time.Millisecond

	// DefaultMaxEntriesPerAppend caps the entries in one AppendEntries RPC,
	// so a far-behind follower catches up in bounded-size batches.
	DefaultMaxEntriesPerAppend = 64
)

// Config configures a Node.
type Config struct {
	// ID is this node's identity. Required.
	ID NodeID
	// Peers lists every voting member of the cluster, including ID.
	Peers []NodeID
	// Transport sends RPCs to peers. Required.
	Transport Transport
	// Storage persists HardState and the log. Required.
	Storage Storage
	// ApplyCh receives, in log order, committed client commands and
	// snapshots to install (a snapshot from the leader, or the node's own
	// snapshot on restart). The node blocks (without holding its lock)
	// until each message is received, so the consumer must keep reading
	// until Stop returns. nil discards them.
	ApplyCh chan<- ApplyMsg

	// ElectionTimeoutMin/Max bound the randomized election timeout.
	// Randomization keeps split votes rare (§5.2). Zero means default.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// HeartbeatInterval is how often a leader asserts its authority. It
	// must be well below ElectionTimeoutMin. Zero means default.
	HeartbeatInterval time.Duration
	// RPCTimeout bounds each outbound RPC. Zero means ElectionTimeoutMin.
	RPCTimeout time.Duration
	// MaxEntriesPerAppend caps entries per AppendEntries. Zero means
	// DefaultMaxEntriesPerAppend.
	MaxEntriesPerAppend int

	// Seed seeds the election-timeout RNG. Zero picks a random seed. Tests
	// set it for reproducible timing.
	Seed uint64
	// Logger receives debug-level state transitions. nil discards.
	Logger *slog.Logger
}

func (c Config) withDefaults() Config {
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = DefaultElectionTimeoutMin
	}
	if c.ElectionTimeoutMax == 0 {
		c.ElectionTimeoutMax = max(DefaultElectionTimeoutMax, c.ElectionTimeoutMin)
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = c.ElectionTimeoutMin
	}
	if c.MaxEntriesPerAppend == 0 {
		c.MaxEntriesPerAppend = DefaultMaxEntriesPerAppend
	}
	if c.Seed == 0 {
		c.Seed = rand.Uint64()
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return c
}

func (c Config) validate() error {
	if c.ID == None {
		return errors.New("raft: Config.ID is empty")
	}
	if c.Transport == nil || c.Storage == nil {
		return errors.New("raft: Config.Transport and Config.Storage are required")
	}
	seen := make(map[NodeID]bool, len(c.Peers))
	for _, p := range c.Peers {
		if p == None {
			return errors.New("raft: Config.Peers contains an empty NodeID")
		}
		if seen[p] {
			return fmt.Errorf("raft: Config.Peers contains %q twice", p)
		}
		seen[p] = true
	}
	if !seen[c.ID] {
		return fmt.Errorf("raft: Config.Peers must include this node's ID %q", c.ID)
	}
	if c.ElectionTimeoutMin <= 0 || c.ElectionTimeoutMax < c.ElectionTimeoutMin {
		return fmt.Errorf("raft: invalid election timeout range [%v, %v]", c.ElectionTimeoutMin, c.ElectionTimeoutMax)
	}
	if c.HeartbeatInterval <= 0 || c.HeartbeatInterval >= c.ElectionTimeoutMin {
		return fmt.Errorf("raft: HeartbeatInterval %v must be positive and below ElectionTimeoutMin %v",
			c.HeartbeatInterval, c.ElectionTimeoutMin)
	}
	if c.RPCTimeout <= 0 {
		return errors.New("raft: RPCTimeout must be positive")
	}
	if c.MaxEntriesPerAppend < 0 {
		return errors.New("raft: MaxEntriesPerAppend must be positive")
	}
	return nil
}

// Status is a point-in-time snapshot of a node's consensus state.
type Status struct {
	ID            NodeID
	Term          uint64
	State         State
	VotedFor      NodeID
	Leader        NodeID // None if unknown
	LastLogIndex  uint64
	CommitIndex   uint64
	LastApplied   uint64
	SnapshotIndex uint64 // log compacted through here
}

// Node is a single Raft server.
//
// Concurrency model: all mutable consensus state is guarded by mu. The lock
// is never held across an outbound RPC. Every RPC runs on its own goroutine
// without the lock. When the reply arrives, the goroutine re-acquires mu and
// re-checks (state, currentTerm) before acting, because anything may have
// changed while it was waiting. Storage writes do happen under mu, so state
// is never visible to other goroutines before it is durable.
type Node struct {
	// Immutable after New.
	id          NodeID
	peers       []NodeID // other members, excluding id
	clusterSize int
	trans       Transport
	store       Storage
	electionMin time.Duration
	electionMax time.Duration
	heartbeat   time.Duration
	rpcTimeout  time.Duration
	maxBatch    int
	applyCh     chan<- ApplyMsg
	logger      *slog.Logger

	// ctx is canceled by Stop. Every background goroutine and outbound RPC
	// derives from it.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// wake nudges the election loop when the deadline moves earlier or
	// the role changes. Buffered so senders never block.
	wake chan struct{}
	// applyNotify wakes the apply loop when commitIndex advances.
	applyNotify chan struct{}

	mu               sync.Mutex
	rng              *rand.Rand
	state            State
	currentTerm      uint64
	votedFor         NodeID
	leader           NodeID
	electionDeadline time.Time
	persisted        HardState    // last HardState written, to skip redundant writes
	commitIndex      uint64       // highest index known committed; volatile, never decreases
	lastApplied      uint64       // highest index the ApplyCh consumer has received; only applyLoop advances it
	dispatched       uint64       // highest index applyLoop has started handing to the consumer
	snapIndex        uint64       // log is compacted through here (storage FirstIndex-1)
	snapTerm         uint64       // term of snapIndex
	pendingSnap      *Snapshot    // snapshot the consumer must install before any later entry
	lead             *leaderState // non-nil only while leader; replaced on every election win
	started          bool
	stopped          bool

	// onLeader, if set, is called (with mu held) on every transition to
	// leader. Test hook for checking Election Safety. See export_test.go.
	onLeader func(term uint64, id NodeID)
}

// New creates a node and loads its persistent state. It does not start any
// goroutines, but the node can already answer RPCs once registered with a
// transport. Start begins the election timer.
func New(cfg Config) (*Node, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	hs, err := cfg.Storage.LoadHardState()
	if err != nil {
		return nil, fmt.Errorf("raft: load hard state: %w", err)
	}
	snap, err := cfg.Storage.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: load snapshot: %w", err)
	}
	peers := make([]NodeID, 0, len(cfg.Peers)-1)
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			peers = append(peers, p)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		id:          cfg.ID,
		peers:       peers,
		clusterSize: len(cfg.Peers),
		trans:       cfg.Transport,
		store:       cfg.Storage,
		electionMin: cfg.ElectionTimeoutMin,
		electionMax: cfg.ElectionTimeoutMax,
		heartbeat:   cfg.HeartbeatInterval,
		rpcTimeout:  cfg.RPCTimeout,
		maxBatch:    cfg.MaxEntriesPerAppend,
		applyCh:     cfg.ApplyCh,
		logger:      cfg.Logger.With("node", string(cfg.ID)),
		ctx:         ctx,
		cancel:      cancel,
		wake:        make(chan struct{}, 1),
		applyNotify: make(chan struct{}, 1),
		// Mixing in the ID keeps nodes given the same Seed from drawing
		// identical timeouts, which would cause endless split votes.
		rng:         rand.New(rand.NewPCG(cfg.Seed, idHash(cfg.ID))),
		state:       Follower, // every server starts (and restarts) as a follower
		currentTerm: hs.CurrentTerm,
		votedFor:    hs.VotedFor,
		persisted:   hs,
	}
	if snap.LastIncludedIndex > 0 {
		// Everything through the snapshot is committed. The state machine
		// starts empty, so the snapshot is the first thing it receives.
		n.snapIndex, n.snapTerm = snap.LastIncludedIndex, snap.LastIncludedTerm
		n.commitIndex = snap.LastIncludedIndex
		n.pendingSnap = &snap
		n.applyNotify <- struct{}{}
	}
	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()
	return n, nil
}

// Start begins the election timer and the apply loop. It may be called once.
func (n *Node) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if n.started {
		return errors.New("raft: node already started")
	}
	n.started = true
	n.resetElectionTimerLocked() // time spent between New and Start does not count
	n.goLocked(n.electionLoop)
	n.goLocked(n.applyLoop)
	n.logger.Debug("started", "term", n.currentTerm)
	return nil
}

// Stop cancels all background goroutines and in-flight RPCs and waits for
// them to exit. RPC handlers return ErrStopped afterwards. It is idempotent.
// The persisted state is untouched, so a new Node built on the same Storage
// resumes where this one left off (simulated crash + restart).
func (n *Node) Stop() {
	n.mu.Lock()
	n.stopped = true
	n.mu.Unlock()
	// No goroutine can be added after stopped is set (see goLocked), so
	// Wait cannot race with Add.
	n.cancel()
	n.wg.Wait()
}

// State returns the current term and whether this node believes it is the
// leader. Belief is not authority: a partitioned old leader still reports
// true until it learns of a higher term.
func (n *Node) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state == Leader
}

// Status returns a snapshot of the node's consensus state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	last, _ := n.lastLogLocked()
	return Status{
		ID: n.id, Term: n.currentTerm, State: n.state, VotedFor: n.votedFor, Leader: n.leader,
		LastLogIndex: last, CommitIndex: n.commitIndex, LastApplied: n.lastApplied,
		SnapshotIndex: n.snapIndex,
	}
}

// goLocked runs f on a tracked goroutine unless the node is stopped.
// n.mu must be held. Holding mu while checking stopped is what makes
// wg.Add safe against Stop's wg.Wait.
func (n *Node) goLocked(f func()) {
	if n.stopped {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		f()
	}()
}

func idHash(id NodeID) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return h.Sum64()
}

func (n *Node) quorum() int { return n.clusterSize/2 + 1 }

// persistLocked makes the in-memory (currentTerm, votedFor) durable. It
// must be called before any action that reveals them to another node:
// sending RequestVote, replying to an RPC, or granting a vote.
//
// A failed write is fatal (fail-stop). Continuing would mean acting on a
// vote or term that a crash could make the node forget, which is exactly
// how two leaders get elected in one term. See docs/ARCHITECTURE.md §4.3.
func (n *Node) persistLocked() {
	hs := HardState{CurrentTerm: n.currentTerm, VotedFor: n.votedFor}
	if hs == n.persisted {
		return
	}
	if err := n.store.SaveHardState(hs); err != nil {
		panic(fmt.Sprintf("raft: node %s: persist hard state %+v: %v", n.id, hs, err))
	}
	n.persisted = hs
}

// termLocked returns the term of the entry at index i. Storage errors are
// fatal: the node cannot make safe decisions about a log it cannot read.
func (n *Node) termLocked(i uint64) uint64 {
	t, err := n.store.Term(i)
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: read term of index %d: %v", n.id, i, err))
	}
	return t
}

// lastLogLocked returns the index and term of the last log entry.
func (n *Node) lastLogLocked() (index, term uint64) {
	index, err := n.store.LastIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: read last index: %v", n.id, err))
	}
	term, err = n.store.Term(index)
	if err != nil {
		panic(fmt.Sprintf("raft: node %s: read term of index %d: %v", n.id, index, err))
	}
	return index, term
}
