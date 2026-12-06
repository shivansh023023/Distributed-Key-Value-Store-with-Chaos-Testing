package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// Config configures a Server.
type Config struct {
	// Raft configures the underlying Raft node. ApplyCh must be nil: the
	// server owns the apply channel.
	Raft raft.Config
	// SnapshotThreshold makes the server snapshot its state after this
	// many applied commands since the last snapshot. Zero disables
	// snapshots, and the log then grows without bound.
	SnapshotThreshold int
	// LeadershipCheckInterval is how often the server checks whether it
	// lost leadership, so it can fail waiting requests fast instead of
	// letting them run to the caller's deadline. Zero means 50ms.
	LeadershipCheckInterval time.Duration
}

// Stats are counters for observability and tests.
type Stats struct {
	Applied      uint64 // commands executed or deduplicated
	Deduplicated uint64 // retried writes answered from the session table
	Snapshots    uint64 // snapshots taken
	Installs     uint64 // snapshots installed from Raft
}

// Server is a linearizable key-value store replicated with Raft.
//
// Every operation, including Get, is a Raft log entry. A read is
// therefore ordered with all writes by consensus, so a deposed leader that
// still believes it leads cannot answer one: its entry never commits.
// Writes are executed exactly once per (ClientID, SeqNum), and the session
// table that enforces this lives in the replicated state and in every
// snapshot.
//
// Concurrency: one apply goroutine is the only writer of the state. mu
// guards the state and the waiter table. The lock order is s.mu, then the
// Raft node's internal lock. Do holds s.mu across Propose and waiter
// registration, so an entry can never be applied before its waiter
// exists. The apply goroutine holds s.mu when it calls node.Snapshot. Raft
// never calls back into the server while holding its own lock.
type Server struct {
	node      *raft.Node
	applyCh   chan raft.ApplyMsg
	threshold int
	interval  time.Duration

	mu          sync.Mutex
	data        map[string]string
	sessions    map[uint64]session
	lastApplied uint64
	sinceSnap   int
	waiters     map[uint64]*waiter // log index -> request waiting for it
	stats       Stats
	stopped     bool

	done chan struct{}
	wg   sync.WaitGroup
}

// waiter is a client request whose entry was proposed at some log index.
// It resolves when that index is applied, or earlier if the outcome becomes
// unknowable.
type waiter struct {
	term     uint64
	clientID uint64
	seqNum   uint64
	ch       chan Reply // buffered(1): resolving never blocks
}

// NewServer creates the Raft node and starts the server. The caller must
// register Raft() with its transport so peers' RPCs reach the node.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Raft.ApplyCh != nil {
		return nil, errors.New("kv: Config.Raft.ApplyCh must be nil; the server owns it")
	}
	if cfg.SnapshotThreshold < 0 {
		return nil, errors.New("kv: SnapshotThreshold must be >= 0")
	}
	interval := cfg.LeadershipCheckInterval
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	s := &Server{
		applyCh:   make(chan raft.ApplyMsg),
		threshold: cfg.SnapshotThreshold,
		interval:  interval,
		data:      map[string]string{},
		sessions:  map[uint64]session{},
		waiters:   map[uint64]*waiter{},
		done:      make(chan struct{}),
	}
	rc := cfg.Raft
	rc.ApplyCh = s.applyCh
	node, err := raft.New(rc)
	if err != nil {
		return nil, err
	}
	s.node = node
	s.wg.Add(2)
	go s.applyLoop()
	go s.leadershipLoop()
	if err := node.Start(); err != nil {
		s.Stop()
		return nil, err
	}
	return s, nil
}

// Raft returns the underlying node, to register as the transport's RPC
// handler and to read its Status.
func (s *Server) Raft() *raft.Node { return s.node }

// Do executes cmd linearizably and waits for the result. It returns
// ErrWrongLeader (with a LeaderHint) if this server cannot commit the
// request, and ErrTimeout if ctx ends first. Neither one means the command
// did not or will not execute, so clients retry with the same SeqNum.
func (s *Server) Do(ctx context.Context, cmd Command) Reply {
	if cmd.Op < OpGet || cmd.Op > OpDelete {
		return Reply{Err: Err(fmt.Sprintf("kv: unknown op %d", cmd.Op))}
	}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return Reply{Err: ErrShutdown}
	}
	index, term, isLeader := s.node.Propose(EncodeCommand(cmd))
	if !isLeader {
		s.mu.Unlock()
		return Reply{Err: ErrWrongLeader, LeaderHint: string(s.node.Status().Leader)}
	}
	w := &waiter{term: term, clientID: cmd.ClientID, seqNum: cmd.SeqNum, ch: make(chan Reply, 1)}
	if old := s.waiters[index]; old != nil {
		// An earlier proposal at this index came from a term that has
		// since ended. Our entry overwrote it, so it cannot commit.
		resolve(old, Reply{Err: ErrWrongLeader})
	}
	s.waiters[index] = w
	s.mu.Unlock()

	select {
	case r := <-w.ch:
		return r
	case <-ctx.Done():
		s.mu.Lock()
		if s.waiters[index] == w {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
		return Reply{Err: ErrTimeout}
	case <-s.done:
		return Reply{Err: ErrShutdown}
	}
}

func resolve(w *waiter, r Reply) {
	select {
	case w.ch <- r:
	default: // already resolved
	}
}

// applyLoop is the only goroutine that mutates the state machine.
func (s *Server) applyLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			s.mu.Lock()
			switch {
			case m.SnapshotValid:
				s.installSnapshotLocked(m)
			case m.CommandValid:
				s.applyCommandLocked(m)
			}
			s.mu.Unlock()
		}
	}
}

func (s *Server) applyCommandLocked(m raft.ApplyMsg) {
	if m.CommandIndex <= s.lastApplied {
		panic(fmt.Sprintf("kv: apply index %d after %d", m.CommandIndex, s.lastApplied))
	}
	cmd, err := DecodeCommand(m.Command)
	if err != nil {
		// Every replica decodes the same bytes. A bad entry is a bug or
		// corruption that would make replicas diverge, so stop here.
		panic(fmt.Sprintf("kv: undecodable log entry %d: %v", m.CommandIndex, err))
	}
	reply := s.executeLocked(cmd)
	s.lastApplied = m.CommandIndex
	s.stats.Applied++

	// Waiters at lower indices whose entries were never delivered lost
	// their slots to entries the state machine does not see: a new
	// leader's no-op. Their requests did not commit there.
	for idx, w := range s.waiters {
		if idx < m.CommandIndex {
			delete(s.waiters, idx)
			resolve(w, Reply{Err: ErrWrongLeader, LeaderHint: string(s.node.Status().Leader)})
		}
	}

	if w := s.waiters[m.CommandIndex]; w != nil {
		delete(s.waiters, m.CommandIndex)
		if w.term == m.CommandTerm && w.clientID == cmd.ClientID && w.seqNum == cmd.SeqNum {
			resolve(w, reply)
		} else {
			// A different entry committed in the slot this request was
			// proposed at. The request was lost (or may yet commit
			// elsewhere). Never hand it another client's result.
			resolve(w, Reply{Err: ErrWrongLeader, LeaderHint: string(s.node.Status().Leader)})
		}
	}

	s.sinceSnap++
	if s.threshold > 0 && s.sinceSnap >= s.threshold {
		s.snapshotLocked(m.CommandIndex)
	}
}

// executeLocked applies cmd to the state, with exactly-once semantics for
// writes.
func (s *Server) executeLocked(cmd Command) Reply {
	if cmd.Op.isWrite() {
		sess := s.sessions[cmd.ClientID]
		switch {
		case cmd.SeqNum == sess.LastSeq && sess.LastSeq != 0:
			s.stats.Deduplicated++
			return sess.LastReply // a retry: answer it, do not re-execute
		case cmd.SeqNum < sess.LastSeq:
			s.stats.Deduplicated++
			return Reply{Err: ErrStaleRequest}
		}
	}

	var r Reply
	switch cmd.Op {
	case OpGet:
		r.Value, r.Found = s.data[cmd.Key]
	case OpPut:
		s.data[cmd.Key] = cmd.Value
	case OpAppend:
		s.data[cmd.Key] += cmd.Value
	case OpDelete:
		_, r.Found = s.data[cmd.Key]
		delete(s.data, cmd.Key)
	}
	if cmd.Op.isWrite() {
		s.sessions[cmd.ClientID] = session{LastSeq: cmd.SeqNum, LastReply: r}
	}
	return r
}

func (s *Server) snapshotLocked(index uint64) {
	data := encodeState(stateImage{Data: s.data, Sessions: s.sessions})
	switch err := s.node.Snapshot(index, data); {
	case err == nil:
		s.stats.Snapshots++
		s.sinceSnap = 0
	case errors.Is(err, raft.ErrSnapshotIndex):
		// A snapshot from the leader got there first. Nothing to do.
		s.sinceSnap = 0
	case errors.Is(err, raft.ErrStopped):
	default:
		panic(fmt.Sprintf("kv: snapshot at %d: %v", index, err))
	}
}

// installSnapshotLocked replaces the whole state, sessions included, with
// a snapshot from Raft: the leader's, or our own on restart.
func (s *Server) installSnapshotLocked(m raft.ApplyMsg) {
	img, err := decodeState(m.Snapshot)
	if err != nil {
		panic(fmt.Sprintf("kv: undecodable snapshot at %d: %v", m.SnapshotIndex, err))
	}
	s.data, s.sessions = img.Data, img.Sessions
	s.lastApplied = m.SnapshotIndex
	s.sinceSnap = 0
	s.stats.Installs++
	// The entries these waiters were waiting for are folded into the
	// snapshot, so their individual results are unknowable. Retrying is
	// safe: the restored session table answers duplicates.
	for idx, w := range s.waiters {
		if idx <= m.SnapshotIndex {
			delete(s.waiters, idx)
			resolve(w, Reply{Err: ErrWrongLeader})
		}
	}
}

// leadershipLoop fails waiting requests as soon as this server stops
// leading the term they were proposed in. Those entries may never commit,
// and without this loop each request would hang until its own deadline.
func (s *Server) leadershipLoop() {
	defer s.wg.Done()
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
		}
		term, isLeader := s.node.State()
		s.mu.Lock()
		for idx, w := range s.waiters {
			if !isLeader || w.term != term {
				delete(s.waiters, idx)
				resolve(w, Reply{Err: ErrWrongLeader, LeaderHint: string(s.node.Status().Leader)})
			}
		}
		s.mu.Unlock()
	}
}

// Stop shuts the server down. Every waiting Do returns ErrShutdown, and
// all goroutines have exited when Stop returns. The node's storage is not
// closed: it belongs to the caller. Stop is idempotent.
func (s *Server) Stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	close(s.done)
	for idx, w := range s.waiters {
		delete(s.waiters, idx)
		resolve(w, Reply{Err: ErrShutdown})
	}
	s.mu.Unlock()
	// The apply loop may be about to send on applyCh. Raft's apply loop
	// gives up on its send once the node stops, so neither side blocks.
	s.node.Stop()
	s.wg.Wait()
}

// Stats returns a snapshot of the server's counters.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// DebugLookup reads key from this replica's local state. It is NOT
// linearizable: a follower or deposed leader may be behind. It exists for
// tests and inspection, never for serving clients.
func (s *Server) DebugLookup(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

// DebugSession returns the dedup record for a client on this replica.
func (s *Server) DebugSession(clientID uint64) (lastSeq uint64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ss, ok := s.sessions[clientID]
	return ss.LastSeq, ok
}
