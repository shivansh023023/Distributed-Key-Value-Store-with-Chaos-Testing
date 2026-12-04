// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014).
//
// This file defines the data types shared by the consensus core, the
// transport layer, and the storage layer. It has no dependencies on
// either of those packages; they depend on it. That keeps the import graph
// one-way:
//
//	transport ──┐
//	            ├──▶ raft (types)
//	storage ────┘
//
// The consensus core uses networking and persistence through small
// interfaces declared in this package (Transport, Storage in raft.go), where
// they are consumed. The concrete implementations satisfy them through Go's
// structural typing, and compile-time assertions in those packages keep the
// two in sync.
package raft

// NodeID identifies a server in the cluster. It is stable across restarts
// and is distinct from the server's network address, which may change.
type NodeID string

// None is the NodeID meaning "no node", e.g. VotedFor when no vote has been
// cast in the current term, or an unknown leader.
const None NodeID = ""

// HardState is the Raft state that must be durable before a node answers any
// RPC (Raft Figure 2, "Persistent state on all servers").
//
// Losing it can break Election Safety. A node that forgets it voted in term
// T could vote twice in T and allow two leaders.
type HardState struct {
	CurrentTerm uint64 // latest term this server has seen; monotonically non-decreasing
	VotedFor    NodeID // candidate voted for in CurrentTerm, or None
}

// Snapshot is a state-machine snapshot that replaces the log up through
// LastIncludedIndex (Raft §7).
type Snapshot struct {
	LastIncludedIndex uint64 // last log index folded into Data
	LastIncludedTerm  uint64 // term of LastIncludedIndex
	Data              []byte // opaque, produced by the state machine
}

// State is the role a Raft server currently plays.
//
// The zero value is Follower: every server starts (and restarts) as a
// follower, so a freshly allocated node is in the correct initial role.
type State uint8

const (
	// Follower passively responds to RPCs from leaders and candidates.
	Follower State = iota
	// Candidate is campaigning to become leader for a new term.
	Candidate
	// Leader handles all client requests and replicates its log.
	Leader
)

// String implements fmt.Stringer.
func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "State(unknown)"
	}
}

// EntryType distinguishes client commands from entries internal to Raft.
type EntryType uint8

const (
	// EntryNormal carries an opaque state-machine command in Data.
	EntryNormal EntryType = iota
	// EntryNoop is appended by a newly elected leader at the start of its
	// term. A leader may only commit entries from its own term by counting
	// replicas (Raft §5.4.2, Figure 8). The no-op lets it commit, and so
	// learn the commit index, without waiting for a client write.
	EntryNoop
)

// String implements fmt.Stringer.
func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "Normal"
	case EntryNoop:
		return "Noop"
	default:
		return "EntryType(unknown)"
	}
}

// LogEntry is a single slot in the replicated log.
//
// The log is 1-indexed. Index 0 / Term 0 is a virtual sentinel entry before
// the first real entry, so PrevLogIndex=0, PrevLogTerm=0 always matches.
type LogEntry struct {
	Index uint64    // position in the log; strictly increasing, no gaps
	Term  uint64    // term in which the leader created this entry
	Type  EntryType // Normal or Noop
	Data  []byte    // opaque command bytes; nil for Noop
}

// RequestVoteArgs is sent by candidates to gather votes (Raft §5.2, Figure 2).
type RequestVoteArgs struct {
	Term         uint64 // candidate's term
	CandidateID  NodeID // candidate requesting the vote
	LastLogIndex uint64 // index of candidate's last log entry (§5.4)
	LastLogTerm  uint64 // term of candidate's last log entry (§5.4)
}

// RequestVoteReply is the response to RequestVoteArgs.
type RequestVoteReply struct {
	Term        uint64 // receiver's currentTerm, so the candidate can update itself
	VoteGranted bool   // true means the candidate received the vote
}

// AppendEntriesArgs is sent by the leader to replicate log entries and as a
// heartbeat when Entries is empty (Raft §5.3, Figure 2).
type AppendEntriesArgs struct {
	Term         uint64     // leader's term
	LeaderID     NodeID     // so followers can redirect clients
	PrevLogIndex uint64     // index of the entry immediately preceding Entries
	PrevLogTerm  uint64     // term of the entry at PrevLogIndex
	Entries      []LogEntry // entries to store; empty for heartbeat
	LeaderCommit uint64     // leader's commitIndex
}

// AppendEntriesReply is the response to AppendEntriesArgs.
//
// ConflictTerm/ConflictIndex implement the "fast backup" optimization
// sketched at the end of Raft §5.3. They let the leader skip a whole
// conflicting term per round trip instead of decrementing nextIndex by one.
type AppendEntriesReply struct {
	Term    uint64 // receiver's currentTerm, so the leader can update itself
	Success bool   // true if follower had an entry matching PrevLogIndex/PrevLogTerm

	// Valid only when Success is false and Term <= leader's term.
	ConflictTerm  uint64 // term of the conflicting entry at PrevLogIndex, or 0 if the log is too short
	ConflictIndex uint64 // first index the follower stores for ConflictTerm, or its log length + 1 if too short
}

// InstallSnapshotArgs is sent by the leader to bring a lagging follower up to
// date when the entries it needs have already been compacted (Raft §7).
//
// The snapshot is sent as a single message rather than in Offset/Done
// chunks (Figure 13). KV snapshots in this project are small enough to fit
// in one message, and one message removes a class of partial-transfer state.
// Chunking can be added later without changing the Transport interface.
type InstallSnapshotArgs struct {
	Term              uint64 // leader's term
	LeaderID          NodeID // so followers can redirect clients
	LastIncludedIndex uint64 // snapshot replaces all entries up through this index
	LastIncludedTerm  uint64 // term of LastIncludedIndex
	Data              []byte // serialized state-machine snapshot
}

// InstallSnapshotReply is the response to InstallSnapshotArgs.
type InstallSnapshotReply struct {
	Term uint64 // receiver's currentTerm, so the leader can update itself
}

// ApplyMsg is delivered by Raft to the state machine, in log order, on the
// apply channel. Exactly one of CommandValid or SnapshotValid is true.
type ApplyMsg struct {
	// CommandValid is true if this message carries a committed log entry.
	CommandValid bool
	Command      []byte // opaque command bytes (LogEntry.Data)
	CommandIndex uint64 // log index of the command
	CommandTerm  uint64 // term of the command; lets the server detect lost leadership

	// SnapshotValid is true if this message carries a snapshot the state
	// machine must install, replacing its state up through SnapshotIndex.
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}
