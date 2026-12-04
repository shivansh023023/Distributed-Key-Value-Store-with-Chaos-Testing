package transport

import (
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// funcHandler is an RPCHandler whose behaviour can be overridden per RPC.
// By default it echoes back information derived from the args, so that
// tests can tell the reply came from the real handler. It counts calls.
type funcHandler struct {
	vote     func(context.Context, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
	appendFn func(context.Context, *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
	snapshot func(context.Context, *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error)

	votes, appends, snapshots atomic.Int64
}

func (h *funcHandler) HandleRequestVote(ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	h.votes.Add(1)
	if h.vote != nil {
		return h.vote(ctx, a)
	}
	return &raft.RequestVoteReply{Term: a.Term, VoteGranted: a.LastLogIndex > 0}, nil
}

func (h *funcHandler) HandleAppendEntries(ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	h.appends.Add(1)
	if h.appendFn != nil {
		return h.appendFn(ctx, a)
	}
	return &raft.AppendEntriesReply{
		Term:          a.Term,
		Success:       true,
		ConflictIndex: a.PrevLogIndex + uint64(len(a.Entries)),
	}, nil
}

func (h *funcHandler) HandleInstallSnapshot(ctx context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	h.snapshots.Add(1)
	if h.snapshot != nil {
		return h.snapshot(ctx, a)
	}
	return &raft.InstallSnapshotReply{Term: a.Term + uint64(len(a.Data))}, nil
}

func (h *funcHandler) total() int64 {
	return h.votes.Load() + h.appends.Load() + h.snapshots.Load()
}

// sampleAppend returns AppendEntriesArgs with non-trivial nested slices.
func sampleAppend() *raft.AppendEntriesArgs {
	return &raft.AppendEntriesArgs{
		Term:         7,
		LeaderID:     "a",
		PrevLogIndex: 10,
		PrevLogTerm:  6,
		Entries: []raft.LogEntry{
			{Index: 11, Term: 7, Type: raft.EntryNoop},
			{Index: 12, Term: 7, Type: raft.EntryNormal, Data: []byte("put x=1")},
		},
		LeaderCommit: 9,
	}
}

// eventually polls cond until it holds or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// expectNoGoroutineLeak fails the test if, shortly after the test body
// finishes, more goroutines are alive than at baseline.
func expectNoGoroutineLeak(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Fatalf("goroutine leak: %d alive, baseline %d\n%s",
				runtime.NumGoroutine(), baseline, trimStacks(string(buf[:n])))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func trimStacks(s string) string {
	const maxLen = 8 << 10
	if len(s) > maxLen {
		return s[:maxLen] + "\n... (truncated)"
	}
	return strings.TrimSpace(s)
}
