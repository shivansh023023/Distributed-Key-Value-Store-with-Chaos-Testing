package transport

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// httpCluster starts one HTTPTransport per handler on ephemeral loopback
// ports, with every node knowing every other node's address.
func httpCluster(t *testing.T, handlers map[raft.NodeID]RPCHandler) map[raft.NodeID]*HTTPTransport {
	t.Helper()
	ts := make(map[raft.NodeID]*HTTPTransport, len(handlers))
	for id := range handlers {
		tr, err := NewHTTPTransport(HTTPConfig{ID: id, ListenAddr: "127.0.0.1:0"})
		if err != nil {
			t.Fatalf("NewHTTPTransport(%q): %v", id, err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		ts[id] = tr
	}
	for _, tr := range ts {
		for id, peer := range ts {
			tr.SetPeer(id, peer.Addr())
		}
	}
	for id, h := range handlers {
		if err := ts[id].Serve(h); err != nil {
			t.Fatalf("Serve(%q): %v", id, err)
		}
	}
	return ts
}

func TestHTTPHappyPathAllRPCs(t *testing.T) {
	var gotVote *raft.RequestVoteArgs
	var gotAppend *raft.AppendEntriesArgs
	var gotSnap *raft.InstallSnapshotArgs
	h := &funcHandler{
		vote: func(_ context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
			gotVote = a
			return &raft.RequestVoteReply{Term: a.Term, VoteGranted: true}, nil
		},
		appendFn: func(_ context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
			gotAppend = a
			return &raft.AppendEntriesReply{Term: a.Term, ConflictTerm: 5, ConflictIndex: 42}, nil
		},
		snapshot: func(_ context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
			gotSnap = a
			return &raft.InstallSnapshotReply{Term: a.Term}, nil
		},
	}
	ts := httpCluster(t, map[raft.NodeID]RPCHandler{"a": &funcHandler{}, "b": h})
	ctx := ctxTimeout(t, 5*time.Second)
	a := ts["a"]

	rv := &raft.RequestVoteArgs{Term: 3, CandidateID: "a", LastLogIndex: 5, LastLogTerm: 2}
	vr, err := a.RequestVote(ctx, "b", rv)
	if err != nil || !vr.VoteGranted || vr.Term != 3 {
		t.Fatalf("RequestVote = %+v, %v", vr, err)
	}
	if !reflect.DeepEqual(gotVote, rv) {
		t.Errorf("handler got %+v, want %+v", gotVote, rv)
	}

	ae := sampleAppend()
	ar, err := a.AppendEntries(ctx, "b", ae)
	if err != nil {
		t.Fatal(err)
	}
	want := raft.AppendEntriesReply{Term: 7, ConflictTerm: 5, ConflictIndex: 42}
	if *ar != want {
		t.Fatalf("AppendEntries reply = %+v, want %+v", *ar, want)
	}
	// gob does not distinguish nil from empty []byte, so compare
	// field-by-field with that in mind.
	if gotAppend.Term != ae.Term || gotAppend.LeaderID != ae.LeaderID ||
		gotAppend.PrevLogIndex != ae.PrevLogIndex || gotAppend.PrevLogTerm != ae.PrevLogTerm ||
		gotAppend.LeaderCommit != ae.LeaderCommit || len(gotAppend.Entries) != len(ae.Entries) {
		t.Fatalf("handler got %+v, want %+v", gotAppend, ae)
	}
	for i := range ae.Entries {
		g, w := gotAppend.Entries[i], ae.Entries[i]
		if g.Index != w.Index || g.Term != w.Term || g.Type != w.Type || !bytes.Equal(g.Data, w.Data) {
			t.Errorf("entry %d: got %+v, want %+v", i, g, w)
		}
	}

	big := bytes.Repeat([]byte("kv"), 1<<19) // 1 MiB snapshot
	is := &raft.InstallSnapshotArgs{Term: 9, LeaderID: "a", LastIncludedIndex: 100, LastIncludedTerm: 8, Data: big}
	sr, err := a.InstallSnapshot(ctx, "b", is)
	if err != nil || sr.Term != 9 {
		t.Fatalf("InstallSnapshot = %+v, %v", sr, err)
	}
	if !reflect.DeepEqual(gotSnap, is) {
		t.Error("snapshot args did not round-trip")
	}
}

func TestHTTPErrors(t *testing.T) {
	failing := &funcHandler{vote: func(context.Context, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		return nil, errors.New("node shutting down")
	}}
	ts := httpCluster(t, map[raft.NodeID]RPCHandler{"a": &funcHandler{}, "b": failing, "c": &funcHandler{}})
	ctx := ctxTimeout(t, 5*time.Second)
	a := ts["a"]

	if _, err := a.RequestVote(ctx, "ghost", &raft.RequestVoteArgs{}); !errors.Is(err, ErrUnknownPeer) {
		t.Errorf("unknown peer: err = %v, want ErrUnknownPeer", err)
	}

	_, err := a.RequestVote(ctx, "b", &raft.RequestVoteArgs{})
	if !errors.Is(err, ErrUnreachable) || !strings.Contains(err.Error(), "node shutting down") {
		t.Errorf("handler error: err = %v, want ErrUnreachable carrying the message", err)
	}

	_ = ts["c"].Close()
	if _, err := a.RequestVote(ctx, "c", &raft.RequestVoteArgs{}); !errors.Is(err, ErrUnreachable) {
		t.Errorf("peer down: err = %v, want ErrUnreachable", err)
	}

	if _, err := a.RequestVote(ctx, "b", nil); err == nil {
		t.Error("nil args: want error")
	}
	if err := a.Serve(&funcHandler{}); !errors.Is(err, ErrAlreadyServing) {
		t.Errorf("second Serve: err = %v, want ErrAlreadyServing", err)
	}
}

func TestHTTPMessageSizeLimit(t *testing.T) {
	small, err := NewHTTPTransport(HTTPConfig{ID: "b", ListenAddr: "127.0.0.1:0", MaxMessageBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = small.Close() })
	h := &funcHandler{}
	_ = small.Serve(h)
	a, err := NewHTTPTransport(HTTPConfig{ID: "a", ListenAddr: "127.0.0.1:0", Peers: map[raft.NodeID]string{"b": small.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })

	ctx := ctxTimeout(t, 5*time.Second)
	_, err = a.InstallSnapshot(ctx, "b", &raft.InstallSnapshotArgs{Data: make([]byte, 4096)})
	if !errors.Is(err, ErrUnreachable) {
		t.Fatalf("oversized message: err = %v, want ErrUnreachable", err)
	}
	if h.snapshots.Load() != 0 {
		t.Fatal("handler ran for an oversized message")
	}
}

// The caller's deadline must reach the remote handler: a handler blocked on
// its context is released when the caller's budget expires, rather than
// running on for work nobody is waiting for.
func TestHTTPDeadlinePropagation(t *testing.T) {
	type observed struct {
		hadDeadline bool
		budget      time.Duration
		err         error
	}
	seen := make(chan observed, 1)
	h := &funcHandler{appendFn: func(ctx context.Context, _ *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
		dl, ok := ctx.Deadline()
		<-ctx.Done()
		seen <- observed{ok, time.Until(dl), ctx.Err()}
		return nil, ctx.Err()
	}}
	ts := httpCluster(t, map[raft.NodeID]RPCHandler{"a": &funcHandler{}, "b": h})

	const budget = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	start := time.Now()
	_, err := ts["a"].AppendEntries(ctx, "b", sampleAppend())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("caller err = %v, want DeadlineExceeded", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("caller took %v to honor a %v deadline", el, budget)
	}

	select {
	case o := <-seen:
		if !o.hadDeadline {
			t.Fatal("handler context had no deadline: budget was not propagated")
		}
		if o.err == nil {
			t.Fatal("handler context not canceled")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("remote handler still running 2s after the caller gave up")
	}
}

func TestHTTPGracefulShutdownDrainsInFlight(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	h := &funcHandler{vote: func(context.Context, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		close(entered)
		<-release
		return &raft.RequestVoteReply{Term: 1, VoteGranted: true}, nil
	}}
	ts := httpCluster(t, map[raft.NodeID]RPCHandler{"a": &funcHandler{}, "b": h})
	a, b := ts["a"], ts["b"]
	ctx := ctxTimeout(t, 10*time.Second)

	type res struct {
		r   *raft.RequestVoteReply
		err error
	}
	inflight := make(chan res, 1)
	go func() {
		r, err := a.RequestVote(ctx, "b", &raft.RequestVoteArgs{Term: 1})
		inflight <- res{r, err}
	}()
	<-entered

	shutdownErr := make(chan error, 1)
	go func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownErr <- b.Shutdown(sctx)
	}()

	// b's outbound side is closed at once, even while draining.
	eventually(t, 2*time.Second, "b outbound closed", func() bool {
		_, err := b.RequestVote(ctx, "a", &raft.RequestVoteArgs{})
		return errors.Is(err, ErrClosed)
	})
	select {
	case err := <-shutdownErr:
		t.Fatalf("Shutdown returned (%v) before the in-flight RPC finished", err)
	default:
	}

	close(release)
	if r := <-inflight; r.err != nil || !r.r.VoteGranted {
		t.Fatalf("in-flight RPC during graceful shutdown: %+v, %v", r.r, r.err)
	}
	if err := <-shutdownErr; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if _, err := a.RequestVote(ctx, "b", &raft.RequestVoteArgs{}); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("after shutdown: err = %v, want ErrUnreachable", err)
	}
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close after Shutdown: %v", err)
	}
}

// When the drain deadline passes, Shutdown cancels stuck handlers and
// reports the deadline.
func TestHTTPShutdownDeadlineCancelsHandlers(t *testing.T) {
	entered := make(chan struct{})
	released := make(chan struct{})
	h := &funcHandler{vote: func(ctx context.Context, _ *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		close(entered)
		<-ctx.Done()
		close(released)
		return nil, ctx.Err()
	}}
	ts := httpCluster(t, map[raft.NodeID]RPCHandler{"a": &funcHandler{}, "b": h})
	go func() { _, _ = ts["a"].RequestVote(context.Background(), "b", &raft.RequestVoteArgs{}) }()
	<-entered

	sctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := ts["b"].Shutdown(sctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown err = %v, want DeadlineExceeded", err)
	}
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("stuck handler's context was not canceled")
	}
}

// Outbound calls pending when the transport closes return ErrClosed rather
// than hanging until their own deadline.
func TestHTTPCloseFailsPendingOutbound(t *testing.T) {
	entered := make(chan struct{})
	h := &funcHandler{vote: func(ctx context.Context, _ *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	ts := httpCluster(t, map[raft.NodeID]RPCHandler{"a": &funcHandler{}, "b": h})
	errc := make(chan error, 1)
	go func() {
		_, err := ts["a"].RequestVote(context.Background(), "b", &raft.RequestVoteArgs{})
		errc <- err
	}()
	<-entered
	_ = ts["a"].Close()
	select {
	case err := <-errc:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("err = %v, want ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending outbound call not released by Close")
	}
}

func TestHTTPConcurrentFlood(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ids := []raft.NodeID{"1", "2", "3"}
	handlers := map[raft.NodeID]RPCHandler{}
	counters := map[raft.NodeID]*funcHandler{}
	for _, id := range ids {
		h := &funcHandler{}
		handlers[id], counters[id] = h, h
	}

	func() {
		ts := make(map[raft.NodeID]*HTTPTransport)
		for _, id := range ids {
			tr, err := NewHTTPTransport(HTTPConfig{ID: id, ListenAddr: "127.0.0.1:0"})
			if err != nil {
				t.Fatal(err)
			}
			ts[id] = tr
		}
		defer func() {
			for _, tr := range ts {
				_ = tr.Close()
			}
		}()
		for _, tr := range ts {
			for id, p := range ts {
				tr.SetPeer(id, p.Addr())
			}
			_ = tr.Serve(handlers[tr.LocalID()])
		}

		ctx := ctxTimeout(t, 30*time.Second)
		const workers, calls = 16, 25
		var ok atomic.Int64
		var wg sync.WaitGroup
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				from := ts[ids[w%len(ids)]]
				for i := range calls {
					to := ids[(w+i+1)%len(ids)]
					var err error
					switch i % 3 {
					case 0:
						_, err = from.RequestVote(ctx, to, &raft.RequestVoteArgs{Term: uint64(i)})
					case 1:
						_, err = from.AppendEntries(ctx, to, sampleAppend())
					default:
						_, err = from.InstallSnapshot(ctx, to, &raft.InstallSnapshotArgs{Data: []byte("snap")})
					}
					if err != nil {
						t.Errorf("worker %d call %d to %s: %v", w, i, to, err)
						return
					}
					ok.Add(1)
				}
			}()
		}
		wg.Wait()

		var handled int64
		for _, h := range counters {
			handled += h.total()
		}
		if got := ok.Load(); got != workers*calls || handled != got {
			t.Fatalf("ok=%d handled=%d, want both %d", got, handled, workers*calls)
		}
	}()
	expectNoGoroutineLeak(t, baseline)
}
