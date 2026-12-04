package transport

import (
	"context"
	"errors"
	"math/rand/v2"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// memCluster builds a network with one serving endpoint per id.
func memCluster(t *testing.T, seed uint64, ids ...raft.NodeID) (*Network, map[raft.NodeID]*MemTransport, map[raft.NodeID]*funcHandler) {
	t.Helper()
	n := NewNetwork(seed)
	t.Cleanup(func() { _ = n.Close() })
	eps := make(map[raft.NodeID]*MemTransport, len(ids))
	hs := make(map[raft.NodeID]*funcHandler, len(ids))
	for _, id := range ids {
		ep, err := n.AddNode(id)
		if err != nil {
			t.Fatalf("AddNode(%q): %v", id, err)
		}
		h := &funcHandler{}
		if err := ep.Serve(h); err != nil {
			t.Fatalf("Serve(%q): %v", id, err)
		}
		eps[id], hs[id] = ep, h
	}
	return n, eps, hs
}

func ctxTimeout(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestMemHappyPathAllRPCs(t *testing.T) {
	_, eps, _ := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)

	var gotVote *raft.RequestVoteArgs
	var gotAppend *raft.AppendEntriesArgs
	var gotSnap *raft.InstallSnapshotArgs
	h := &funcHandler{}
	h.vote = func(_ context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		gotVote = a
		return &raft.RequestVoteReply{Term: a.Term, VoteGranted: true}, nil
	}
	h.appendFn = func(_ context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
		gotAppend = a
		return &raft.AppendEntriesReply{Term: a.Term, Success: true}, nil
	}
	h.snapshot = func(_ context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
		gotSnap = a
		return &raft.InstallSnapshotReply{Term: a.Term}, nil
	}
	// Swap b's handler for the capturing one (fresh endpoint = restart).
	_ = eps["b"].Close()
	b, err := eps["a"].net.AddNode("b")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Serve(h); err != nil {
		t.Fatal(err)
	}

	rv := &raft.RequestVoteArgs{Term: 3, CandidateID: "a", LastLogIndex: 5, LastLogTerm: 2}
	vr, err := eps["a"].RequestVote(ctx, "b", rv)
	if err != nil || !vr.VoteGranted || vr.Term != 3 {
		t.Fatalf("RequestVote = %+v, %v", vr, err)
	}
	if !reflect.DeepEqual(gotVote, rv) {
		t.Errorf("handler got %+v, want %+v", gotVote, rv)
	}

	ae := sampleAppend()
	ar, err := eps["a"].AppendEntries(ctx, "b", ae)
	if err != nil || !ar.Success || ar.Term != 7 {
		t.Fatalf("AppendEntries = %+v, %v", ar, err)
	}
	if !reflect.DeepEqual(gotAppend, ae) {
		t.Errorf("handler got %+v, want %+v", gotAppend, ae)
	}

	is := &raft.InstallSnapshotArgs{Term: 9, LeaderID: "a", LastIncludedIndex: 100, LastIncludedTerm: 8, Data: []byte("snapshot-bytes")}
	sr, err := eps["a"].InstallSnapshot(ctx, "b", is)
	if err != nil || sr.Term != 9 {
		t.Fatalf("InstallSnapshot = %+v, %v", sr, err)
	}
	if !reflect.DeepEqual(gotSnap, is) {
		t.Errorf("handler got %+v, want %+v", gotSnap, is)
	}
}

func TestMemUnknownPeerAndPeerNotServing(t *testing.T) {
	n, eps, _ := memCluster(t, 1, "a")
	ctx := ctxTimeout(t, 5*time.Second)

	if _, err := eps["a"].RequestVote(ctx, "ghost", &raft.RequestVoteArgs{}); !errors.Is(err, ErrUnknownPeer) {
		t.Errorf("to unknown peer: err = %v, want ErrUnknownPeer", err)
	}
	if _, err := n.AddNode("c"); err != nil { // registered but never Serve()d
		t.Fatal(err)
	}
	if _, err := eps["a"].RequestVote(ctx, "c", &raft.RequestVoteArgs{}); !errors.Is(err, ErrUnreachable) {
		t.Errorf("to non-serving peer: err = %v, want ErrUnreachable", err)
	}
	if _, err := eps["a"].RequestVote(ctx, "c", nil); err == nil {
		t.Error("nil args: want error")
	}
}

// One-way partition: a→b is blocked, b→a still works. Blocked RPCs never
// reach the handler.
func TestMemAsymmetricPartition(t *testing.T) {
	n, eps, hs := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)
	n.BlockLink("a", "b")

	if _, err := eps["a"].AppendEntries(ctx, "b", sampleAppend()); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("a->b: err = %v, want ErrUnreachable", err)
	}
	if got := hs["b"].total(); got != 0 {
		t.Fatalf("b's handler ran %d times across a blocked link", got)
	}

	if r, err := eps["b"].AppendEntries(ctx, "a", sampleAppend()); err != nil || !r.Success {
		t.Fatalf("b->a: %+v, %v; want success", r, err)
	}
	if got := hs["a"].appends.Load(); got != 1 {
		t.Fatalf("a's handler ran %d times, want 1", got)
	}

	n.UnblockLink("a", "b")
	if _, err := eps["a"].AppendEntries(ctx, "b", sampleAppend()); err != nil {
		t.Fatalf("a->b after unblock: %v", err)
	}
}

func TestMemSymmetricPartitionAndIsolate(t *testing.T) {
	ids := []raft.NodeID{"1", "2", "3", "4", "5"}
	n, eps, _ := memCluster(t, 1, ids...)
	ctx := ctxTimeout(t, 5*time.Second)

	reach := func(from, to raft.NodeID) bool {
		_, err := eps[from].RequestVote(ctx, to, &raft.RequestVoteArgs{Term: 1})
		if err != nil && !errors.Is(err, ErrUnreachable) {
			t.Fatalf("%s->%s: unexpected error kind: %v", from, to, err)
		}
		return err == nil
	}
	checkAll := func(label string, want func(from, to raft.NodeID) bool) {
		t.Helper()
		for _, from := range ids {
			for _, to := range ids {
				if from == to {
					continue
				}
				if got := reach(from, to); got != want(from, to) {
					t.Errorf("%s: %s->%s reachable=%v, want %v", label, from, to, got, want(from, to))
				}
			}
		}
	}

	minority := map[raft.NodeID]bool{"1": true, "2": true}
	if err := n.Partition([]raft.NodeID{"1", "2"}, []raft.NodeID{"3", "4", "5"}); err != nil {
		t.Fatal(err)
	}
	checkAll("split [1,2]|[3,4,5]", func(f, to raft.NodeID) bool { return minority[f] == minority[to] })

	n.Heal()
	n.Isolate("3")
	checkAll("isolate 3", func(f, to raft.NodeID) bool { return f != "3" && to != "3" })

	n.Reconnect("3")
	checkAll("healed", func(_, _ raft.NodeID) bool { return true })

	if err := n.Partition([]raft.NodeID{"1"}, []raft.NodeID{"1", "2"}); err == nil {
		t.Error("node in two groups: want error")
	}
}

// The request reaches b and its handler runs (state changes there), but
// the reply is lost, so a sees a failure. Raft must treat "error" as
// "unknown outcome", not "did not happen".
func TestMemReplyDropHandlerStillRuns(t *testing.T) {
	n, eps, hs := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)
	if err := n.SetLinkConfig("a", "b", LinkConfig{DropReplyProb: 1}); err != nil {
		t.Fatal(err)
	}

	_, err := eps["a"].RequestVote(ctx, "b", &raft.RequestVoteArgs{Term: 4, CandidateID: "a"})
	if !errors.Is(err, ErrUnreachable) {
		t.Fatalf("err = %v, want ErrUnreachable", err)
	}
	if got := hs["b"].votes.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want exactly 1 (request delivered, reply dropped)", got)
	}

	// The reverse link has its own (default, fault-free) config.
	if _, err := eps["b"].RequestVote(ctx, "a", &raft.RequestVoteArgs{Term: 4}); err != nil {
		t.Fatalf("b->a: %v", err)
	}
}

func TestMemRequestDropHandlerNeverRuns(t *testing.T) {
	n, eps, hs := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)
	if err := n.SetLinkConfig("a", "b", LinkConfig{DropRequestProb: 1}); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, err := eps["a"].AppendEntries(ctx, "b", sampleAppend()); !errors.Is(err, ErrUnreachable) {
			t.Fatalf("err = %v, want ErrUnreachable", err)
		}
	}
	if got := hs["b"].total(); got != 0 {
		t.Fatalf("handler ran %d times, want 0", got)
	}
}

// Mutating a message after sending must not affect the receiver's copy, in
// either direction. With pointer passing, all three checks below would fail.
func TestMemDeepCopyPreventsAliasing(t *testing.T) {
	n := NewNetwork(1)
	t.Cleanup(func() { _ = n.Close() })
	a, _ := n.AddNode("a")
	b, _ := n.AddNode("b")
	ctx := ctxTimeout(t, 5*time.Second)

	var received *raft.AppendEntriesArgs
	var handed *raft.AppendEntriesReply
	h := &funcHandler{appendFn: func(_ context.Context, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
		received = args
		// Receiver scribbles on its own copy.
		args.Entries[1].Data[0] = 'X'
		args.Entries = append(args.Entries[:0], raft.LogEntry{Index: 999})
		handed = &raft.AppendEntriesReply{Term: 7, Success: true}
		return handed, nil
	}}
	if err := b.Serve(h); err != nil {
		t.Fatal(err)
	}
	_ = a.Serve(&funcHandler{})

	sent := sampleAppend()
	reply, err := a.AppendEntries(ctx, "b", sent)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Receiver's mutation did not leak back into the sender's message.
	if !reflect.DeepEqual(sent, sampleAppend()) {
		t.Errorf("sender's args were mutated by receiver: %+v", sent)
	}

	// 2. Sender mutating after send does not reach the receiver's copy.
	snapshot := cloneAppendEntriesArgs(received)
	sent.Entries[1].Data[0] = 'Z'
	sent.Entries[0].Term = 12345
	if !reflect.DeepEqual(received, snapshot) {
		t.Errorf("receiver's args changed when sender mutated its own: %+v", received)
	}

	// 3. Handler mutating its returned reply after the fact does not
	// affect the caller's reply.
	if reply == handed {
		t.Fatal("caller got the handler's reply pointer, not a copy")
	}
	handed.Success = false
	handed.Term = 0
	if !reply.Success || reply.Term != 7 {
		t.Errorf("caller's reply changed via handler's pointer: %+v", reply)
	}
}

func TestCloneHelpersAreDeepAndPreserveNil(t *testing.T) {
	orig := sampleAppend()
	c := cloneAppendEntriesArgs(orig)
	if !reflect.DeepEqual(orig, c) {
		t.Fatalf("clone differs: %+v vs %+v", c, orig)
	}
	if &c.Entries[0] == &orig.Entries[0] || &c.Entries[1].Data[0] == &orig.Entries[1].Data[0] {
		t.Fatal("clone shares backing arrays with original")
	}
	if cloneAppendEntriesArgs(&raft.AppendEntriesArgs{}).Entries != nil {
		t.Error("nil Entries became non-nil")
	}
	if got := cloneInstallSnapshotArgs(&raft.InstallSnapshotArgs{Data: []byte{}}); got.Data == nil {
		t.Error("empty non-nil Data became nil")
	}
	if cloneRequestVoteArgs(nil) != nil || cloneAppendEntriesReply(nil) != nil {
		t.Error("nil clone is non-nil")
	}
}

func TestMemDuplicateDelivery(t *testing.T) {
	n, eps, hs := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)
	if err := n.SetLinkConfig("a", "b", LinkConfig{DuplicateProb: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := eps["a"].AppendEntries(ctx, "b", sampleAppend()); err != nil {
		t.Fatal(err)
	}
	eventually(t, 2*time.Second, "duplicate delivered", func() bool { return hs["b"].appends.Load() == 2 })
}

func TestMemLatencyBounds(t *testing.T) {
	n, eps, _ := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)
	const lat = 20 * time.Millisecond
	if err := n.SetLinkConfig("a", "b", LinkConfig{MinLatency: lat, MaxLatency: lat}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := eps["a"].RequestVote(ctx, "b", &raft.RequestVoteArgs{}); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el < 2*lat {
		t.Errorf("round trip took %v, want >= %v (request + reply latency)", el, 2*lat)
	}
}

// Independent per-message latency means messages overtake each other.
func TestMemLatencyJitterReorders(t *testing.T) {
	n, eps, _ := memCluster(t, 1, "a", "b")
	if err := n.SetDefaultLinkConfig(LinkConfig{MaxLatency: 40 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var order []uint64
	recv, _ := n.AddNode("r")
	_ = recv.Serve(&funcHandler{vote: func(_ context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		mu.Lock()
		order = append(order, a.Term)
		mu.Unlock()
		return &raft.RequestVoteReply{}, nil
	}})
	ctx := ctxTimeout(t, 5*time.Second)

	const msgs = 30
	var wg sync.WaitGroup
	for i := range msgs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = eps["a"].RequestVote(ctx, "r", &raft.RequestVoteArgs{Term: uint64(i)})
		}()
		time.Sleep(time.Millisecond) // send in order, 1ms apart
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(order) != msgs {
		t.Fatalf("delivered %d, want %d", len(order), msgs)
	}
	inversions := 0
	for i := 1; i < len(order); i++ {
		if order[i] < order[i-1] {
			inversions++
		}
	}
	if inversions == 0 {
		t.Fatalf("no reordering observed with 0-40ms jitter: %v", order)
	}
}

// The same seed and the same call sequence must produce identical faults.
func TestMemSeedReproducibility(t *testing.T) {
	run := func(seed uint64) string {
		n, eps, _ := memCluster(t, seed, "a", "b")
		if err := n.SetDefaultLinkConfig(LinkConfig{DropRequestProb: 0.3, DropReplyProb: 0.3}); err != nil {
			t.Fatal(err)
		}
		ctx := ctxTimeout(t, 5*time.Second)
		var pattern []byte
		for range 64 {
			_, err := eps["a"].RequestVote(ctx, "b", &raft.RequestVoteArgs{})
			pattern = append(pattern, map[bool]byte{true: '.', false: 'x'}[err == nil])
		}
		return string(pattern)
	}
	p1, p2, p3 := run(42), run(42), run(43)
	if p1 != p2 {
		t.Fatalf("same seed diverged:\n%s\n%s", p1, p2)
	}
	if p1 == p3 {
		t.Fatalf("different seeds produced identical 64-call pattern %s", p1)
	}
}

// Cancelling during an injected delay returns promptly with the context's
// error. The in-flight message is torn down by Network.Close without
// leaking goroutines.
func TestMemContextCancelDuringDelay(t *testing.T) {
	baseline := runtime.NumGoroutine()
	n := NewNetwork(1)
	a, _ := n.AddNode("a")
	b, _ := n.AddNode("b")
	_ = b.Serve(&funcHandler{})
	if err := n.SetLinkConfig("a", "b", LinkConfig{MinLatency: time.Hour, MaxLatency: time.Hour}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := a.RequestVote(ctx, "b", &raft.RequestVoteArgs{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("call took %v to honor a 50ms deadline", el)
	}

	// Explicit cancel (not deadline) also works.
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel2() }()
	if _, err := a.AppendEntries(ctx2, "b", sampleAppend()); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want Canceled", err)
	}

	closed := make(chan struct{})
	go func() { _ = n.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Network.Close blocked on an in-flight hour-long delay")
	}
	expectNoGoroutineLeak(t, baseline)
}

// A handler blocked on its context is released by Close, and Close waits
// for it.
func TestMemCloseCancelsRunningHandlers(t *testing.T) {
	baseline := runtime.NumGoroutine()
	n := NewNetwork(1)
	a, _ := n.AddNode("a")
	b, _ := n.AddNode("b")
	entered := make(chan struct{})
	var sawCancel bool
	_ = b.Serve(&funcHandler{vote: func(ctx context.Context, _ *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
		close(entered)
		<-ctx.Done()
		sawCancel = true
		return nil, ctx.Err()
	}})
	errc := make(chan error, 1)
	go func() {
		_, err := a.RequestVote(context.Background(), "b", &raft.RequestVoteArgs{})
		errc <- err
	}()
	<-entered
	_ = n.Close()
	if !sawCancel { // safe to read: Close waited for the handler goroutine
		t.Fatal("handler's context was not canceled by Close")
	}
	// Either the caller's endpoint closing or the aborted reply wins the
	// race; both are correct outcomes for a crash mid-RPC.
	if err := <-errc; !errors.Is(err, ErrClosed) && !errors.Is(err, ErrUnreachable) {
		t.Fatalf("caller err = %v, want ErrClosed or ErrUnreachable", err)
	}
	expectNoGoroutineLeak(t, baseline)
}

func TestMemEndpointCloseAndRestart(t *testing.T) {
	n, eps, _ := memCluster(t, 1, "a", "b")
	ctx := ctxTimeout(t, 5*time.Second)

	if _, err := n.AddNode("b"); err == nil {
		t.Fatal("AddNode on an active id: want error")
	}
	if err := eps["b"].Serve(&funcHandler{}); !errors.Is(err, ErrAlreadyServing) {
		t.Fatalf("second Serve: err = %v, want ErrAlreadyServing", err)
	}

	_ = eps["b"].Close()
	_ = eps["b"].Close() // idempotent
	if _, err := eps["b"].RequestVote(ctx, "a", &raft.RequestVoteArgs{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("from closed: err = %v, want ErrClosed", err)
	}
	if _, err := eps["a"].RequestVote(ctx, "b", &raft.RequestVoteArgs{}); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("to closed: err = %v, want ErrUnreachable", err)
	}

	b2, err := n.AddNode("b") // restart
	if err != nil {
		t.Fatal(err)
	}
	if err := b2.Serve(&funcHandler{}); err != nil {
		t.Fatal(err)
	}
	if _, err := eps["a"].RequestVote(ctx, "b", &raft.RequestVoteArgs{}); err != nil {
		t.Fatalf("to restarted node: %v", err)
	}
}

func TestLinkConfigValidate(t *testing.T) {
	bad := []LinkConfig{
		{DropRequestProb: -0.1},
		{DropReplyProb: 1.5},
		{DuplicateProb: 2},
		{MinLatency: -1},
		{MinLatency: 2 * time.Second, MaxLatency: time.Second},
	}
	for _, c := range bad {
		if c.Validate() == nil {
			t.Errorf("Validate(%+v) = nil, want error", c)
		}
	}
	n := NewNetwork(1)
	defer func() { _ = n.Close() }()
	if n.SetDefaultLinkConfig(bad[0]) == nil || n.SetLinkConfig("a", "b", bad[1]) == nil {
		t.Error("setters accepted invalid config")
	}
}

// Many goroutines hammer every link with every RPC type while faults are
// injected and partitions flip underneath them. Run under -race. Every
// failure must be one of the documented sentinel errors, and every success
// must correspond to a real handler invocation.
func TestMemConcurrentFloodUnderFaults(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ids := []raft.NodeID{"1", "2", "3", "4", "5"}
	n := NewNetwork(7)
	eps := map[raft.NodeID]*MemTransport{}
	hs := map[raft.NodeID]*funcHandler{}
	for _, id := range ids {
		ep, _ := n.AddNode(id)
		hs[id] = &funcHandler{}
		_ = ep.Serve(hs[id])
		eps[id] = ep
	}
	if err := n.SetDefaultLinkConfig(LinkConfig{
		DropRequestProb: 0.1, DropReplyProb: 0.1, DuplicateProb: 0.1,
		MaxLatency: 2 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}

	ctx := ctxTimeout(t, 30*time.Second)
	stopChaos := make(chan struct{})
	chaosDone := make(chan struct{})
	go func() { // flip partitions while traffic flows
		defer close(chaosDone)
		r := rand.New(rand.NewPCG(1, 2))
		for {
			select {
			case <-stopChaos:
				return
			case <-time.After(time.Millisecond):
			}
			switch r.IntN(4) {
			case 0:
				_ = n.Partition(ids[:2], ids[2:])
			case 1:
				n.Isolate(ids[r.IntN(len(ids))])
			case 2:
				n.BlockLink(ids[r.IntN(len(ids))], ids[r.IntN(len(ids))])
			default:
				n.Heal()
			}
		}
	}()

	const workersPerNode, callsPerWorker = 8, 60
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes, failures := 0, 0
	for wi, from := range ids {
		for w := range workersPerNode {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := rand.New(rand.NewPCG(uint64(wi), uint64(w)))
				for range callsPerWorker {
					to := ids[r.IntN(len(ids))]
					var err error
					switch r.IntN(3) {
					case 0:
						_, err = eps[from].RequestVote(ctx, to, &raft.RequestVoteArgs{Term: 1, LastLogIndex: 1})
					case 1:
						_, err = eps[from].AppendEntries(ctx, to, sampleAppend())
					default:
						_, err = eps[from].InstallSnapshot(ctx, to, &raft.InstallSnapshotArgs{Data: []byte("s")})
					}
					mu.Lock()
					if err == nil {
						successes++
					} else {
						failures++
						if !errors.Is(err, ErrUnreachable) {
							t.Errorf("unexpected error kind: %v", err)
						}
					}
					mu.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	close(stopChaos)
	<-chaosDone
	_ = n.Close()

	var handled int64
	for _, h := range hs {
		handled += h.total()
	}
	total := len(ids) * workersPerNode * callsPerWorker
	if successes+failures != total {
		t.Fatalf("accounted %d calls, want %d", successes+failures, total)
	}
	if successes == 0 || failures == 0 {
		t.Fatalf("degenerate run: %d successes, %d failures", successes, failures)
	}
	if handled < int64(successes) {
		t.Fatalf("%d successful calls but only %d handler invocations", successes, handled)
	}
	t.Logf("flood: %d calls, %d ok, %d failed, %d handler invocations (incl. duplicates and lost replies)",
		total, successes, failures, handled)
	expectNoGoroutineLeak(t, baseline)
}
