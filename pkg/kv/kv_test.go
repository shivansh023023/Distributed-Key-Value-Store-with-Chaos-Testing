package kv_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/kv"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/storage"
	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/transport"
)

// ---------------------------------------------------------------------------
// Client network: an in-memory kv.Caller with fault injection. It is
// separate from the Raft network, so a client can still reach a leader
// that is cut off from its peers (the stale-leader scenario).
// ---------------------------------------------------------------------------

var (
	errUnreachable = errors.New("test: server unreachable")
	errDropped     = errors.New("test: reply dropped")
)

type clientNet struct {
	mu          sync.Mutex
	servers     map[raft.NodeID]*kv.Server
	cut         map[raft.NodeID]bool // client cannot reach
	dropReplies int                  // drop the next N successful replies (after execution)
	dropProb    float64              // drop any reply with this probability
	rng         *rand.Rand
	calls       []raft.NodeID // every server called, in order
	dropped     int
}

func newClientNet(seed uint64) *clientNet {
	return &clientNet{
		servers: map[raft.NodeID]*kv.Server{},
		cut:     map[raft.NodeID]bool{},
		rng:     rand.New(rand.NewPCG(seed, seed+1)),
	}
}

func (n *clientNet) Call(ctx context.Context, server raft.NodeID, cmd kv.Command) (kv.Reply, error) {
	n.mu.Lock()
	srv, cut := n.servers[server], n.cut[server]
	n.calls = append(n.calls, server)
	n.mu.Unlock()
	if srv == nil || cut {
		return kv.Reply{}, errUnreachable
	}
	r := srv.Do(ctx, cmd)

	n.mu.Lock()
	defer n.mu.Unlock()
	drop := false
	if n.dropReplies > 0 && r.Err == kv.OK {
		n.dropReplies--
		drop = true
	} else if n.dropProb > 0 && n.rng.Float64() < n.dropProb {
		drop = true
	}
	if drop {
		n.dropped++
		return kv.Reply{}, errDropped // the server DID execute it
	}
	return r, nil
}

func (n *clientNet) set(id raft.NodeID, s *kv.Server) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if s == nil {
		delete(n.servers, id)
	} else {
		n.servers[id] = s
	}
}

func (n *clientNet) callLog() []raft.NodeID {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.calls)
}

// ---------------------------------------------------------------------------
// Cluster of kv.Servers on DiskStorage over the in-memory Raft network.
// ---------------------------------------------------------------------------

type kvCluster struct {
	t         *testing.T
	ids       []raft.NodeID
	base      string
	threshold int
	check     time.Duration // kv.Config.LeadershipCheckInterval (0 = default)
	rnet      *transport.Network
	cnet      *clientNet

	mu      sync.Mutex
	servers map[raft.NodeID]*kv.Server
	stores  map[raft.NodeID]*storage.DiskStorage
	eps     map[raft.NodeID]*transport.MemTransport
}

func newKVCluster(t *testing.T, n int, seed uint64, threshold int) *kvCluster {
	t.Helper()
	return newKVClusterWith(t, n, seed, threshold, 0)
}

func newKVClusterWith(t *testing.T, n int, seed uint64, threshold int, check time.Duration) *kvCluster {
	t.Helper()
	c := &kvCluster{
		t: t, base: t.TempDir(), threshold: threshold, check: check,
		rnet: transport.NewNetwork(seed), cnet: newClientNet(seed),
		servers: map[raft.NodeID]*kv.Server{},
		stores:  map[raft.NodeID]*storage.DiskStorage{},
		eps:     map[raft.NodeID]*transport.MemTransport{},
	}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, raft.NodeID(fmt.Sprintf("s%d", i)))
	}
	t.Cleanup(c.shutdown)
	for _, id := range c.ids {
		c.start(id)
	}
	return c
}

func (c *kvCluster) start(id raft.NodeID) {
	c.t.Helper()
	ep, err := c.rnet.AddNode(id)
	if err != nil {
		c.t.Fatal(err)
	}
	st, err := storage.Open(filepath.Join(c.base, string(id)), storage.Options{SegmentSize: 8 << 10})
	if err != nil {
		c.t.Fatalf("open storage %s: %v", id, err)
	}
	srv, err := kv.NewServer(kv.Config{
		Raft: raft.Config{
			ID: id, Peers: c.ids, Transport: ep, Storage: st,
			ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
			HeartbeatInterval: 30 * time.Millisecond,
		},
		SnapshotThreshold:       c.threshold,
		LeadershipCheckInterval: c.check,
	})
	if err != nil {
		c.t.Fatalf("NewServer %s: %v", id, err)
	}
	if err := ep.Serve(srv.Raft()); err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.servers[id], c.stores[id], c.eps[id] = srv, st, ep
	c.mu.Unlock()
	c.cnet.set(id, srv)
}

// crash stops a server and closes its storage. Its directory survives, so
// start(id) recovers it from disk.
func (c *kvCluster) crash(id raft.NodeID) {
	c.mu.Lock()
	srv, st, ep := c.servers[id], c.stores[id], c.eps[id]
	delete(c.servers, id)
	delete(c.stores, id)
	delete(c.eps, id)
	c.mu.Unlock()
	c.cnet.set(id, nil)
	srv.Stop()
	_ = ep.Close()
	_ = st.Close()
}

func (c *kvCluster) server(id raft.NodeID) *kv.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[id]
}

func (c *kvCluster) shutdown() {
	c.mu.Lock()
	ids := make([]raft.NodeID, 0, len(c.servers))
	for id := range c.servers {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.crash(id)
	}
	_ = c.rnet.Close()
}

// leader waits for a leader among `among` and returns the one with the
// highest term.
func (c *kvCluster) leader(among []raft.NodeID) raft.NodeID {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var best raft.NodeID
		var bestTerm uint64
		for _, id := range among {
			if s := c.server(id); s != nil {
				if term, ok := s.Raft().State(); ok && term >= bestTerm {
					best, bestTerm = id, term
				}
			}
		}
		if best != "" {
			return best
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("no leader among %v", among)
	return ""
}

func (c *kvCluster) client(servers []raft.NodeID) *kv.Client {
	return kv.NewClient(servers, c.cnet, kv.ClientOptions{AttemptTimeout: 500 * time.Millisecond})
}

// converge waits until every live replica has key = want (or absent).
func (c *kvCluster) converge(key, want string, present bool) {
	c.t.Helper()
	eventually(c.t, 5*time.Second, fmt.Sprintf("all replicas have %s=%q", key, want), func() bool {
		for _, id := range c.ids {
			if s := c.server(id); s != nil {
				if v, ok := s.DebugLookup(key); ok != present || v != want {
					return false
				}
			}
		}
		return true
	})
}

func without(ids []raft.NodeID, drop ...raft.NodeID) []raft.NodeID {
	return slices.DeleteFunc(slices.Clone(ids), func(id raft.NodeID) bool { return slices.Contains(drop, id) })
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", d, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestBasicOperations(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d-nodes", size), func(t *testing.T) {
			c := newKVCluster(t, size, uint64(700+size), 0)
			cl := c.client(c.ids)
			ctx := ctxT(t, 20*time.Second)

			if _, ok, err := cl.Get(ctx, "missing"); err != nil || ok {
				t.Fatalf("Get missing: found=%v err=%v", ok, err)
			}
			must(t, cl.Put(ctx, "a", "1"))
			must(t, cl.Append(ctx, "a", "2"))
			must(t, cl.Append(ctx, "new", "x")) // Append creates
			if v, ok, err := cl.Get(ctx, "a"); err != nil || !ok || v != "12" {
				t.Fatalf("Get a = %q, %v, %v; want 12", v, ok, err)
			}
			must(t, cl.Put(ctx, "a", "overwritten"))
			if found, err := cl.Delete(ctx, "new"); err != nil || !found {
				t.Fatalf("Delete existing: %v, %v", found, err)
			}
			if found, err := cl.Delete(ctx, "new"); err != nil || found {
				t.Fatalf("Delete absent: %v, %v", found, err)
			}
			if _, ok, _ := cl.Get(ctx, "new"); ok {
				t.Fatal("deleted key still present")
			}
			must(t, cl.Put(ctx, "", "empty key")) // empty keys and values are legal
			if v, ok, _ := cl.Get(ctx, ""); !ok || v != "empty key" {
				t.Fatalf("empty key: %q %v", v, ok)
			}
			c.converge("a", "overwritten", true)
			c.converge("new", "", false)
		})
	}
}

// The client first contacts a follower and is redirected via LeaderHint.
// Then the leader is killed in the middle of a stream of appends. The
// client fails over on its own, and every append lands exactly once, in
// order.
func TestLeaderRedirectAndFailover(t *testing.T) {
	c := newKVCluster(t, 3, 711, 0)
	leader := c.leader(c.ids)
	followers := without(c.ids, leader)
	follower := followers[0]
	// Leader last: round-robin would try the other follower next, so only
	// a client that follows the hint goes straight to the leader.
	order := []raft.NodeID{follower, followers[1], leader}
	// A follower can only redirect once it has heard from the leader.
	eventually(t, 5*time.Second, "follower learns the leader", func() bool {
		return c.server(follower).Raft().Status().Leader == leader
	})
	cl := c.client(order) // starts at a follower
	ctx := ctxT(t, 30*time.Second)

	must(t, cl.Put(ctx, "wl", ""))
	calls := c.cnet.callLog()
	if len(calls) < 2 || calls[0] != follower || calls[1] != leader {
		t.Fatalf("calls = %v; want follower %s first, then leader %s via hint", calls, follower, leader)
	}

	var want strings.Builder
	for i := range 40 {
		if i == 15 {
			c.crash(leader) // mid-workload
		}
		v := fmt.Sprintf("w%d,", i)
		must(t, cl.Append(ctx, "wl", v))
		want.WriteString(v)
	}
	if got, _, err := cl.Get(ctx, "wl"); err != nil || got != want.String() {
		t.Fatalf("after failover wl = %q, %v\nwant %q", got, err, want.String())
	}
	if nl := c.leader(c.ids); nl == leader {
		t.Fatal("crashed node still leads")
	}
}

// Replies are dropped after the server executed the command, so the client
// retries Append("k", "x") with the same (ClientID, SeqNum). Each retry is
// a new log entry, but the state machine applies "x" exactly once.
func TestRetriedAppendAppliedExactlyOnce(t *testing.T) {
	c := newKVCluster(t, 3, 712, 0)
	cl := c.client(c.ids)
	ctx := ctxT(t, 20*time.Second)
	must(t, cl.Put(ctx, "k", ""))

	c.cnet.mu.Lock()
	c.cnet.dropReplies = 3
	c.cnet.mu.Unlock()
	before := c.server(c.leader(c.ids)).Stats().Deduplicated
	must(t, cl.Append(ctx, "k", "x"))

	if v, _, err := cl.Get(ctx, "k"); err != nil || v != "x" {
		t.Fatalf("k = %q, %v; want exactly one x", v, err)
	}
	c.converge("k", "x", true)
	if d := c.server(c.leader(c.ids)).Stats().Deduplicated - before; d < 3 {
		t.Fatalf("leader deduplicated %d retries, want >= 3 (the retries never reached the log?)", d)
	}
}

// The deduplication table is part of the replicated state. It survives
// snapshots, crash/restart from disk, and InstallSnapshot to a follower
// that fell behind. A request replayed after all of that is still
// recognized as a duplicate.
func TestDedupSurvivesSnapshotRestartAndInstall(t *testing.T) {
	c := newKVCluster(t, 3, 713, 5)
	ctx := ctxT(t, 60*time.Second)
	writer := c.client(c.ids)

	// A write from "client 4242", sent directly so we can replay it later.
	dup := kv.Command{Op: kv.OpAppend, Key: "once", Value: "a", ClientID: 4242, SeqNum: 1}
	leader := c.leader(c.ids)
	if r := c.server(leader).Do(ctx, dup); r.Err != kv.OK {
		t.Fatalf("original write: %+v", r)
	}

	for i := range 30 {
		must(t, writer.Put(ctx, fmt.Sprintf("fill-%d", i), "v"))
	}
	for _, id := range c.ids {
		if c.server(id).Stats().Snapshots == 0 {
			t.Fatalf("%s took no snapshot past threshold 5", id)
		}
	}

	// Cut a follower off while the others compact further and crash.
	lagger := without(c.ids, c.leader(c.ids))[0]
	c.rnet.Isolate(lagger)
	for i := range 30 {
		must(t, writer.Put(ctx, fmt.Sprintf("more-%d", i), "v"))
	}
	for _, id := range without(c.ids, lagger) {
		c.crash(id)
		c.start(id) // recovers snapshot + WAL, including the session table
		c.leader(without(c.ids, lagger))
	}
	must(t, writer.Put(ctx, "after-restarts", "v"))

	c.rnet.Reconnect(lagger)
	must(t, writer.Put(ctx, "after-reconnect", "v"))
	eventually(t, 10*time.Second, "lagger catches up via InstallSnapshot", func() bool {
		_, ok := c.server(lagger).DebugLookup("after-reconnect")
		return ok && c.server(lagger).Stats().Installs > 0
	})
	if seq, ok := c.server(lagger).DebugSession(4242); !ok || seq != 1 {
		t.Fatalf("lagger's session for 4242 after InstallSnapshot: seq=%d ok=%v", seq, ok)
	}

	// Replay the original request. It must be answered, not re-executed.
	leader = c.leader(c.ids)
	before := c.server(leader).Stats().Deduplicated
	if r := c.server(leader).Do(ctx, dup); r.Err != kv.OK {
		t.Fatalf("replayed duplicate: %+v", r)
	}
	if c.server(leader).Stats().Deduplicated == before {
		t.Fatal("replay was not recognized as a duplicate")
	}
	c.converge("once", "a", true)
}

// A leader cut off from its peers still believes it leads, and a client
// can still reach it. It must not answer a Get from its stale local state.
// The Get is a log entry it can never commit.
func TestStaleLeaderCannotServeStaleRead(t *testing.T) {
	c := newKVCluster(t, 3, 714, 0)
	ctx := ctxT(t, 30*time.Second)
	cl := c.client(c.ids)
	must(t, cl.Put(ctx, "k", "v1"))
	old := c.leader(c.ids)

	c.rnet.Isolate(old)
	rest := without(c.ids, old)
	must(t, c.client(rest).Put(ctx, "k", "v2"))
	if _, stillLeader := c.server(old).Raft().State(); !stillLeader {
		t.Skip("old leader stepped down before the read (timing); scenario not exercised")
	}
	if v, _ := c.server(old).DebugLookup("k"); v != "v1" {
		t.Fatalf("setup: old leader's local state is %q, want stale v1", v)
	}

	rctx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	r := c.server(old).Do(rctx, kv.Command{Op: kv.OpGet, Key: "k", ClientID: 99, SeqNum: 1})
	cancel()
	if r.Err == kv.OK {
		t.Fatalf("partitioned old leader served a read: %+v (stale value v1 would violate linearizability)", r)
	}

	c.rnet.Reconnect(old)
	if v, _, err := cl.Get(ctx, "k"); err != nil || v != "v2" {
		t.Fatalf("after heal Get = %q, %v; want v2", v, err)
	}
}

// A request proposed by a leader that then loses its slot to another
// entry must fail with ErrWrongLeader. It must never return the result of
// the command that actually committed there.
func TestWaiterNeverReceivesAnotherCommandsResult(t *testing.T) {
	c := newKVCluster(t, 3, 715, 0)
	ctx := ctxT(t, 30*time.Second)
	must(t, c.client(c.ids).Put(ctx, "k", "base"))
	old := c.leader(c.ids)
	c.rnet.Isolate(old)

	type result struct{ r kv.Reply }
	got := make(chan result, 1)
	go func() {
		got <- result{c.server(old).Do(ctx, kv.Command{Op: kv.OpPut, Key: "k", Value: "LOST", ClientID: 777, SeqNum: 1})}
	}()
	time.Sleep(100 * time.Millisecond) // the doomed entry is in old's log

	rest := without(c.ids, old)
	other := c.client(rest)
	for i := range 5 { // fill the slot (and more) on the majority
		must(t, other.Put(ctx, "k", fmt.Sprintf("v%d", i)))
	}
	c.rnet.Reconnect(old)

	select {
	case res := <-got:
		if res.r.Err != kv.ErrWrongLeader {
			t.Fatalf("doomed request returned %+v, want ErrWrongLeader", res.r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("doomed request hung after its leader was deposed")
	}
	c.converge("k", "v4", true)
}

// Same scenario with the leadership watcher effectively disabled, so only
// the apply path can resolve the doomed requests. The new leader's no-op
// takes the first slot (never delivered to the state machine) and other
// clients' commands take the rest. Every doomed request must still fail
// with ErrWrongLeader, and none may receive the result that committed in
// its slot.
func TestDoomedRequestsResolvedByApplyPath(t *testing.T) {
	c := newKVClusterWith(t, 3, 718, 0, time.Hour)
	ctx := ctxT(t, 30*time.Second)
	must(t, c.client(c.ids).Put(ctx, "k", "base"))
	old := c.leader(c.ids)
	c.rnet.Isolate(old)

	const doomed = 3
	got := make(chan kv.Reply, doomed)
	for i := range doomed {
		go func() {
			got <- c.server(old).Do(ctx, kv.Command{Op: kv.OpGet, Key: "k", ClientID: 800 + uint64(i), SeqNum: 1})
		}()
		time.Sleep(30 * time.Millisecond) // distinct, ordered slots
	}
	rest := without(c.ids, old)
	other := c.client(rest)
	for i := range 6 {
		must(t, other.Put(ctx, "k", fmt.Sprintf("v%d", i)))
	}
	c.rnet.Reconnect(old)
	for range doomed {
		select {
		case r := <-got:
			if r.Err != kv.ErrWrongLeader {
				t.Fatalf("doomed request returned %+v, want ErrWrongLeader", r)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("doomed request hung: apply path did not resolve it")
		}
	}
}

// Several clients issue mixed operations concurrently over a lossy client
// network and a lossy Raft network. Each client also appends to its own
// key, so its exactly-once, in-order history can be checked exactly.
// Shutdown leaves no goroutines behind.
func TestConcurrentClients(t *testing.T) {
	baseline := runtime.NumGoroutine()
	func() {
		c := newKVCluster(t, 5, 716, 20)
		defer c.shutdown()
		must(t, c.rnet.SetDefaultLinkConfig(transport.LinkConfig{
			DropRequestProb: 0.05, DropReplyProb: 0.05, MaxLatency: 5 * time.Millisecond,
		}))
		c.cnet.mu.Lock()
		c.cnet.dropProb = 0.1
		c.cnet.mu.Unlock()
		ctx := ctxT(t, 90*time.Second)

		const clients, ops = 6, 25
		var wg sync.WaitGroup
		for ci := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cl := c.client(c.ids)
				r := rand.New(rand.NewPCG(uint64(ci), 7))
				own := fmt.Sprintf("own-%d", ci)
				for j := range ops {
					shared := fmt.Sprintf("shared-%d", r.IntN(4))
					var err error
					switch r.IntN(5) {
					case 0:
						err = cl.Put(ctx, shared, fmt.Sprintf("c%d-%d", ci, j))
					case 1:
						err = cl.Append(ctx, shared, "+")
					case 2:
						_, _, err = cl.Get(ctx, shared)
					case 3:
						_, err = cl.Delete(ctx, shared)
					}
					if err == nil {
						err = cl.Append(ctx, own, fmt.Sprintf("%d,", j))
					}
					if err != nil {
						t.Errorf("client %d op %d: %v", ci, j, err)
						return
					}
				}
			}()
		}
		wg.Wait()

		check := c.client(c.ids)
		for ci := range clients {
			var want strings.Builder
			for j := range ops {
				fmt.Fprintf(&want, "%d,", j)
			}
			if got, _, err := check.Get(ctx, fmt.Sprintf("own-%d", ci)); err != nil || got != want.String() {
				t.Errorf("own-%d = %q, %v\nwant %q", ci, got, err, want.String())
			}
		}
		c.cnet.mu.Lock()
		t.Logf("%d client replies dropped and retried", c.cnet.dropped)
		c.cnet.mu.Unlock()
	}()
	expectNoGoroutineLeak(t, baseline)
}

// Stop releases every request still waiting for a commit that will never
// come.
func TestStopUnblocksWaitingRequests(t *testing.T) {
	c := newKVCluster(t, 3, 717, 0)
	ctx := ctxT(t, 30*time.Second)
	must(t, c.client(c.ids).Put(ctx, "k", "v"))
	old := c.leader(c.ids)
	c.rnet.Isolate(old) // its proposals can never commit

	done := make(chan kv.Reply, 3)
	for i := range 3 {
		go func() {
			done <- c.server(old).Do(context.Background(), kv.Command{Op: kv.OpPut, Key: "k", Value: "x", ClientID: 500 + uint64(i), SeqNum: 1})
		}()
	}
	time.Sleep(100 * time.Millisecond)
	stopped := c.server(old)
	c.crash(old)
	for range 3 {
		select {
		case r := <-done:
			if r.Err != kv.ErrShutdown {
				t.Fatalf("waiting request returned %+v, want ErrShutdown", r)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Stop left a request waiting")
		}
	}
	// New requests to a stopped server fail immediately.
	if r := stopped.Do(ctx, kv.Command{Op: kv.OpGet, Key: "k", ClientID: 600, SeqNum: 1}); r.Err != kv.ErrShutdown {
		t.Fatalf("Do on stopped server: %+v, want ErrShutdown", r)
	}
}

func expectNoGoroutineLeak(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			buf := make([]byte, 64<<10)
			n := runtime.Stack(buf, true)
			t.Fatalf("goroutine leak: %d alive, baseline %d\n%s", runtime.NumGoroutine(), baseline, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}
