package transport

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// LinkConfig sets the faults applied to RPCs sent on one directed link
// (caller → callee). Probabilities are in [0, 1].
//
// Each RPC samples its own latency for every leg, uniformly from
// [MinLatency, MaxLatency]. Messages in flight at the same time therefore
// overtake each other: setting MaxLatency > MinLatency is how reordering is
// injected.
type LinkConfig struct {
	DropRequestProb float64 // request lost; handler never runs; caller gets ErrUnreachable
	DropReplyProb   float64 // handler runs, reply lost; caller gets ErrUnreachable
	DuplicateProb   float64 // request delivered a second time; the duplicate's reply is discarded
	MinLatency      time.Duration
	MaxLatency      time.Duration
}

// Validate reports whether c is well formed.
func (c LinkConfig) Validate() error {
	probs := []struct {
		name string
		p    float64
	}{
		{"DropRequestProb", c.DropRequestProb},
		{"DropReplyProb", c.DropReplyProb},
		{"DuplicateProb", c.DuplicateProb},
	}
	for _, x := range probs {
		if !(x.p >= 0 && x.p <= 1) { // also rejects NaN
			return fmt.Errorf("transport: %s = %v, want [0, 1]", x.name, x.p)
		}
	}
	if c.MinLatency < 0 || c.MaxLatency < c.MinLatency {
		return fmt.Errorf("transport: latency range [%v, %v] invalid", c.MinLatency, c.MaxLatency)
	}
	return nil
}

type link struct{ from, to raft.NodeID }

// Network is an in-memory, fault-injecting network connecting MemTransport
// endpoints in one process. It is the test double for real networking and
// the substrate of the chaos harness.
//
// Partitions are modeled at the RPC (connection) level, as with TCP: when
// a→b is blocked, RPCs that a initiates to b fail in both legs, while RPCs b
// initiates to a still succeed. Partition checks happen when each leg is
// delivered, not only at send time. Changing the partition while a message is
// in flight therefore affects it, just as a cable pulled mid-RPC would.
//
// Determinism: all random choices come from one RNG seeded at construction.
// Each RPC draws a fixed number of values in a single critical section, so
// the same seed and the same sequence of calls produce the same faults.
// Concurrent senders make the call order depend on the scheduler. A fully
// reproducible run must also serialize its sends; the chaos harness does.
type Network struct {
	mu          sync.Mutex
	rng         *rand.Rand
	endpoints   map[raft.NodeID]*MemTransport
	defaultLink LinkConfig
	links       map[link]LinkConfig
	blocked     map[link]struct{}
	isolated    map[raft.NodeID]struct{}
	group       map[raft.NodeID]int // partition group; absent means unpartitioned
	closed      bool

	closing chan struct{}  // closed by Close; aborts all pending deliveries
	wg      sync.WaitGroup // in-flight delivery goroutines
}

// NewNetwork returns an empty, fault-free network whose randomness is fully
// determined by seed.
func NewNetwork(seed uint64) *Network {
	return &Network{
		rng:       rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		endpoints: make(map[raft.NodeID]*MemTransport),
		links:     make(map[link]LinkConfig),
		blocked:   make(map[link]struct{}),
		isolated:  make(map[raft.NodeID]struct{}),
		group:     make(map[raft.NodeID]int),
		closing:   make(chan struct{}),
	}
}

// AddNode creates the endpoint for id. If id already has an endpoint that has
// been closed, it is replaced. This is how tests restart a crashed node. Any
// messages still in flight to id are delivered to the new endpoint, as
// packets addressed to a rebooted host would be.
func (n *Network) AddNode(id raft.NodeID) (*MemTransport, error) {
	if id == raft.None {
		return nil, errors.New("transport: empty NodeID")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrClosed
	}
	if old, ok := n.endpoints[id]; ok && old.ctx.Err() == nil {
		return nil, fmt.Errorf("transport: node %q is already active", id)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &MemTransport{id: id, net: n, ctx: ctx, cancel: cancel}
	n.endpoints[id] = t
	return t, nil
}

// SetDefaultLinkConfig sets the faults for every link without its own config.
func (n *Network) SetDefaultLinkConfig(c LinkConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.defaultLink = c
	return nil
}

// SetLinkConfig sets the faults for RPCs initiated from → to.
func (n *Network) SetLinkConfig(from, to raft.NodeID, c LinkConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.links[link{from, to}] = c
	return nil
}

// ClearLinkConfigs removes all per-link configs and resets the default to
// a fault-free link.
func (n *Network) ClearLinkConfigs() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.links = make(map[link]LinkConfig)
	n.defaultLink = LinkConfig{}
}

// BlockLink blocks RPCs initiated from → to. The reverse direction is not
// affected: this is an asymmetric partition.
func (n *Network) BlockLink(from, to raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[link{from, to}] = struct{}{}
}

// UnblockLink undoes BlockLink(from, to).
func (n *Network) UnblockLink(from, to raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, link{from, to})
}

// Isolate cuts id off from every other node in both directions.
func (n *Network) Isolate(id raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isolated[id] = struct{}{}
}

// Reconnect undoes Isolate(id).
func (n *Network) Reconnect(id raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.isolated, id)
}

// Partition splits the listed nodes into groups that cannot reach each
// other in either direction, replacing any previous Partition. Nodes in the
// same group can communicate. Nodes not listed in any group are unaffected.
//
//	net.Partition([]raft.NodeID{"1", "2"}, []raft.NodeID{"3", "4", "5"})
func (n *Network) Partition(groups ...[]raft.NodeID) error {
	g := make(map[raft.NodeID]int)
	for i, members := range groups {
		for _, id := range members {
			if _, dup := g[id]; dup {
				return fmt.Errorf("transport: node %q appears in more than one partition group", id)
			}
			g[id] = i + 1
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = g
	return nil
}

// Heal removes every partition: blocked links, isolations, and groups.
// Link fault configs (drops, latency, duplication) are kept.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = make(map[link]struct{})
	n.isolated = make(map[raft.NodeID]struct{})
	n.group = make(map[raft.NodeID]int)
}

// Close shuts down every endpoint, cancels the contexts of running handlers,
// aborts all in-flight deliveries, and waits for their goroutines to exit.
// Handlers must return once their context is canceled, or Close blocks.
func (n *Network) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		n.wg.Wait()
		return nil
	}
	n.closed = true
	close(n.closing)
	eps := make([]*MemTransport, 0, len(n.endpoints))
	for _, t := range n.endpoints {
		eps = append(eps, t)
	}
	n.mu.Unlock()

	for _, t := range eps {
		t.cancel()
	}
	n.wg.Wait()
	return nil
}

func (n *Network) isBlocked(from, to raft.NodeID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.blocked[link{from, to}]; ok {
		return true
	}
	if _, ok := n.isolated[from]; ok {
		return true
	}
	if _, ok := n.isolated[to]; ok {
		return true
	}
	gf, okf := n.group[from]
	gt, okt := n.group[to]
	return okf && okt && gf != gt
}

// receiver returns the live handler for id and the context to run it under.
func (n *Network) receiver(id raft.NodeID) (RPCHandler, context.Context, bool) {
	n.mu.Lock()
	t := n.endpoints[id]
	n.mu.Unlock()
	if t == nil {
		return nil, nil, false
	}
	t.mu.Lock()
	h := t.handler
	t.mu.Unlock()
	if h == nil || t.ctx.Err() != nil {
		return nil, nil, false
	}
	return h, t.ctx, true
}

// sleep waits for d, returning false if the network closes first.
func (n *Network) sleep(d time.Duration) bool {
	if d <= 0 {
		select {
		case <-n.closing:
			return false
		default:
			return true
		}
	}
	tm := time.NewTimer(d)
	defer tm.Stop()
	select {
	case <-tm.C:
		return true
	case <-n.closing:
		return false
	}
}

// plan is the complete set of random fault decisions for one RPC.
type plan struct {
	dropRequest    bool
	requestDelay   time.Duration
	duplicate      bool
	duplicateDelay time.Duration
	dropReply      bool
	replyDelay     time.Duration
}

// planLocked draws exactly six values from the RNG regardless of config, so
// that changing one link's settings does not shift the random stream seen by
// later RPCs. n.mu must be held.
func (n *Network) planLocked(from, to raft.NodeID) plan {
	c, ok := n.links[link{from, to}]
	if !ok {
		c = n.defaultLink
	}
	return plan{
		dropRequest:    n.rng.Float64() < c.DropRequestProb,
		requestDelay:   n.latencyLocked(c),
		duplicate:      n.rng.Float64() < c.DuplicateProb,
		duplicateDelay: n.latencyLocked(c),
		dropReply:      n.rng.Float64() < c.DropReplyProb,
		replyDelay:     n.latencyLocked(c),
	}
}

func (n *Network) latencyLocked(c LinkConfig) time.Duration {
	v := n.rng.Uint64()
	span := c.MaxLatency - c.MinLatency
	if span <= 0 {
		return c.MinLatency
	}
	return c.MinLatency + time.Duration(v%uint64(span+1))
}

// MemTransport is one node's endpoint on a Network. It implements Transport.
type MemTransport struct {
	id  raft.NodeID
	net *Network

	// ctx lives as long as the endpoint: it is the context inbound handlers
	// run under, and its cancellation marks the endpoint closed.
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	handler RPCHandler
}

var _ Transport = (*MemTransport)(nil)

// LocalID implements Transport.
func (t *MemTransport) LocalID() raft.NodeID { return t.id }

// Serve implements Transport.
func (t *MemTransport) Serve(h RPCHandler) error {
	if h == nil {
		return errors.New("transport: nil handler")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return ErrClosed
	}
	if t.handler != nil {
		return ErrAlreadyServing
	}
	t.handler = h
	return nil
}

// Close implements Transport. It simulates the node crashing: pending
// outbound calls return ErrClosed, inbound RPCs become unreachable, and
// running handlers see their context canceled. It is idempotent.
func (t *MemTransport) Close() error {
	t.cancel()
	return nil
}

// RequestVote implements Transport.
func (t *MemTransport) RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return memCall(ctx, t, to, rpcRequestVote, args)
}

// AppendEntries implements Transport.
func (t *MemTransport) AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return memCall(ctx, t, to, rpcAppendEntries, args)
}

// InstallSnapshot implements Transport.
func (t *MemTransport) InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return memCall(ctx, t, to, rpcInstallSnapshot, args)
}

// memCall sends one RPC. The round trip runs on its own goroutine, so the
// caller can return as soon as ctx is done. The message itself stays in
// flight and may still reach the handler later, as a real packet would.
// That goroutine is bounded: it ends after its sampled delays, or at once
// when the Network closes, and Network.Close waits for it.
func memCall[A, R any](ctx context.Context, t *MemTransport, to raft.NodeID, d rpc[A, R], args *A) (*R, error) {
	if args == nil {
		return nil, errNilArgs
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := t.net
	n.mu.Lock()
	if n.closed || t.ctx.Err() != nil {
		n.mu.Unlock()
		return nil, ErrClosed
	}
	if _, ok := n.endpoints[to]; !ok {
		n.mu.Unlock()
		return nil, fmt.Errorf("%w: %q", ErrUnknownPeer, to)
	}
	p := n.planLocked(t.id, to)
	// Add under n.mu while !closed: Close sets closed under the same lock
	// before Wait, so Add never races with Wait.
	n.wg.Add(1)
	if p.duplicate {
		n.wg.Add(1)
	}
	n.mu.Unlock()

	// Snapshot args now: once memCall returns, the caller may reuse them.
	sent := d.cloneA(args)

	type result struct {
		reply *R
		err   error
	}
	done := make(chan result, 1) // buffered: the sender never blocks if we've left
	go func() {
		defer n.wg.Done()
		r, err := memRoundTrip(n, t.id, to, d, sent, p)
		done <- result{r, err}
	}()
	if p.duplicate {
		go func() {
			defer n.wg.Done()
			_, _ = memDeliver(n, t.id, to, d, sent, p.duplicateDelay)
		}()
	}

	select {
	case res := <-done:
		return res.reply, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.ctx.Done():
		return nil, ErrClosed
	}
}

func memRoundTrip[A, R any](n *Network, from, to raft.NodeID, d rpc[A, R], sent *A, p plan) (*R, error) {
	if p.dropRequest {
		// The caller only learns of a loss by waiting, so waiting the
		// sampled delay before failing keeps the timing realistic.
		if !n.sleep(p.requestDelay) {
			return nil, ErrClosed
		}
		return nil, unreachable(d.name, from, to, "request dropped")
	}
	reply, err := memDeliver(n, from, to, d, sent, p.requestDelay)
	if err != nil {
		return nil, err
	}
	if !n.sleep(p.replyDelay) {
		return nil, ErrClosed
	}
	if p.dropReply || n.isBlocked(from, to) {
		return nil, unreachable(d.name, from, to, "reply dropped")
	}
	return reply, nil
}

// memDeliver carries one copy of the request to the handler and returns a
// copy of its reply.
func memDeliver[A, R any](n *Network, from, to raft.NodeID, d rpc[A, R], sent *A, delay time.Duration) (*R, error) {
	if !n.sleep(delay) {
		return nil, ErrClosed
	}
	if n.isBlocked(from, to) {
		return nil, unreachable(d.name, from, to, "link blocked")
	}
	h, hctx, ok := n.receiver(to)
	if !ok {
		return nil, unreachable(d.name, from, to, "peer down")
	}
	// Each delivery gets its own copy: a handler that mutates its args
	// must not affect a duplicate delivery or the sender.
	reply, err := d.invoke(h, hctx, d.cloneA(sent))
	if err != nil {
		return nil, unreachable(d.name, from, to, "handler error: "+err.Error())
	}
	if reply == nil {
		return nil, unreachable(d.name, from, to, "handler returned nil reply")
	}
	return d.cloneR(reply), nil
}

func unreachable(rpcName string, from, to raft.NodeID, why string) error {
	return fmt.Errorf("%w: %s %s->%s: %s", ErrUnreachable, rpcName, from, to, why)
}
