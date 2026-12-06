package kv

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

// Caller delivers a Command to one server and returns its Reply. A non-nil
// error means the reply was not received. Like a Raft RPC, it says nothing
// about whether the server executed the command. Tests supply an in-memory
// Caller with fault injection. A network Caller comes with cmd/kvnode.
type Caller interface {
	Call(ctx context.Context, server raft.NodeID, cmd Command) (Reply, error)
}

// ClientOptions tunes a Client. Zero values mean defaults.
type ClientOptions struct {
	// AttemptTimeout bounds one attempt at one server. A minority-side
	// leader accepts a request it can never commit, so attempts must time
	// out for the client to move on. Default 1s.
	AttemptTimeout time.Duration
	// MinBackoff and MaxBackoff bound the pause after a full round of
	// failed attempts. Defaults are 10ms and 200ms.
	MinBackoff, MaxBackoff time.Duration
	// ClientID overrides the random ID. For tests only: two live clients
	// with the same ID would corrupt each other's deduplication.
	ClientID uint64
}

// ErrStale is returned if the cluster reports that this client's request is
// older than one it already executed. That indicates misuse of a
// ClientID.
var ErrStale = errors.New("kv: request is older than this client's latest executed write")

// Client is a linearizable KV client. It finds the leader, follows
// redirects, and retries until an operation commits or its context ends.
//
// Every attempt at one logical operation carries the same (ClientID,
// SeqNum), so a write whose reply was lost is never executed twice. A
// Client runs one operation at a time: the server keeps only each client's
// latest reply, which is exactly enough for that model. Use several Clients
// for concurrency.
type Client struct {
	servers []raft.NodeID
	caller  Caller
	opts    ClientOptions
	id      uint64

	mu     sync.Mutex // serializes operations
	seq    uint64
	leader int // index into servers of the presumed leader
}

// NewClient returns a client for the given servers.
func NewClient(servers []raft.NodeID, caller Caller, opts ClientOptions) *Client {
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = time.Second
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = 10 * time.Millisecond
	}
	if opts.MaxBackoff < opts.MinBackoff {
		opts.MaxBackoff = max(200*time.Millisecond, opts.MinBackoff)
	}
	id := opts.ClientID
	for id == 0 { // 0 means "no session" on the server
		var b [8]byte
		_, _ = rand.Read(b[:]) // never fails (Go 1.24+)
		id = binary.LittleEndian.Uint64(b[:])
	}
	return &Client{servers: append([]raft.NodeID(nil), servers...), caller: caller, opts: opts, id: id}
}

// ID returns the client's session ID.
func (c *Client) ID() uint64 { return c.id }

// Get returns the value of key and whether it exists.
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	r, err := c.do(ctx, OpGet, key, "")
	return r.Value, r.Found, err
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, OpPut, key, value)
	return err
}

// Append appends value to key's value (creating it if absent).
func (c *Client) Append(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, OpAppend, key, value)
	return err
}

// Delete removes key, reporting whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	r, err := c.do(ctx, OpDelete, key, "")
	return r.Found, err
}

func (c *Client) do(ctx context.Context, op Op, key, value string) (Reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	cmd := Command{Op: op, Key: key, Value: value, ClientID: c.id, SeqNum: c.seq}

	backoff := c.opts.MinBackoff
	failures := 0 // consecutive attempts without progress
	for {
		if err := ctx.Err(); err != nil {
			return Reply{}, err
		}
		actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
		r, err := c.caller.Call(actx, c.servers[c.leader], cmd)
		cancel()

		if err == nil {
			switch r.Err {
			case OK:
				return r, nil
			case ErrStaleRequest:
				return Reply{}, fmt.Errorf("%w (seq %d)", ErrStale, cmd.SeqNum)
			case ErrWrongLeader:
				// Follow a fresh hint directly, but only so often: two
				// confused servers could otherwise bounce us forever.
				if i := c.indexOf(r.LeaderHint); i >= 0 && i != c.leader && failures < len(c.servers) {
					c.leader = i
					failures++
					continue
				}
			}
		}
		// Transport error, timeout, shutdown, or no usable hint: try the
		// next server, and back off after a full fruitless round.
		c.leader = (c.leader + 1) % len(c.servers)
		failures++
		if failures%len(c.servers) == 0 {
			t := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				t.Stop()
				return Reply{}, ctx.Err()
			case <-t.C:
			}
			backoff = min(2*backoff, c.opts.MaxBackoff)
		}
	}
}

func (c *Client) indexOf(id string) int {
	for i, s := range c.servers {
		if string(s) == id && id != "" {
			return i
		}
	}
	return -1
}
