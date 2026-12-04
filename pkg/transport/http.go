package transport

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/shivansh023023/Distributed-Key-Value-Store-with-Chaos-Testing/pkg/raft"
)

const (
	// rpcPathPrefix is versioned so the wire format can evolve while old and
	// new nodes coexist during a rolling upgrade.
	rpcPathPrefix = "/raft/v1/"

	// headerTimeout carries the caller's remaining time budget as a Go
	// duration string ("142.5ms"). A relative budget is sent instead of an
	// absolute deadline because the clocks of different nodes are not
	// synchronized. gRPC does the same with its grpc-timeout header.
	headerTimeout = "X-Raft-Timeout"

	contentTypeGob = "application/x-gob"

	// DefaultMaxMessageBytes bounds a single request or reply body.
	DefaultMaxMessageBytes = 64 << 20
)

// HTTPConfig configures an HTTPTransport.
type HTTPConfig struct {
	// ID is this node's identity. Required.
	ID raft.NodeID
	// ListenAddr is the TCP address to listen on, e.g. ":7001" or
	// "127.0.0.1:0" (ephemeral port; see Addr).
	ListenAddr string
	// Peers maps peer IDs to "host:port". More can be added with SetPeer.
	Peers map[raft.NodeID]string
	// MaxMessageBytes bounds request and reply bodies. 0 means
	// DefaultMaxMessageBytes.
	MaxMessageBytes int64
	// Client sends outbound RPCs. nil means a client tuned for many
	// concurrent RPCs to a small set of peers. Do not set Client.Timeout;
	// per-RPC deadlines come from the caller's context.
	Client *http.Client
}

// HTTPTransport implements Transport over HTTP/1.1 with gob-encoded bodies
// and keep-alive connections. Each RPC type is a POST to
// /raft/v1/{request-vote,append-entries,install-snapshot}.
//
// Status codes: 200 carries a gob reply; 400 means the request could not be
// decoded; 503 means the handler returned an error. Every non-200 status is
// reported to the caller as ErrUnreachable.
type HTTPTransport struct {
	id       raft.NodeID
	ln       net.Listener
	client   *http.Client
	maxBytes int64

	peersMu sync.RWMutex
	peers   map[raft.NodeID]string

	// outbound is canceled as soon as shutdown begins. Every outbound
	// request's context is tied to it, so pending calls fail fast with
	// ErrClosed.
	outbound     context.Context
	stopOutbound context.CancelFunc
	// inbound is the base context of every inbound handler. It is canceled
	// only once graceful shutdown has drained or given up, so in-flight
	// handlers get a chance to finish.
	inbound     context.Context
	stopInbound context.CancelFunc

	mu        sync.Mutex
	handler   RPCHandler
	srv       *http.Server
	serveDone chan struct{} // closed when srv.Serve returns
	closed    bool
}

var _ Transport = (*HTTPTransport)(nil)

// NewHTTPTransport binds the listener immediately, so Addr is valid at once
// and a port conflict is reported here. It does not accept RPCs until Serve.
func NewHTTPTransport(cfg HTTPConfig) (*HTTPTransport, error) {
	if cfg.ID == raft.None {
		return nil, errors.New("transport: empty NodeID")
	}
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen %q: %w", cfg.ListenAddr, err)
	}
	maxBytes := cfg.MaxMessageBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxMessageBytes
	}
	client := cfg.Client
	if client == nil {
		client = defaultHTTPClient()
	}
	peers := make(map[raft.NodeID]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		peers[id] = addr
	}
	t := &HTTPTransport{
		id:       cfg.ID,
		ln:       ln,
		client:   client,
		maxBytes: maxBytes,
		peers:    peers,
	}
	t.outbound, t.stopOutbound = context.WithCancel(context.Background())
	t.inbound, t.stopInbound = context.WithCancel(context.Background())
	return t, nil
}

// defaultHTTPClient is tuned for Raft traffic: a few peers, many concurrent
// RPCs to each. Go's default of 2 idle connections per host would make
// connections churn under pipelined AppendEntries.
func defaultHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: nil, // intra-cluster traffic must never go through a proxy
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
		},
	}
}

// LocalID implements Transport.
func (t *HTTPTransport) LocalID() raft.NodeID { return t.id }

// Addr returns the address the transport is listening on.
func (t *HTTPTransport) Addr() string { return t.ln.Addr().String() }

// SetPeer adds or updates the address of a peer.
func (t *HTTPTransport) SetPeer(id raft.NodeID, addr string) {
	t.peersMu.Lock()
	defer t.peersMu.Unlock()
	t.peers[id] = addr
}

func (t *HTTPTransport) peerAddr(id raft.NodeID) (string, bool) {
	t.peersMu.RLock()
	defer t.peersMu.RUnlock()
	addr, ok := t.peers[id]
	return addr, ok
}

// Serve implements Transport. It starts the HTTP server in the background
// and returns immediately.
func (t *HTTPTransport) Serve(h RPCHandler) error {
	if h == nil {
		return errors.New("transport: nil handler")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	if t.srv != nil {
		return ErrAlreadyServing
	}
	// Written before the server goroutine starts, then only read: the go
	// statement orders this write before every handler's read.
	t.handler = h

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+rpcPathPrefix+rpcRequestVote.path, httpHandler(t, rpcRequestVote))
	mux.HandleFunc("POST "+rpcPathPrefix+rpcAppendEntries.path, httpHandler(t, rpcAppendEntries))
	mux.HandleFunc("POST "+rpcPathPrefix+rpcInstallSnapshot.path, httpHandler(t, rpcInstallSnapshot))

	t.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second, // slowloris protection
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(net.Listener) context.Context { return t.inbound },
	}
	t.serveDone = make(chan struct{})
	srv, done := t.srv, t.serveDone
	go func() {
		defer close(done)
		_ = srv.Serve(t.ln) // returns http.ErrServerClosed after Shutdown/Close
	}()
	return nil
}

// Shutdown stops the transport gracefully. Outbound calls fail with
// ErrClosed immediately, and the listener stops accepting connections.
// In-flight inbound RPCs may finish until ctx is done. After that their
// contexts are canceled and connections are closed forcibly, and Shutdown
// returns ctx.Err(). Later calls return nil.
func (t *HTTPTransport) Shutdown(ctx context.Context) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	srv, done := t.srv, t.serveDone
	t.mu.Unlock()

	t.stopOutbound()
	var err error
	if srv == nil {
		err = t.ln.Close() // never served: only the listener to release
	} else {
		if err = srv.Shutdown(ctx); err != nil {
			t.stopInbound() // tell still-running handlers to give up
			_ = srv.Close()
		}
		<-done
	}
	t.stopInbound()
	t.client.CloseIdleConnections()
	return err
}

// Close implements Transport. It shuts down immediately without waiting
// for in-flight inbound RPCs, whose contexts are canceled. It is idempotent.
func (t *HTTPTransport) Close() error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := t.Shutdown(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// RequestVote implements Transport.
func (t *HTTPTransport) RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return httpCall(ctx, t, to, rpcRequestVote, args)
}

// AppendEntries implements Transport.
func (t *HTTPTransport) AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return httpCall(ctx, t, to, rpcAppendEntries, args)
}

// InstallSnapshot implements Transport.
func (t *HTTPTransport) InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return httpCall(ctx, t, to, rpcInstallSnapshot, args)
}

func httpCall[A, R any](ctx context.Context, t *HTTPTransport, to raft.NodeID, d rpc[A, R], args *A) (*R, error) {
	if args == nil {
		return nil, errNilArgs
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t.outbound.Err() != nil {
		return nil, ErrClosed
	}
	addr, ok := t.peerAddr(to)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownPeer, to)
	}

	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(args); err != nil {
		return nil, fmt.Errorf("transport: encode %s: %w", d.name, err)
	}

	// The request dies when either the caller gives up or we shut down.
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(t.outbound, cancel)
	defer stop()

	req, err := http.NewRequestWithContext(rctx, http.MethodPost, "http://"+addr+rpcPathPrefix+d.path, &body)
	if err != nil {
		return nil, fmt.Errorf("transport: build %s request: %w", d.name, err)
	}
	req.Header.Set("Content-Type", contentTypeGob)
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, context.DeadlineExceeded
		}
		req.Header.Set(headerTimeout, remaining.String())
	}

	resp, err := t.client.Do(req)
	if err != nil {
		return nil, t.callErr(ctx, d.name, to, err)
	}
	defer func() {
		// Drain a little before closing so the connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, unreachable(d.name, t.id, to, fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg))))
	}
	reply := new(R)
	if err := gob.NewDecoder(io.LimitReader(resp.Body, t.maxBytes)).Decode(reply); err != nil {
		return nil, t.callErr(ctx, d.name, to, fmt.Errorf("decode reply: %w", err))
	}
	return reply, nil
}

// callErr turns a failure into the error the caller should see. If we are
// shutting down, the result is ErrClosed. If the caller's context ended, it
// is that context's error, so errors.Is(err, context.DeadlineExceeded) works.
// Anything else is ErrUnreachable.
func (t *HTTPTransport) callErr(ctx context.Context, rpcName string, to raft.NodeID, err error) error {
	if t.outbound.Err() != nil {
		return ErrClosed
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return unreachable(rpcName, t.id, to, err.Error())
}

func httpHandler[A, R any](t *HTTPTransport, d rpc[A, R]) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// r.Context() is canceled if the client disconnects (e.g. its own
		// context expired). The timeout header also cancels it, earlier,
		// when the caller's remaining budget runs out.
		ctx := r.Context()
		if v := r.Header.Get(headerTimeout); v != "" {
			budget, err := time.ParseDuration(v)
			if err != nil || budget <= 0 {
				http.Error(w, "invalid "+headerTimeout+" header", http.StatusBadRequest)
				return
			}
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, budget)
			defer cancel()
		}

		args := new(A)
		if err := gob.NewDecoder(http.MaxBytesReader(w, r.Body, t.maxBytes)).Decode(args); err != nil {
			http.Error(w, "decode "+d.name+": "+err.Error(), http.StatusBadRequest)
			return
		}
		reply, err := d.invoke(t.handler, ctx, args)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if reply == nil {
			http.Error(w, "handler returned nil reply", http.StatusInternalServerError)
			return
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(reply); err != nil {
			http.Error(w, "encode reply: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", contentTypeGob)
		_, _ = w.Write(buf.Bytes())
	}
}
