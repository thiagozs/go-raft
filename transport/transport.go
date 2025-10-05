package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// AppendEntriesRequest represents the arguments to the AppendEntries RPC.
type AppendEntriesRequest struct {
	Term         uint64        `json:"term"`
	LeaderID     string        `json:"leader_id"`
	PrevLogIndex uint64        `json:"prev_log_index"`
	PrevLogTerm  uint64        `json:"prev_log_term"`
	Entries      []LogEntry    `json:"entries"`
	LeaderCommit uint64        `json:"leader_commit"`
	Snapshot     *SnapshotData `json:"snapshot,omitempty"`
}

// AppendEntriesResponse captures the outcome of processing AppendEntries.
type AppendEntriesResponse struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	LastLogIndex  uint64 `json:"last_log_index"`
	ConflictIndex uint64 `json:"conflict_index"`
	ConflictTerm  uint64 `json:"conflict_term"`
}

// RequestVoteRequest represents the arguments to the RequestVote RPC.
type RequestVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// RequestVoteResponse is produced by the RequestVote RPC.
type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// InstallSnapshotRequest is used to transfer a snapshot to lagging peers.
type InstallSnapshotRequest struct {
	Term              uint64 `json:"term"`
	LeaderID          string `json:"leader_id"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// InstallSnapshotResponse acknowledges the snapshot installation.
type InstallSnapshotResponse struct {
	Term uint64 `json:"term"`
}

// LogEntry mimics a log entry for transport purposes. It mirrors the node
// package representation while avoiding direct import cycles.
type LogEntry struct {
	Term    uint64 `json:"term"`
	Index   uint64 `json:"index"`
	Command []byte `json:"command"`
}

// SnapshotData is included in AppendEntries when the leader streams a snapshot
// using the same RPC to reduce round trips.
type SnapshotData struct {
	LastIndex uint64 `json:"last_index"`
	LastTerm  uint64 `json:"last_term"`
	Data      []byte `json:"data"`
}

// Handler represents the server-side implementation of Raft RPCs.
type Handler interface {
	HandleAppendEntries(ctx context.Context, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
	HandleRequestVote(ctx context.Context, req *RequestVoteRequest) (*RequestVoteResponse, error)
	HandleInstallSnapshot(ctx context.Context, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error)
}

// Transport defines how nodes communicate with one another.
type Transport interface {
	ID() string
	SetHandler(handler Handler)
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	SendAppendEntries(ctx context.Context, target string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
	SendRequestVote(ctx context.Context, target string, req *RequestVoteRequest) (*RequestVoteResponse, error)
	SendInstallSnapshot(ctx context.Context, target string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error)
}

// HTTPConfig describes the configuration for the HTTP transport.
type HTTPConfig struct {
	ID            string
	ListenAddress string
	ClientTimeout time.Duration
	DialTimeout   time.Duration
	Peers         map[string]string
}

// HTTPTransport implements Transport over HTTP/JSON.
type HTTPTransport struct {
	cfg     HTTPConfig
	client  *http.Client
	server  *http.Server
	mu      sync.RWMutex
	handler Handler
	mux     *http.ServeMux
}

// NewHTTPTransport builds a HTTPTransport with sensible defaults.
func NewHTTPTransport(cfg HTTPConfig) *HTTPTransport {
	if cfg.ClientTimeout == 0 {
		cfg.ClientTimeout = 3 * time.Second
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 3 * time.Second
	}
	if cfg.Peers == nil {
		cfg.Peers = make(map[string]string)
	}
	return &HTTPTransport{
		cfg: cfg,
		client: &http.Client{
			Timeout: cfg.ClientTimeout,
		},
		mux: http.NewServeMux(),
	}
}

// ID returns the node identifier associated with the transport.
func (t *HTTPTransport) ID() string { return t.cfg.ID }

// SetHandler wires the transport to a node's RPC handler.
func (t *HTTPTransport) SetHandler(handler Handler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handler = handler
}

// Mux exposes the HTTP mux allowing callers to register additional handlers
// such as client-facing APIs on the same listener as the Raft RPC endpoints.
func (t *HTTPTransport) Mux() *http.ServeMux {
	return t.mux
}

// SetPeer updates the address known for a peer.
func (t *HTTPTransport) SetPeer(id, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cfg.Peers[id] = addr
}

// Start begins serving HTTP endpoints for Raft RPCs.
func (t *HTTPTransport) Start(ctx context.Context) error {
	t.mu.RLock()
	h := t.handler
	t.mu.RUnlock()

	if h == nil {
		return errors.New("transport: handler not set")
	}
	if t.server != nil {
		return errors.New("transport: already started")
	}

	t.mux.HandleFunc("/raft/append", t.wrap(ctx, func(ctx context.Context, body []byte) (any, error) {
		var req AppendEntriesRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		return h.HandleAppendEntries(ctx, &req)
	}))
	t.mux.HandleFunc("/raft/vote", t.wrap(ctx, func(ctx context.Context, body []byte) (any, error) {
		var req RequestVoteRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		return h.HandleRequestVote(ctx, &req)
	}))
	t.mux.HandleFunc("/raft/snapshot", t.wrap(ctx, func(ctx context.Context, body []byte) (any, error) {
		var req InstallSnapshotRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, err
		}
		return h.HandleInstallSnapshot(ctx, &req)
	}))

	t.server = &http.Server{
		Addr:    t.cfg.ListenAddress,
		Handler: t.mux,
	}

	go func() {
		<-ctx.Done()
		ctxShutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = t.server.Shutdown(ctxShutdown)
	}()

	listenerErr := make(chan error, 1)
	go func() {
		listenerErr <- t.server.ListenAndServe()
	}()

	select {
	case err := <-listenerErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-time.After(10 * time.Millisecond):
	}

	return nil
}

// Stop terminates the HTTP server.
func (t *HTTPTransport) Stop(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.server == nil {
		return nil
	}
	return t.server.Shutdown(ctx)
}

func (t *HTTPTransport) wrap(rootCtx context.Context, fn func(context.Context, []byte) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithCancel(rootCtx)
		defer cancel()
		resp, err := fn(ctx, body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(resp); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}
}

func (t *HTTPTransport) peerAddress(target string) (string, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	addr, ok := t.cfg.Peers[target]
	if !ok {
		return "", fmt.Errorf("transport: unknown peer %s", target)
	}
	return addr, nil
}

func (t *HTTPTransport) send(ctx context.Context, target string, path string, req any, out any) error {
	addr, err := t.peerAddress(target)
	if err != nil {
		return err
	}

	data, err := json.Marshal(req)
	if err != nil {
		return err
	}

	endpoint := fmt.Sprintf("http://%s%s", addr, path)

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}

	request.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(request)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("transport: %s returned %s", endpoint, bytes.TrimSpace(body))
	}

	return json.NewDecoder(resp.Body).Decode(out)
}

// SendAppendEntries implements Transport.
func (t *HTTPTransport) SendAppendEntries(ctx context.Context, target string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	var resp AppendEntriesResponse
	if err := t.send(ctx, target, "/raft/append", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// SendRequestVote implements Transport.
func (t *HTTPTransport) SendRequestVote(ctx context.Context, target string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	var resp RequestVoteResponse
	if err := t.send(ctx, target, "/raft/vote", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// SendInstallSnapshot implements Transport.
func (t *HTTPTransport) SendInstallSnapshot(ctx context.Context, target string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	var resp InstallSnapshotResponse
	if err := t.send(ctx, target, "/raft/snapshot", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// MemoryTransport implements Transport for unit tests. Multiple transports are
// connected within a MemoryNetwork instance.
type MemoryTransport struct {
	id      string
	network *MemoryNetwork
	handler Handler
}

// NewMemoryTransport registers a new in-memory endpoint.
func NewMemoryTransport(id string, network *MemoryNetwork) *MemoryTransport {
	return &MemoryTransport{id: id, network: network}
}

// ID returns the logical endpoint identifier.
func (m *MemoryTransport) ID() string { return m.id }

// SetHandler wires the handler.
func (m *MemoryTransport) SetHandler(handler Handler) { m.handler = handler }

// Start registers the endpoint inside the network.
func (m *MemoryTransport) Start(ctx context.Context) error {
	return m.network.Register(m)
}

// Stop deregisters the endpoint.
func (m *MemoryTransport) Stop(ctx context.Context) error {
	m.network.Unregister(m.id)
	return nil
}

// SendAppendEntries dispatches AppendEntries to another endpoint.
func (m *MemoryTransport) SendAppendEntries(ctx context.Context, target string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	resp, err := m.network.dispatch(target, req, func(handler Handler) (any, error) {
		return handler.HandleAppendEntries(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return resp.(*AppendEntriesResponse), nil
}

// SendRequestVote dispatches RequestVote to another endpoint.
func (m *MemoryTransport) SendRequestVote(ctx context.Context, target string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	resp, err := m.network.dispatch(target, req, func(handler Handler) (any, error) {
		return handler.HandleRequestVote(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return resp.(*RequestVoteResponse), nil
}

// SendInstallSnapshot dispatches InstallSnapshot RPCs.
func (m *MemoryTransport) SendInstallSnapshot(ctx context.Context, target string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	resp, err := m.network.dispatch(target, req, func(handler Handler) (any, error) {
		return handler.HandleInstallSnapshot(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return resp.(*InstallSnapshotResponse), nil
}

// MemoryNetwork keeps track of registered in-memory transports.
type MemoryNetwork struct {
	mu         sync.RWMutex
	endpoints  map[string]*MemoryTransport
	middleware func(target string, req any) error
}

// NewMemoryNetwork instantiates an empty in-memory network fabric.
func NewMemoryNetwork() *MemoryNetwork {
	return &MemoryNetwork{endpoints: make(map[string]*MemoryTransport)}
}

// Register adds a transport to the network.
func (n *MemoryNetwork) Register(t *MemoryTransport) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if _, exists := n.endpoints[t.id]; exists {
		return fmt.Errorf("transport: duplicate endpoint %s", t.id)
	}
	n.endpoints[t.id] = t
	return nil
}

// Unregister removes a transport from the network.
func (n *MemoryNetwork) Unregister(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.endpoints, id)
}

// Handler returns the registered handler for the provided endpoint ID.
func (n *MemoryNetwork) Handler(id string) (Handler, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	endpoint, ok := n.endpoints[id]
	if !ok || endpoint.handler == nil {
		return nil, fmt.Errorf("transport: endpoint %s not available", id)
	}
	return endpoint.handler, nil
}

// SetMiddleware installs an interceptor invoked before dispatching messages.
func (n *MemoryNetwork) SetMiddleware(fn func(target string, req any) error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.middleware = fn
}

// dispatch helper to support middleware in future extensions.
func (n *MemoryNetwork) dispatch(target string, req any, fn func(Handler) (any, error)) (any, error) {
	n.mu.RLock()
	middleware := n.middleware
	n.mu.RUnlock()

	if middleware != nil {
		if err := middleware(target, req); err != nil {
			return nil, err
		}
	}

	handler, err := n.Handler(target)
	if err != nil {
		return nil, err
	}
	return fn(handler)
}

// Ensure interface compliance.
var _ Transport = (*HTTPTransport)(nil)
var _ Transport = (*MemoryTransport)(nil)
