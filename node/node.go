package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	raftlog "github.com/thiagozs/go-raft/log"
	"github.com/thiagozs/go-raft/storage"
	"github.com/thiagozs/go-raft/transport"
)

// NodeState represents the role currently assumed by the node in the Raft
// cluster.
type NodeState int

const (
	// Follower is the default state. Nodes remain followers until they time out
	// waiting for heartbeats or discover that another candidate has a higher
	// term.
	Follower NodeState = iota
	// Candidate is entered when a follower starts an election.
	Candidate
	// Leader is the state reached after obtaining a majority of votes.
	Leader
)

// ErrNotLeader is returned to clients when the node receiving a mutating
// request is not the current cluster leader.
type ErrNotLeader struct {
	LeaderID string
}

func (e ErrNotLeader) Error() string {
	if e.LeaderID == "" {
		return "raft: no leader elected"
	}
	return fmt.Sprintf("raft: node is not leader (current leader %s)", e.LeaderID)
}

// Config captures the parameters required to bootstrap a Raft node.
type Config struct {
	ID                string
	Peers             map[string]string
	Transport         transport.Transport
	Backend           storage.Backend
	HeartbeatInterval time.Duration
	ElectionTimeout   time.Duration
	ElectionJitter    time.Duration
	SnapshotThreshold uint64
	Logger            Logger
}

// Option customises the node configuration.
type Option func(*Config)

// WithID sets the node identifier.
func WithID(id string) Option {
	return func(cfg *Config) { cfg.ID = id }
}

// WithPeers configures the peer addresses keyed by node ID.
func WithPeers(peers map[string]string) Option {
	return func(cfg *Config) { cfg.Peers = peers }
}

// WithTransport provides the transport implementation.
func WithTransport(t transport.Transport) Option {
	return func(cfg *Config) { cfg.Transport = t }
}

// WithBackend sets the storage backend used for replicated state and stable
// metadata.
func WithBackend(backend storage.Backend) Option {
	return func(cfg *Config) { cfg.Backend = backend }
}

// WithHeartbeatInterval customises the leader heartbeat interval.
func WithHeartbeatInterval(interval time.Duration) Option {
	return func(cfg *Config) { cfg.HeartbeatInterval = interval }
}

// WithElectionTimeout defines the base election timeout.
func WithElectionTimeout(timeout time.Duration) Option {
	return func(cfg *Config) { cfg.ElectionTimeout = timeout }
}

// WithElectionJitter sets the additional random duration added to the
// election timeout to avoid split votes.
func WithElectionJitter(jitter time.Duration) Option {
	return func(cfg *Config) { cfg.ElectionJitter = jitter }
}

// WithSnapshotThreshold determines after how many unapplied entries a
// snapshot is triggered.
func WithSnapshotThreshold(threshold uint64) Option {
	return func(cfg *Config) { cfg.SnapshotThreshold = threshold }
}

// WithLogger sets a custom logger.
func WithLogger(logger Logger) Option {
	return func(cfg *Config) { cfg.Logger = logger }
}

// Logger abstracts logging so that applications can plug in their preferred
// logging backend.
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Errorf(format string, args ...any)
}

type noopLogger struct{}

func (noopLogger) Debugf(string, ...any) {}
func (noopLogger) Infof(string, ...any)  {}
func (noopLogger) Errorf(string, ...any) {}

const (
	defaultHeartbeatInterval = 100 * time.Millisecond
	defaultElectionTimeout   = 400 * time.Millisecond
	defaultElectionJitter    = 200 * time.Millisecond
	defaultSnapshotThreshold = 1024
)

var (
	metricsOnce sync.Once
	metricState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "raftsync",
		Subsystem: "node",
		Name:      "state",
		Help:      "Current Raft FSM state (0=follower,1=candidate,2=leader).",
	}, []string{"node"})
	metricTerm = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "raftsync",
		Subsystem: "node",
		Name:      "term",
		Help:      "Current term of the node.",
	}, []string{"node"})
	metricCommit = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "raftsync",
		Subsystem: "node",
		Name:      "commit_index",
		Help:      "Highest committed log index.",
	}, []string{"node"})
	metricApplied = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "raftsync",
		Subsystem: "node",
		Name:      "applied_index",
		Help:      "Highest applied log index.",
	}, []string{"node"})
)

func ensureMetricsRegistered() {
	metricsOnce.Do(func() {
		prometheus.MustRegister(metricState, metricTerm, metricCommit, metricApplied)
	})
}

// Node implements the canonical Raft state machine.
type Node struct {
	cfg Config

	mu            sync.RWMutex
	state         NodeState
	term          uint64
	leader        string
	votedFor      string
	log           *raftlog.Log
	commitIndex   uint64
	lastApplied   uint64
	lastScheduled uint64
	nextIndex     map[string]uint64
	matchIndex    map[string]uint64
	pending       map[uint64]*future
	electionTimer *time.Timer
	heartbeat     *time.Ticker
	rng           *rand.Rand

	transport transport.Transport
	backend   storage.Backend

	ctx    context.Context
	cancel context.CancelFunc

	metrics struct {
		state   prometheus.Gauge
		term    prometheus.Gauge
		commit  prometheus.Gauge
		applied prometheus.Gauge
	}

	applyCh chan raftlog.Entry
	logger  Logger

	snapshot struct {
		lastIndex uint64
		lastTerm  uint64
		data      []byte
	}
}

type future struct {
	done chan error
}

// CommandType defines the supported operations replicated by the state
// machine.
type CommandType string

const (
	CommandSet        CommandType = "set"
	CommandDelete     CommandType = "delete"
	CommandAddPeer    CommandType = "add_peer"
	CommandRemovePeer CommandType = "remove_peer"
)

// Command encapsulates a state machine instruction replicated via the log.
type Command struct {
	Type    CommandType `json:"type"`
	Key     string      `json:"key,omitempty"`
	Value   []byte      `json:"value,omitempty"`
	PeerID  string      `json:"peer_id,omitempty"`
	Address string      `json:"address,omitempty"`
}

// MarshalCommand encodes a command into bytes for log replication.
func MarshalCommand(cmd Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// UnmarshalCommand decodes a command payload.
func UnmarshalCommand(data []byte) (Command, error) {
	var cmd Command
	err := json.Unmarshal(data, &cmd)
	return cmd, err
}

// NewNode constructs a new node using the provided options.
func NewNode(opts ...Option) (*Node, error) {
	cfg := Config{
		HeartbeatInterval: defaultHeartbeatInterval,
		ElectionTimeout:   defaultElectionTimeout,
		ElectionJitter:    defaultElectionJitter,
		SnapshotThreshold: defaultSnapshotThreshold,
		Peers:             make(map[string]string),
		Logger:            noopLogger{},
	}

	for _, opt := range opts {
		opt(&cfg)
	}

	if cfg.ID == "" {
		return nil, errors.New("raft: node id must be set")
	}
	if cfg.Transport == nil {
		return nil, errors.New("raft: transport must be provided")
	}
	if cfg.Backend == nil {
		cfg.Backend = storage.NewMemoryBackend()
	}

	ensureMetricsRegistered()

	stateGauge := metricState.WithLabelValues(cfg.ID)
	termGauge := metricTerm.WithLabelValues(cfg.ID)
	commitGauge := metricCommit.WithLabelValues(cfg.ID)
	appliedGauge := metricApplied.WithLabelValues(cfg.ID)

	stable, err := cfg.Backend.LoadState(context.Background())
	if err != nil {
		return nil, fmt.Errorf("raft: load stable state: %w", err)
	}

	n := &Node{
		cfg:        cfg,
		state:      Follower,
		term:       stable.Term,
		votedFor:   stable.VotedFor,
		transport:  cfg.Transport,
		backend:    cfg.Backend,
		log:        raftlog.New(),
		nextIndex:  make(map[string]uint64),
		matchIndex: make(map[string]uint64),
		pending:    make(map[uint64]*future),
		applyCh:    make(chan raftlog.Entry, 1024),
		logger:     cfg.Logger,
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}

	lastIndex := n.log.LastIndex()
	n.matchIndex[n.cfg.ID] = lastIndex
	n.nextIndex[n.cfg.ID] = lastIndex + 1

	if setter, ok := n.transport.(interface{ SetPeer(string, string) }); ok {
		for id, addr := range cfg.Peers {
			setter.SetPeer(id, addr)
		}
	}

	n.metrics.state = stateGauge
	n.metrics.term = termGauge
	n.metrics.commit = commitGauge
	n.metrics.applied = appliedGauge

	n.metrics.state.Set(float64(n.state))
	n.metrics.term.Set(float64(n.term))

	n.transport.SetHandler(n)

	return n, nil
}

// Start launches the Raft background routines. The node stops automatically
// when the provided context is cancelled.
func (n *Node) Start(ctx context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.ctx != nil {
		return errors.New("raft: node already started")
	}

	n.ctx, n.cancel = context.WithCancel(ctx)
	n.electionTimer = time.NewTimer(n.randomizedElectionTimeout())
	n.heartbeat = time.NewTicker(n.cfg.HeartbeatInterval)
	n.lastScheduled = n.lastApplied

	if err := n.transport.Start(n.ctx); err != nil {
		n.cancel()
		n.ctx = nil
		return err
	}

	go n.run()
	go n.applyLoop()

	return nil
}

// Stop terminates the node and flushes outstanding routines.
func (n *Node) Stop() {
	n.mu.Lock()
	cancel := n.cancel
	electionTimer := n.electionTimer
	heartbeat := n.heartbeat
	transport := n.transport
	n.cancel = nil
	n.electionTimer = nil
	n.heartbeat = nil
	n.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if electionTimer != nil {
		electionTimer.Stop()
	}
	if heartbeat != nil {
		heartbeat.Stop()
	}
	if transport != nil {
		_ = transport.Stop(context.Background())
	}
}

// State returns the current node role.
func (n *Node) State() NodeState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// LeaderID reports the best-known leader identifier.
func (n *Node) LeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leader
}

// ID returns the node identifier configured at bootstrap time.
func (n *Node) ID() string { return n.cfg.ID }

// CurrentTerm returns the node's current Raft term.
func (n *Node) CurrentTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.term
}

// CommitIndex returns the highest log index known to be committed.
func (n *Node) CommitIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.commitIndex
}

// AppliedIndex returns the highest log index that has been applied to the
// state machine.
func (n *Node) AppliedIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.lastApplied
}

// Set replicates a key/value pair through the cluster. It blocks until the
// command has been committed and applied.
func (n *Node) Set(ctx context.Context, key string, value []byte) error {
	payload, err := MarshalCommand(Command{Type: CommandSet, Key: key, Value: value})
	if err != nil {
		return err
	}
	_, err = n.propose(ctx, payload)
	return err
}

// Delete removes a key/value pair via the Raft log.
func (n *Node) Delete(ctx context.Context, key string) error {
	payload, err := MarshalCommand(Command{Type: CommandDelete, Key: key})
	if err != nil {
		return err
	}
	_, err = n.propose(ctx, payload)
	return err
}

// Get returns the value associated with key from the local state machine.
// When linearizable reads are required this method must be invoked against the
// leader and after ensuring it has applied entries at least up to its commit
// index.
func (n *Node) Get(ctx context.Context, key string) ([]byte, error) {
	n.mu.RLock()
	state := n.state
	leader := n.leader
	lastApplied := n.lastApplied
	commit := n.commitIndex
	n.mu.RUnlock()

	switch state {
	case Leader, Follower:
		if lastApplied < commit {
			// ensure local state is caught up to the committed log
			if err := n.waitForApply(ctx, commit); err != nil {
				return nil, err
			}
		}
		return n.backend.Get(ctx, key)
	default:
		return nil, ErrNotLeader{LeaderID: leader}
	}
}

// AddPeer proposes adding a new peer with the given address.
func (n *Node) AddPeer(ctx context.Context, id, addr string) error {
	payload, err := MarshalCommand(Command{Type: CommandAddPeer, PeerID: id, Address: addr})
	if err != nil {
		return err
	}
	_, err = n.propose(ctx, payload)
	return err
}

// RemovePeer proposes removing an existing peer from the cluster.
func (n *Node) RemovePeer(ctx context.Context, id string) error {
	payload, err := MarshalCommand(Command{Type: CommandRemovePeer, PeerID: id})
	if err != nil {
		return err
	}
	_, err = n.propose(ctx, payload)
	return err
}

func (n *Node) run() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.electionTimer.C:
			n.startElection()
		case <-n.heartbeat.C:
			n.mu.RLock()
			state := n.state
			n.mu.RUnlock()
			if state == Leader {
				n.broadcastAppendEntries()
			}
		}
	}
}

func (n *Node) applyLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case entry := <-n.applyCh:
			n.applyEntry(entry)
		}
	}
}

func (n *Node) applyEntry(entry raftlog.Entry) {
	cmd, err := UnmarshalCommand(entry.Command)
	if err != nil {
		n.logger.Errorf("raft: failed to decode command at index %d: %v", entry.Index, err)
		return
	}
	ctx := context.Background()

	switch cmd.Type {
	case CommandSet:
		if err := n.backend.Set(ctx, cmd.Key, cmd.Value); err != nil {
			n.logger.Errorf("raft: apply set failed: %v", err)
		}
	case CommandDelete:
		if err := n.backend.Delete(ctx, cmd.Key); err != nil && !errors.Is(err, storage.ErrNotFound) {
			n.logger.Errorf("raft: apply delete failed: %v", err)
		}
	case CommandAddPeer:
		n.mu.Lock()
		n.cfg.Peers[cmd.PeerID] = cmd.Address
		if setter, ok := n.transport.(interface{ SetPeer(string, string) }); ok {
			setter.SetPeer(cmd.PeerID, cmd.Address)
		}
		n.resetPeerProgress(cmd.PeerID)
		n.mu.Unlock()
	case CommandRemovePeer:
		n.mu.Lock()
		delete(n.cfg.Peers, cmd.PeerID)
		delete(n.nextIndex, cmd.PeerID)
		delete(n.matchIndex, cmd.PeerID)
		n.mu.Unlock()
	default:
		n.logger.Errorf("raft: unsupported command type %q", cmd.Type)
	}

	n.mu.Lock()
	if entry.Index > n.lastApplied {
		n.lastApplied = entry.Index
		n.metrics.applied.Set(float64(n.lastApplied))
	}
	future := n.pending[entry.Index]
	delete(n.pending, entry.Index)
	n.mu.Unlock()

	if future != nil {
		future.done <- nil
	}

	n.maybeSnapshot(entry.Index, entry.Term)
}

func (n *Node) maybeSnapshot(lastIndex, lastTerm uint64) {
	if n.cfg.SnapshotThreshold == 0 {
		return
	}

	n.mu.RLock()
	offset := n.log.Offset()
	lastSnap := n.snapshot.lastIndex
	n.mu.RUnlock()

	if lastIndex <= offset {
		return
	}

	if lastSnap >= lastIndex {
		return
	}

	if lastIndex-offset < n.cfg.SnapshotThreshold {
		return
	}

	ctx := n.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	snapshot, err := n.backend.Snapshot(ctx)
	if err != nil {
		n.logger.Errorf("raft: snapshot failed: %v", err)
		return
	}

	n.mu.Lock()
	n.snapshot.data = snapshot
	n.snapshot.lastIndex = lastIndex
	n.snapshot.lastTerm = lastTerm
	if err := n.log.CompactTo(lastIndex); err != nil {
		n.logger.Errorf("raft: log compaction failed: %v", err)
	}
	n.mu.Unlock()
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.state == Leader {
		n.mu.Unlock()
		return
	}

	n.state = Candidate
	n.term++
	n.votedFor = n.cfg.ID
	n.metrics.state.Set(float64(n.state))
	n.metrics.term.Set(float64(n.term))

	votes := 1
	term := n.term
	lastIndex := n.log.LastIndex()
	lastTerm := n.log.LastTerm()
	peers := n.peerIDs()
	clusterSize := len(peers)
	n.logger.Infof("raft: %s starting election for term %d", n.cfg.ID, term)

	n.persistStateLocked()
	n.resetElectionTimerLocked()
	n.mu.Unlock()

	var wg sync.WaitGroup
	var voteMu sync.Mutex

	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
	defer cancel()

	for _, peerID := range peers {
		if peerID == n.cfg.ID {
			continue
		}
		peerID := peerID
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := n.transport.SendRequestVote(ctx, peerID, &transport.RequestVoteRequest{
				Term:         term,
				CandidateID:  n.cfg.ID,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				n.logger.Debugf("raft: RequestVote to %s failed: %v", peerID, err)
				return
			}
			n.handleVoteResponse(term, resp)
			if resp.VoteGranted {
				voteMu.Lock()
				votes++
				voteMu.Unlock()
			}
		}()
	}

	wg.Wait()

	n.mu.Lock()
	if n.state != Candidate || term != n.term {
		n.mu.Unlock()
		return
	}

	shouldBroadcast := false
	if votes > clusterSize/2 {
		n.becomeLeaderLocked()
		shouldBroadcast = true
	}
	n.mu.Unlock()

	if shouldBroadcast {
		n.broadcastAppendEntries()
	}
}

func (n *Node) handleVoteResponse(term uint64, resp *transport.RequestVoteResponse) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.term {
		n.becomeFollowerLocked(resp.Term, "")
	}

	if term != n.term {
		return
	}
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leader = n.cfg.ID
	n.metrics.state.Set(float64(n.state))
	n.resetPeerProgress(n.cfg.ID)

	lastIndex := n.log.LastIndex()
	for peer := range n.cfg.Peers {
		n.nextIndex[peer] = lastIndex + 1
		n.matchIndex[peer] = 0
	}

	n.logger.Infof("raft: %s became leader for term %d", n.cfg.ID, n.term)
}

func (n *Node) becomeFollowerLocked(term uint64, leader string) {
	n.state = Follower
	n.term = term
	n.leader = leader
	n.votedFor = ""
	n.metrics.state.Set(float64(n.state))
	n.metrics.term.Set(float64(n.term))
	n.persistStateLocked()
	n.resetElectionTimerLocked()
}

func (n *Node) resetPeerProgress(id string) {
	if n.nextIndex == nil {
		n.nextIndex = make(map[string]uint64)
	}
	if n.matchIndex == nil {
		n.matchIndex = make(map[string]uint64)
	}
	n.nextIndex[id] = n.log.LastIndex() + 1
	n.matchIndex[id] = n.log.LastIndex()
}

func (n *Node) resetElectionTimerLocked() {
	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(n.randomizedElectionTimeout())
		return
	}
	if !n.electionTimer.Stop() {
		select {
		case <-n.electionTimer.C:
		default:
		}
	}
	n.electionTimer.Reset(n.randomizedElectionTimeout())
}

func (n *Node) randomizedElectionTimeout() time.Duration {
	base := n.cfg.ElectionTimeout
	if base <= 0 {
		base = defaultElectionTimeout
	}
	jitter := n.cfg.ElectionJitter
	if jitter <= 0 {
		jitter = defaultElectionJitter
	}
	if jitter <= 0 {
		return base
	}
	return base + time.Duration(n.rng.Int63n(int64(jitter)))
}

func (n *Node) broadcastAppendEntries() {
	n.mu.RLock()
	if n.state != Leader {
		n.mu.RUnlock()
		return
	}
	term := n.term
	peers := n.peerIDs()
	n.mu.RUnlock()

	for _, peerID := range peers {
		peerID := peerID
		if peerID == n.cfg.ID {
			continue
		}
		go func() {
			n.replicateToPeer(peerID, term)
		}()
	}
}

func (n *Node) replicateToPeer(peerID string, term uint64) {
	for {
		n.mu.RLock()
		if n.state != Leader || term != n.term {
			n.mu.RUnlock()
			return
		}
		next := n.nextIndex[peerID]
		if next == 0 {
			next = n.log.LastIndex() + 1
		}
		commit := n.commitIndex
		snapshot := n.snapshot
		logOffset := n.log.Offset()
		entries, err := n.log.Slice(next)
		prevLogIndex := next - 1
		prevLogTerm := uint64(0)
		if prevLogIndex > 0 {
			if t, err := n.log.Term(prevLogIndex); err == nil {
				prevLogTerm = t
			}
		}
		n.mu.RUnlock()

		if err != nil {
			if errors.Is(err, raftlog.ErrIndexOutOfBounds) && snapshot.lastIndex > 0 && next <= logOffset {
				req := &transport.InstallSnapshotRequest{
					Term:              term,
					LeaderID:          n.cfg.ID,
					LastIncludedIndex: snapshot.lastIndex,
					LastIncludedTerm:  snapshot.lastTerm,
					Data:              snapshot.data,
				}
				ctx, cancel := context.WithTimeout(n.ctx, n.cfg.HeartbeatInterval)
				resp, err := n.transport.SendInstallSnapshot(ctx, peerID, req)
				cancel()
				if err != nil {
					n.logger.Debugf("raft: InstallSnapshot to %s failed: %v", peerID, err)
					return
				}
				n.handleInstallSnapshotResponse(peerID, term, resp)
				return
			}
			n.logger.Debugf("raft: append entries slice error: %v", err)
			return
		}

		req := &transport.AppendEntriesRequest{
			Term:         term,
			LeaderID:     n.cfg.ID,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			LeaderCommit: commit,
			Entries:      toTransportEntries(entries),
		}

		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.HeartbeatInterval)
		resp, err := n.transport.SendAppendEntries(ctx, peerID, req)
		cancel()
		if err != nil {
			n.logger.Debugf("raft: AppendEntries to %s failed: %v", peerID, err)
			return
		}

		if resp.Term > term {
			n.mu.Lock()
			n.becomeFollowerLocked(resp.Term, "")
			n.mu.Unlock()
			return
		}

		if resp.Success {
			n.mu.Lock()
			match := prevLogIndex + uint64(len(entries))
			n.nextIndex[peerID] = match + 1
			n.matchIndex[peerID] = match
			n.updateCommitIndexLocked()
			toApply := n.collectEntriesToApplyLocked()
			n.mu.Unlock()
			if len(toApply) > 0 {
				n.enqueueEntries(toApply)
			}
			return
		}

		n.mu.Lock()
		if resp.ConflictIndex > 0 {
			n.nextIndex[peerID] = resp.ConflictIndex
		} else if next > 1 {
			n.nextIndex[peerID] = next - 1
		}
		n.mu.Unlock()
	}
}

func (n *Node) handleInstallSnapshotResponse(peerID string, term uint64, resp *transport.InstallSnapshotResponse) {
	n.mu.Lock()
	if resp.Term > n.term {
		n.becomeFollowerLocked(resp.Term, "")
		n.mu.Unlock()
		return
	}
	if term != n.term {
		n.mu.Unlock()
		return
	}

	n.nextIndex[peerID] = n.snapshot.lastIndex + 1
	n.matchIndex[peerID] = n.snapshot.lastIndex
	n.updateCommitIndexLocked()
	toApply := n.collectEntriesToApplyLocked()
	n.mu.Unlock()
	if len(toApply) > 0 {
		n.enqueueEntries(toApply)
	}
}

func (n *Node) updateCommitIndexLocked() {
	matchIndexes := make([]uint64, 0, len(n.matchIndex)+1)
	matchIndexes = append(matchIndexes, n.matchIndex[n.cfg.ID])
	for id := range n.cfg.Peers {
		matchIndexes = append(matchIndexes, n.matchIndex[id])
	}

	sort.Slice(matchIndexes, func(i, j int) bool { return matchIndexes[i] < matchIndexes[j] })

	majorityPos := len(matchIndexes) / 2
	candidate := matchIndexes[majorityPos]

	if candidate > n.commitIndex {
		term, err := n.log.Term(candidate)
		if err == nil && term == n.term {
			n.commitIndex = candidate
			n.metrics.commit.Set(float64(n.commitIndex))
			n.logger.Debugf("raft: commit index advanced to %d", n.commitIndex)
		}
	}
}

func (n *Node) persistStateLocked() {
	ctx := n.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := n.backend.SaveState(ctx, storage.StableState{Term: n.term, VotedFor: n.votedFor}); err != nil {
		n.logger.Errorf("raft: failed to persist state: %v", err)
	}
}

func (n *Node) peerIDs() []string {
	ids := make([]string, 0, len(n.cfg.Peers)+1)
	ids = append(ids, n.cfg.ID)
	for id := range n.cfg.Peers {
		ids = append(ids, id)
	}
	return ids
}

func (n *Node) collectEntriesToApplyLocked() []raftlog.Entry {
	if n.commitIndex <= n.lastScheduled {
		return nil
	}

	entries := make([]raftlog.Entry, 0, n.commitIndex-n.lastScheduled)
	for idx := n.lastScheduled + 1; idx <= n.commitIndex; idx++ {
		entry, err := n.log.Entry(idx)
		if err != nil {
			n.logger.Errorf("raft: failed to fetch log entry %d: %v", idx, err)
			break
		}
		entries = append(entries, entry)
	}
	if len(entries) > 0 {
		n.lastScheduled = entries[len(entries)-1].Index
	}
	return entries
}

func (n *Node) enqueueEntries(entries []raftlog.Entry) {
	for _, entry := range entries {
		select {
		case n.applyCh <- entry:
		case <-n.ctx.Done():
			return
		}
	}
}

func toTransportEntries(entries []raftlog.Entry) []transport.LogEntry {
	result := make([]transport.LogEntry, len(entries))
	for i, entry := range entries {
		result[i] = transport.LogEntry{Term: entry.Term, Index: entry.Index, Command: entry.Command}
	}
	return result
}

func fromTransportEntries(entries []transport.LogEntry) []raftlog.Entry {
	result := make([]raftlog.Entry, len(entries))
	for i, entry := range entries {
		result[i] = raftlog.Entry{Term: entry.Term, Index: entry.Index, Command: entry.Command}
	}
	return result
}

func (n *Node) waitForApply(ctx context.Context, index uint64) error {
	n.mu.Lock()
	if n.lastApplied >= index {
		n.mu.Unlock()
		return nil
	}

	pendingFuture, exists := n.pending[index]
	if !exists {
		pendingFuture = &future{done: make(chan error, 1)}
		n.pending[index] = pendingFuture
	}
	n.mu.Unlock()
	if !exists {
		defer func() {
			n.mu.Lock()
			if cur, ok := n.pending[index]; ok && cur == pendingFuture {
				delete(n.pending, index)
			}
			n.mu.Unlock()
		}()
	}

	select {
	case err := <-pendingFuture.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.ctx.Done():
		return context.Canceled
	}
}

func (n *Node) propose(ctx context.Context, command []byte) (uint64, error) {
	n.mu.Lock()
	if n.state != Leader {
		leader := n.leader
		n.mu.Unlock()
		return 0, ErrNotLeader{LeaderID: leader}
	}

	index := n.log.LastIndex() + 1
	entry := raftlog.Entry{Term: n.term, Index: index, Command: command}
	n.log.Append(entry)
	n.matchIndex[n.cfg.ID] = index
	n.nextIndex[n.cfg.ID] = index + 1

	future := &future{done: make(chan error, 1)}
	n.pending[index] = future

	n.updateCommitIndexLocked()
	toApply := n.collectEntriesToApplyLocked()
	n.metrics.commit.Set(float64(n.commitIndex))
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		if cur, ok := n.pending[index]; ok && cur == future {
			delete(n.pending, index)
		}
		n.mu.Unlock()
	}()

	if len(toApply) > 0 {
		n.enqueueEntries(toApply)
	}

	n.broadcastAppendEntries()

	select {
	case err := <-future.done:
		return index, err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.ctx.Done():
		return 0, context.Canceled
	}
}

// HandleAppendEntries processes AppendEntries RPCs from other nodes.
func (n *Node) HandleAppendEntries(ctx context.Context, req *transport.AppendEntriesRequest) (*transport.AppendEntriesResponse, error) {
	n.mu.Lock()

	if req.Term < n.term {
		resp := &transport.AppendEntriesResponse{Term: n.term, Success: false}
		n.mu.Unlock()
		return resp, nil
	}

	if req.Term > n.term || n.state != Follower {
		n.becomeFollowerLocked(req.Term, req.LeaderID)
	}

	n.leader = req.LeaderID
	n.resetElectionTimerLocked()

	if req.Snapshot != nil && len(req.Snapshot.Data) > 0 {
		resp, err := n.installSnapshotLocked(req)
		n.mu.Unlock()
		return resp, err
	}

	if req.PrevLogIndex > 0 {
		term, err := n.log.Term(req.PrevLogIndex)
		if err != nil || term != req.PrevLogTerm {
			conflictIndex := n.log.LastIndex()
			resp := &transport.AppendEntriesResponse{Term: n.term, Success: false, ConflictIndex: conflictIndex}
			n.mu.Unlock()
			return resp, nil
		}
	}

	if len(req.Entries) > 0 {
		if err := n.log.TruncateAndAppend(req.PrevLogIndex, fromTransportEntries(req.Entries)); err != nil {
			n.logger.Errorf("raft: truncate and append failed: %v", err)
			resp := &transport.AppendEntriesResponse{Term: n.term, Success: false}
			n.mu.Unlock()
			return resp, nil
		}
	}

	var toApply []raftlog.Entry
	if req.LeaderCommit > n.commitIndex {
		n.commitIndex = min(req.LeaderCommit, n.log.LastIndex())
		n.metrics.commit.Set(float64(n.commitIndex))
		toApply = n.collectEntriesToApplyLocked()
	}

	resp := &transport.AppendEntriesResponse{
		Term:         n.term,
		Success:      true,
		LastLogIndex: n.log.LastIndex(),
	}

	n.mu.Unlock()

	if len(toApply) > 0 {
		n.enqueueEntries(toApply)
	}

	return resp, nil
}

func (n *Node) installSnapshotLocked(req *transport.AppendEntriesRequest) (*transport.AppendEntriesResponse, error) {
	snap := req.Snapshot
	ctx := n.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := n.backend.Restore(ctx, snap.Data); err != nil {
		return nil, err
	}

	n.log.ApplySnapshot(raftlog.SnapshotMeta{LastIndex: snap.LastIndex, LastTerm: snap.LastTerm})
	n.commitIndex = snap.LastIndex
	n.lastApplied = snap.LastIndex
	n.lastScheduled = snap.LastIndex
	n.metrics.commit.Set(float64(n.commitIndex))
	n.metrics.applied.Set(float64(n.lastApplied))
	n.snapshot.lastIndex = snap.LastIndex
	n.snapshot.lastTerm = snap.LastTerm
	n.snapshot.data = snap.Data

	return &transport.AppendEntriesResponse{
		Term:         n.term,
		Success:      true,
		LastLogIndex: n.log.LastIndex(),
	}, nil
}

// HandleRequestVote processes leadership election requests.
func (n *Node) HandleRequestVote(ctx context.Context, req *transport.RequestVoteRequest) (*transport.RequestVoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := &transport.RequestVoteResponse{Term: n.term, VoteGranted: false}

	if req.Term < n.term {
		return resp, nil
	}

	if req.Term > n.term {
		n.becomeFollowerLocked(req.Term, "")
	}

	upToDate := func() bool {
		lastIndex := n.log.LastIndex()
		lastTerm := n.log.LastTerm()
		if req.LastLogTerm != lastTerm {
			return req.LastLogTerm > lastTerm
		}
		return req.LastLogIndex >= lastIndex
	}

	if (n.votedFor == "" || n.votedFor == req.CandidateID) && upToDate() {
		n.votedFor = req.CandidateID
		n.persistStateLocked()
		n.resetElectionTimerLocked()
		resp.VoteGranted = true
		n.logger.Debugf("raft: %s voted for %s in term %d", n.cfg.ID, req.CandidateID, req.Term)
		return resp, nil
	}

	return resp, nil
}

// HandleInstallSnapshot processes InstallSnapshot RPCs from leaders.
func (n *Node) HandleInstallSnapshot(ctx context.Context, req *transport.InstallSnapshotRequest) (*transport.InstallSnapshotResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.term {
		return &transport.InstallSnapshotResponse{Term: n.term}, nil
	}

	if req.Term > n.term {
		n.becomeFollowerLocked(req.Term, req.LeaderID)
	}

	storeCtx := n.ctx
	if storeCtx == nil {
		storeCtx = context.Background()
	}
	if err := n.backend.Restore(storeCtx, req.Data); err != nil {
		return nil, err
	}

	n.log.ApplySnapshot(raftlog.SnapshotMeta{LastIndex: req.LastIncludedIndex, LastTerm: req.LastIncludedTerm})
	n.commitIndex = req.LastIncludedIndex
	n.lastApplied = req.LastIncludedIndex
	n.lastScheduled = req.LastIncludedIndex
	n.metrics.commit.Set(float64(n.commitIndex))
	n.metrics.applied.Set(float64(n.lastApplied))
	n.snapshot.lastIndex = req.LastIncludedIndex
	n.snapshot.lastTerm = req.LastIncludedTerm
	n.snapshot.data = req.Data

	return &transport.InstallSnapshotResponse{Term: n.term}, nil
}

func min(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}
