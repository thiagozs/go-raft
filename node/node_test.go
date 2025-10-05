package node_test

import (
	"context"
	"testing"
	"time"

	nodepkg "github.com/thiagozs/go-raft/node"
	"github.com/thiagozs/go-raft/storage"
	"github.com/thiagozs/go-raft/transport"
)

type cluster struct {
	network *transport.MemoryNetwork
	nodes   map[string]*clusterNode
	ctx     context.Context
	cancel  context.CancelFunc
}

type clusterNode struct {
	id        string
	n         *nodepkg.Node
	backend   *storage.MemoryBackend
	transport *transport.MemoryTransport
}

func newCluster(t *testing.T, ids []string) *cluster {
	t.Helper()

	net := transport.NewMemoryNetwork()
	ctx, cancel := context.WithCancel(context.Background())

	nodes := make(map[string]*clusterNode, len(ids))

	peerMaps := make(map[string]map[string]string)
	for _, id := range ids {
		peers := make(map[string]string)
		for _, other := range ids {
			if other == id {
				continue
			}
			peers[other] = ""
		}
		peerMaps[id] = peers
	}

	for _, id := range ids {
		backend := storage.NewMemoryBackend()
		transport := transport.NewMemoryTransport(id, net)
		n, err := nodepkg.NewNode(
			nodepkg.WithID(id),
			nodepkg.WithPeers(peerMaps[id]),
			nodepkg.WithBackend(backend),
			nodepkg.WithTransport(transport),
			nodepkg.WithHeartbeatInterval(25*time.Millisecond),
			nodepkg.WithElectionTimeout(80*time.Millisecond),
			nodepkg.WithElectionJitter(40*time.Millisecond),
			nodepkg.WithSnapshotThreshold(5),
		)
		if err != nil {
			t.Fatalf("new node %s: %v", id, err)
		}
		nodes[id] = &clusterNode{id: id, n: n, backend: backend, transport: transport}
	}

	c := &cluster{network: net, nodes: nodes, ctx: ctx, cancel: cancel}

	for _, n := range nodes {
		if err := n.n.Start(ctx); err != nil {
			t.Fatalf("start node %s: %v", n.id, err)
		}
	}

	t.Cleanup(func() { c.shutdown() })

	return c
}

func (c *cluster) shutdown() {
	c.cancel()
	for _, n := range c.nodes {
		n.n.Stop()
	}
}

func (c *cluster) leader(t *testing.T) *clusterNode {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, node := range c.nodes {
			if node.n.State() == nodepkg.Leader {
				return node
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no leader elected within timeout")
	return nil
}

func (c *cluster) waitForAllApplied(t *testing.T, key string, value []byte) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		matched := true
		for _, node := range c.nodes {
			val, err := node.backend.Get(context.Background(), key)
			if err != nil || string(val) != string(value) {
				matched = false
				break
			}
		}
		if matched {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("replicated value %q was not applied on all nodes", key)
}

func TestLeaderElection(t *testing.T) {
	cluster := newCluster(t, []string{"n1", "n2", "n3"})
	leader := cluster.leader(t)
	if leader == nil {
		t.Fatal("expected leader")
	}
}

func TestLogReplication(t *testing.T) {
	cluster := newCluster(t, []string{"n1", "n2", "n3"})
	leader := cluster.leader(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := leader.n.Set(ctx, "alpha", []byte("beta")); err != nil {
		t.Fatalf("set failed: %v", err)
	}

	cluster.waitForAllApplied(t, "alpha", []byte("beta"))
}

func TestFollowerGetReturnsReplicatedValue(t *testing.T) {
	cluster := newCluster(t, []string{"n1", "n2", "n3"})
	leader := cluster.leader(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := leader.n.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("set failed: %v", err)
	}

	cluster.waitForAllApplied(t, "k", []byte("v"))

	var follower *clusterNode
	for id, node := range cluster.nodes {
		if id != leader.id {
			follower = node
			break
		}
	}
	if follower == nil {
		t.Fatal("expected follower node")
	}

	readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer readCancel()

	value, err := follower.n.Get(readCtx, "k")
	if err != nil {
		t.Fatalf("follower get failed: %v", err)
	}
	if string(value) != "v" {
		t.Fatalf("unexpected follower value: got %q want %q", value, "v")
	}
}

func TestLeaderReelection(t *testing.T) {
	cluster := newCluster(t, []string{"n1", "n2", "n3"})
	leader := cluster.leader(t)
	leaderID := leader.id

	leader.n.Stop()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for id, node := range cluster.nodes {
			if id == leaderID {
				continue
			}
			if node.n.State() == nodepkg.Leader {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no replacement leader elected after stopping %s", leaderID)
}

func TestSnapshotRestore(t *testing.T) {
	leaderBackend := storage.NewMemoryBackend()
	if err := leaderBackend.Set(context.Background(), "snap", []byte("value")); err != nil {
		t.Fatalf("prepare snapshot: %v", err)
	}
	snapshot, err := leaderBackend.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	net := transport.NewMemoryNetwork()
	mt := transport.NewMemoryTransport("follower", net)
	followerBackend := storage.NewMemoryBackend()

	n, err := nodepkg.NewNode(
		nodepkg.WithID("follower"),
		nodepkg.WithBackend(followerBackend),
		nodepkg.WithTransport(mt),
		nodepkg.WithSnapshotThreshold(2),
	)
	if err != nil {
		t.Fatalf("new follower: %v", err)
	}

	req := &transport.InstallSnapshotRequest{
		Term:              2,
		LeaderID:          "leader",
		LastIncludedIndex: 10,
		LastIncludedTerm:  2,
		Data:              snapshot,
	}

	if _, err := n.HandleInstallSnapshot(context.Background(), req); err != nil {
		t.Fatalf("install snapshot: %v", err)
	}

	val, err := followerBackend.Get(context.Background(), "snap")
	if err != nil {
		t.Fatalf("get follower value: %v", err)
	}
	if string(val) != "value" {
		t.Fatalf("expected follower value 'value', got %q", val)
	}
}

func TestLinearizableRead(t *testing.T) {
	cluster := newCluster(t, []string{"n1", "n2", "n3"})
	leader := cluster.leader(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := leader.n.Set(ctx, "key", []byte("value")); err != nil {
		t.Fatalf("set failed: %v", err)
	}

	val, err := leader.n.Get(ctx, "key")
	if err != nil {
		t.Fatalf("leader get: %v", err)
	}
	if string(val) != "value" {
		t.Fatalf("unexpected value %q", val)
	}
}

func TestAddRemovePeer(t *testing.T) {
	cluster := newCluster(t, []string{"n1", "n2"})
	leader := cluster.leader(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := leader.n.AddPeer(ctx, "n3", ""); err != nil {
		t.Fatalf("add peer: %v", err)
	}

	if err := leader.n.RemovePeer(ctx, "n3"); err != nil {
		t.Fatalf("remove peer: %v", err)
	}
}
