package meta

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

// Peer is one metadata replica.
type Peer struct {
	ID   string
	Addr string
}

type node struct {
	id        string
	addr      string
	raft      *raft.Raft
	fsm       *fsm
	transport *raft.NetworkTransport
}

// Cluster is a Raft group storing object metadata.
type Cluster struct {
	nodes      []*node
	transports []*raft.NetworkTransport
}

// Start runs n in-memory Raft nodes on 127.0.0.1 and bootstraps the first.
func Start(n int) (*Cluster, error) {
	if n < 1 {
		return nil, fmt.Errorf("need at least one meta node")
	}
	transports := make([]*raft.NetworkTransport, 0, n)
	peers := make([]Peer, 0, n)
	for i := 0; i < n; i++ {
		transport, err := raft.NewTCPTransport("127.0.0.1:0", nil, 3, 2*time.Second, io.Discard)
		if err != nil {
			for _, t := range transports {
				_ = t.Close()
			}
			return nil, err
		}
		transports = append(transports, transport)
		peers = append(peers, Peer{ID: fmt.Sprintf("meta-%d", i), Addr: string(transport.LocalAddr())})
	}
	c, err := startWith(peers, transports, peers[0].ID)
	if err != nil {
		for _, t := range transports {
			_ = t.Close()
		}
		return nil, err
	}
	return c, nil
}

// Open starts one replica. bootstrap is set on a single node of a new group.
func Open(id, bind string, peers []Peer, bootstrap bool) (*node, error) {
	var advertise net.Addr
	for _, peer := range peers {
		if peer.ID == id {
			addr, err := net.ResolveTCPAddr("tcp", peer.Addr)
			if err != nil {
				return nil, err
			}
			advertise = addr
			break
		}
	}
	transport, err := raft.NewTCPTransport(bind, advertise, 3, 2*time.Second, io.Discard)
	if err != nil {
		return nil, err
	}
	bootstrapID := ""
	if bootstrap {
		bootstrapID = id
	}
	c, err := startWith(peers, []*raft.NetworkTransport{transport}, bootstrapID)
	if err != nil {
		_ = transport.Close()
		return nil, err
	}
	return c.nodes[0], nil
}

func startWith(peers []Peer, transports []*raft.NetworkTransport, bootstrapID string) (*Cluster, error) {
	if len(peers) != len(transports) {
		return nil, fmt.Errorf("peers and transports differ")
	}
	servers := make([]raft.Server, len(peers))
	for i, peer := range peers {
		servers[i] = raft.Server{ID: raft.ServerID(peer.ID), Address: raft.ServerAddress(peer.Addr)}
	}
	configuration := raft.Configuration{Servers: servers}
	nodes := make([]*node, 0, len(peers))
	for i, peer := range peers {
		fsm := newFSM()
		cfg := raft.DefaultConfig()
		cfg.LocalID = raft.ServerID(peer.ID)
		cfg.HeartbeatTimeout = 100 * time.Millisecond
		cfg.ElectionTimeout = 200 * time.Millisecond
		cfg.LeaderLeaseTimeout = 50 * time.Millisecond
		cfg.CommitTimeout = 20 * time.Millisecond
		cfg.SnapshotThreshold = 1 << 30
		cfg.TrailingLogs = 10240
		cfg.LogOutput = nil
		cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: peer.ID, Output: io.Discard, Level: hclog.Error})
		r, err := raft.NewRaft(cfg, fsm, raft.NewInmemStore(), raft.NewInmemStore(), raft.NewInmemSnapshotStore(), transports[i])
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, &node{id: peer.ID, addr: peer.Addr, raft: r, fsm: fsm, transport: transports[i]})
	}
	for _, n := range nodes {
		if n.id != bootstrapID {
			continue
		}
		if err := n.raft.BootstrapCluster(configuration).Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			return nil, err
		}
	}
	return &Cluster{nodes: nodes, transports: transports}, nil
}

func (c *Cluster) Close() {
	if c == nil {
		return
	}
	for _, n := range c.nodes {
		if n.raft != nil {
			_ = n.raft.Shutdown().Error()
		}
	}
	for _, t := range c.transports {
		if t != nil {
			_ = t.Close()
		}
	}
}

func (c *Cluster) leader() (*node, error) {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range c.nodes {
			if n.raft.State() == raft.Leader {
				return n, nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, fmt.Errorf("no metadata leader (%s)", c.debug())
}

func (c *Cluster) debug() string {
	parts := make([]string, 0, len(c.nodes))
	for _, n := range c.nodes {
		parts = append(parts, fmt.Sprintf("%s=%s@%s", n.id, n.raft.State(), n.addr))
	}
	return strings.Join(parts, " ")
}

func isLeadership(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) ||
		strings.Contains(strings.ToLower(err.Error()), "leader")
}

// Put replicates meta through the current leader.
func (c *Cluster) Put(m ObjectMeta) error {
	body, err := json.Marshal(command{Meta: m})
	if err != nil {
		return err
	}
	var last error
	for attempt := 0; attempt < 8; attempt++ {
		n, err := c.leader()
		if err != nil {
			return err
		}
		future := n.raft.Apply(body, 5*time.Second)
		if err := future.Error(); err != nil {
			last = err
			if isLeadership(err) {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			return err
		}
		if resp, ok := future.Response().(error); ok && resp != nil {
			return resp
		}
		return nil
	}
	if last == nil {
		last = fmt.Errorf("put failed")
	}
	return last
}

// Get reads meta from the leader after a linearizable barrier.
func (c *Cluster) Get(key string) (ObjectMeta, error) {
	n, err := c.leader()
	if err != nil {
		return ObjectMeta{}, err
	}
	if err := n.raft.Barrier(5 * time.Second).Error(); err != nil {
		return ObjectMeta{}, err
	}
	m, ok := n.fsm.get(key)
	if !ok {
		return ObjectMeta{}, fmt.Errorf("object %q not found", key)
	}
	return m, nil
}

// List returns every object record from the leader.
func (c *Cluster) List() ([]ObjectMeta, error) {
	n, err := c.leader()
	if err != nil {
		return nil, err
	}
	if err := n.raft.Barrier(5 * time.Second).Error(); err != nil {
		return nil, err
	}
	return n.fsm.list(), nil
}

// Wait blocks until every replica has applied key at generation >= gen.
func (c *Cluster) Wait(key string, gen uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ready := true
		for _, n := range c.nodes {
			m, ok := n.fsm.get(key)
			if !ok || m.Generation < gen {
				ready = false
				break
			}
		}
		if ready {
			return nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	return fmt.Errorf("meta %s generation %d not replicated (%s)", key, gen, c.debug())
}

// Addr is the transport address of the node, used by the meta subcommand.
func (n *node) Addr() string { return n.addr }

// WaitLeader blocks until this process's node is serving.
func (n *node) Block() error {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		switch n.raft.State() {
		case raft.Leader, raft.Follower:
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("node %s did not join", n.id)
}
