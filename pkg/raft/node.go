package raft

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/bigraft/bigraft/internal/config"
	"github.com/bigraft/bigraft/pkg/fsm"
	raftlib "github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb"
)

type Node struct {
	raft   *raftlib.Raft
	fsm    *fsm.KVStore
	config *config.Config
}

func NewNode(cfg *config.Config) (*Node, error) {
	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %v", err)
	}

	kvStore := fsm.NewKVStore()

	raftCfg := &raftlib.Config{
		LocalID:            raftlib.ServerID(cfg.NodeID),
		HeartbeatTimeout:   cfg.HeartbeatTimeout,
		ElectionTimeout:    cfg.ElectionTimeout,
		CommitTimeout:      50 * time.Millisecond,
		MaxAppendEntries:   64,
		ShutdownOnRemove:   true,
		SnapshotThreshold:  cfg.SnapshotThreshold,
		SnapshotInterval:   cfg.SnapshotInterval,
		LeaderLeaseTimeout: cfg.LeaderLeaseTimeout,
		ProtocolVersion:    3,
	}

	trans, err := newRaftTransport(cfg.RaftAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to create transport: %v", err)
	}

	store, err := newStore(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("failed to create stores: %v", err)
	}

	snapshots, err := raftlib.NewFileSnapshotStore(cfg.DataDir, 3, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot store: %v", err)
	}

	r, err := raftlib.NewRaft(raftCfg, &RaftFSM{fsm: kvStore}, store, store, snapshots, trans)
	if err != nil {
		return nil, fmt.Errorf("failed to create raft: %v", err)
	}

	return &Node{
		raft:   r,
		fsm:    kvStore,
		config: cfg,
	}, nil
}

func (n *Node) Bootstrap() error {
	configuration := raftlib.Configuration{
		Servers: []raftlib.Server{
			{
				ID:      raftlib.ServerID(n.config.NodeID),
				Address: raftlib.ServerAddress(n.config.RaftAddr),
			},
		},
	}

	future := n.raft.BootstrapCluster(configuration)
	return future.Error()
}

func (n *Node) Join(nodeID, addr string) error {
	configFuture := n.raft.GetConfiguration()
	if err := configFuture.Error(); err != nil {
		return err
	}

	for _, server := range configFuture.Configuration().Servers {
		if server.ID == raftlib.ServerID(nodeID) || server.Address == raftlib.ServerAddress(addr) {
			return nil
		}
	}

	future := n.raft.AddVoter(
		raftlib.ServerID(nodeID),
		raftlib.ServerAddress(addr),
		0,
		0,
	)

	return future.Error()
}

func (n *Node) Leave(nodeID string) error {
	future := n.raft.RemoveServer(raftlib.ServerID(nodeID), 0, 0)
	return future.Error()
}

func (n *Node) Apply(command []byte) error {
	future := n.raft.Apply(command, 10*time.Second)
	return future.Error()
}

func (n *Node) Barrier() error {
	future := n.raft.Barrier(10 * time.Second)
	return future.Error()
}

func (n *Node) IsLeader() bool {
	return n.raft.State() == raftlib.Leader
}

func (n *Node) Leader() string {
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

func (n *Node) State() string {
	return n.raft.State().String()
}

func (n *Node) Peers() []string {
	configFuture := n.raft.GetConfiguration()
	if err := configFuture.Error(); err != nil {
		return nil
	}

	peers := make([]string, 0)
	for _, server := range configFuture.Configuration().Servers {
		peers = append(peers, string(server.Address))
	}

	return peers
}

func (n *Node) KVStore() *fsm.KVStore {
	return n.fsm
}

func (n *Node) Shutdown() error {
	future := n.raft.Shutdown()
	return future.Error()
}

type RaftFSM struct {
	fsm *fsm.KVStore
}

func (f *RaftFSM) Apply(log *raftlib.Log) interface{} {
	return f.fsm.Apply(log)
}

func (f *RaftFSM) Snapshot() (raftlib.FSMSnapshot, error) {
	return f.fsm.Snapshot()
}

func (f *RaftFSM) Restore(snapshot io.ReadCloser) error {
	return f.fsm.Restore(snapshot)
}

func newStore(dataDir string) (*raftboltdb.BoltStore, error) {
	path := filepath.Join(dataDir, "raft.db")
	boltDB, err := raftboltdb.New(raftboltdb.Options{
		Path: path,
	})
	if err != nil {
		return nil, err
	}

	return boltDB, nil
}

func newRaftTransport(addr string) (*raftlib.NetworkTransport, error) {
	advertiseAddr := addr
	if addr[0] == ':' {
		advertiseAddr = "127.0.0.1" + addr
	}

	bindAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return nil, err
	}

	if bindAddr.IP == nil {
		bindAddr.IP = net.ParseIP("0.0.0.0")
	}

	transport, err := raftlib.NewTCPTransport(
		advertiseAddr,
		bindAddr,
		3,
		10*time.Second,
		nil,
	)
	if err != nil {
		return nil, err
	}

	return transport, nil
}
