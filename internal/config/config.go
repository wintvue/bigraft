package config

import (
	"time"
)

type Config struct {
	NodeID          string
	BindAddr        string
	RaftAddr        string
	Peers           []string
	DataDir         string
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	HeartbeatTimeout  time.Duration
	ElectionTimeout   time.Duration
	LeaderLeaseTimeout time.Duration
}

func DefaultConfig() Config {
	return Config{
		DataDir:            "./data",
		SnapshotThreshold:  8192,
		SnapshotInterval:   120 * time.Second,
		HeartbeatTimeout:   1 * time.Second,
		ElectionTimeout:    1 * time.Second,
		LeaderLeaseTimeout: 500 * time.Millisecond,
	}
}
