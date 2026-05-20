package fsm

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

type KVStore struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewKVStore() *KVStore {
	return &KVStore{
		data: make(map[string]string),
	}
}

func (k *KVStore) Apply(log *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return fmt.Errorf("failed to unmarshal command: %v", err)
	}

	k.mu.Lock()
	defer k.mu.Unlock()

	switch cmd.Op {
	case "put":
		k.data[cmd.Key] = cmd.Value
		return nil
	case "delete":
		delete(k.data, cmd.Key)
		return nil
	default:
		return fmt.Errorf("unknown command: %s", cmd.Op)
	}
}

func (k *KVStore) Snapshot() (raft.FSMSnapshot, error) {
	k.mu.RLock()
	defer k.mu.RUnlock()

	data := make(map[string]string)
	for key, value := range k.data {
		data[key] = value
	}

	return &kvSnapshot{data: data}, nil
}

func (k *KVStore) Restore(snapshot io.ReadCloser) error {
	defer snapshot.Close()

	var data map[string]string
	if err := json.NewDecoder(snapshot).Decode(&data); err != nil {
		return err
	}

	k.mu.Lock()
	defer k.mu.Unlock()

	k.data = data
	return nil
}

func (k *KVStore) Get(key string) (string, bool) {
	k.mu.RLock()
	defer k.mu.RUnlock()

	value, ok := k.data[key]
	return value, ok
}

type kvSnapshot struct {
	data map[string]string
}

func (s *kvSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s.data); err != nil {
		sink.Cancel()
		return err
	}

	return sink.Close()
}

func (s *kvSnapshot) Release() {}
