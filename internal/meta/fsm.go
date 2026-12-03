package meta

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// ShardLoc is one erasure shard on a chunk server.
type ShardLoc struct {
	NodeID  string `json:"node_id"`
	ChunkID string `json:"chunk_id"`
}

// Stripe is one Reed-Solomon stripe of an object.
type Stripe struct {
	Index     int        `json:"index"`
	DataBytes int        `json:"data_bytes"`
	Shards    []ShardLoc `json:"shards"`
}

// ObjectMeta is the Raft-replicated record for one object.
type ObjectMeta struct {
	Key        string   `json:"key"`
	Size       int64    `json:"size"`
	Checksum   uint32   `json:"checksum"`
	Generation uint64   `json:"generation"`
	Stripes    []Stripe `json:"stripes"`
}

type command struct {
	Meta ObjectMeta `json:"meta"`
}

type fsm struct {
	mu   sync.Mutex
	objs map[string]ObjectMeta
}

func newFSM() *fsm {
	return &fsm{objs: map[string]ObjectMeta{}}
}

func (f *fsm) Apply(log *raft.Log) interface{} {
	var cmd command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}
	if cmd.Meta.Key == "" {
		return fmt.Errorf("meta key is empty")
	}
	f.mu.Lock()
	f.objs[cmd.Meta.Key] = cmd.Meta
	f.mu.Unlock()
	return nil
}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	blob, err := json.Marshal(f.objs)
	if err != nil {
		return nil, err
	}
	return &snapshot{data: blob}, nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var objs map[string]ObjectMeta
	if err := json.NewDecoder(rc).Decode(&objs); err != nil {
		return err
	}
	if objs == nil {
		objs = map[string]ObjectMeta{}
	}
	f.mu.Lock()
	f.objs = objs
	f.mu.Unlock()
	return nil
}

func (f *fsm) get(key string) (ObjectMeta, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.objs[key]
	return m, ok
}

func (f *fsm) list() []ObjectMeta {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ObjectMeta, 0, len(f.objs))
	for _, m := range f.objs {
		out = append(out, m)
	}
	return out
}

type snapshot struct {
	data []byte
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() {}
