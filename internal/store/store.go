package store

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"strings"
	"time"

	"shardline/internal/chunk"
	"shardline/internal/erasure"
	"shardline/internal/meta"
	"shardline/internal/placement"
)

// Store is the object API over Raft metadata and erasure-coded chunks.
type Store struct {
	meta       *meta.Cluster
	ring       *placement.Ring
	nodes      map[string]string
	stripeSize int
}

// New builds a store. nodes maps chunk-server id to an http:// base URL.
func New(metaCluster *meta.Cluster, ring *placement.Ring, nodes map[string]string, stripeSize int) *Store {
	if stripeSize <= 0 {
		stripeSize = 1 << 20
	}
	return &Store{meta: metaCluster, ring: ring, nodes: nodes, stripeSize: stripeSize}
}

// Meta is the replicated metadata group.
func (s *Store) Meta() *meta.Cluster { return s.meta }

// Ring is the placement ring.
func (s *Store) Ring() *placement.Ring { return s.ring }

// Put erasure-codes r in stripeSize data chunks and commits metadata.
func (s *Store) Put(ctx context.Context, key string, r io.Reader) (meta.ObjectMeta, error) {
	hash := crc32.NewIEEE()
	buf := make([]byte, s.stripeSize)
	var stripes []meta.Stripe
	var size int64
	for index := 0; ; index++ {
		n, err := readChunk(r, buf)
		if n > 0 {
			if _, werr := hash.Write(buf[:n]); werr != nil {
				return meta.ObjectMeta{}, werr
			}
			size += int64(n)
			stripe, serr := s.writeStripe(ctx, key, index, buf[:n])
			if serr != nil {
				return meta.ObjectMeta{}, serr
			}
			stripes = append(stripes, stripe)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return meta.ObjectMeta{}, err
		}
	}
	generation := uint64(1)
	if prev, err := s.meta.Get(key); err == nil {
		generation = prev.Generation + 1
	}
	object := meta.ObjectMeta{
		Key:        key,
		Size:       size,
		Checksum:   hash.Sum32(),
		Generation: generation,
		Stripes:    stripes,
	}
	if err := s.meta.Put(object); err != nil {
		return meta.ObjectMeta{}, err
	}
	if err := s.meta.Wait(key, generation, 5*time.Second); err != nil {
		return meta.ObjectMeta{}, err
	}
	return object, nil
}

func (s *Store) writeStripe(ctx context.Context, key string, index int, data []byte) (meta.Stripe, error) {
	shards, err := erasure.Encode(data)
	if err != nil {
		return meta.Stripe{}, err
	}
	nodes, err := s.ring.Distinct(fmt.Sprintf("%s#%d", key, index), erasure.TotalShards)
	if err != nil {
		return meta.Stripe{}, err
	}
	locs := make([]meta.ShardLoc, len(shards))
	for i, shard := range shards {
		id := fmt.Sprintf("%s-%d-%d", sanitize(key), index, i)
		base := s.nodes[nodes[i]]
		if base == "" {
			return meta.Stripe{}, fmt.Errorf("no url for %s", nodes[i])
		}
		if err := chunk.Put(ctx, base, id, shard); err != nil {
			return meta.Stripe{}, err
		}
		locs[i] = meta.ShardLoc{NodeID: nodes[i], ChunkID: id}
	}
	return meta.Stripe{Index: index, DataBytes: len(data), Shards: locs}, nil
}

// Open returns a streaming reader and the committed metadata.
func (s *Store) Open(ctx context.Context, key string) (io.ReadCloser, meta.ObjectMeta, error) {
	object, err := s.meta.Get(key)
	if err != nil {
		return nil, meta.ObjectMeta{}, err
	}
	return &stripeReader{ctx: ctx, store: s, stripes: object.Stripes}, object, nil
}

// ReadAll reads an object and checks its checksum.
func (s *Store) ReadAll(ctx context.Context, key string) ([]byte, error) {
	rc, object, err := s.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	body, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) != object.Size {
		return nil, fmt.Errorf("size %d, meta %d", len(body), object.Size)
	}
	if crc32.ChecksumIEEE(body) != object.Checksum {
		return nil, fmt.Errorf("checksum mismatch")
	}
	return body, nil
}

func (s *Store) fetchStripe(ctx context.Context, stripe meta.Stripe) ([]byte, error) {
	shards := make([][]byte, len(stripe.Shards))
	got := 0
	var first error
	for i, loc := range stripe.Shards {
		base := s.nodes[loc.NodeID]
		body, err := chunk.Get(ctx, base, loc.ChunkID)
		if err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		shards[i] = body
		got++
	}
	if got < erasure.DataShards {
		return nil, fmt.Errorf("only %d/%d shards available: %w", got, erasure.TotalShards, first)
	}
	return erasure.Reconstruct(shards, stripe.DataBytes)
}

// Rebuild rewrites shards that live on dead nodes onto healthy ones.
func (s *Store) Rebuild(ctx context.Context, dead map[string]bool) error {
	objects, err := s.meta.List()
	if err != nil {
		return err
	}
	for _, object := range objects {
		changed := false
		for si := range object.Stripes {
			stripe := &object.Stripes[si]
			shards := make([][]byte, len(stripe.Shards))
			missing := []int{}
			present := map[string]bool{}
			for i, loc := range stripe.Shards {
				if dead[loc.NodeID] {
					missing = append(missing, i)
					continue
				}
				body, err := chunk.Get(ctx, s.nodes[loc.NodeID], loc.ChunkID)
				if err != nil {
					missing = append(missing, i)
					continue
				}
				shards[i] = body
				present[loc.NodeID] = true
			}
			if len(missing) == 0 {
				continue
			}
			if len(stripe.Shards)-len(missing) < erasure.DataShards {
				return fmt.Errorf("stripe %d of %s has only %d shards", stripe.Index, object.Key, len(stripe.Shards)-len(missing))
			}
			if _, err := erasure.Reconstruct(shards, stripe.DataBytes); err != nil {
				return err
			}
			for _, i := range missing {
				node, ok := s.ring.Next(object.Key+"#rebuild", func(id string) bool {
					return dead[id] || present[id]
				})
				if !ok {
					node, ok = s.ring.Next(object.Key+"#rebuild", func(id string) bool { return dead[id] })
				}
				if !ok {
					return fmt.Errorf("no healthy node for %s", object.Key)
				}
				if err := chunk.Put(ctx, s.nodes[node], stripe.Shards[i].ChunkID, shards[i]); err != nil {
					return err
				}
				stripe.Shards[i].NodeID = node
				present[node] = true
				changed = true
			}
		}
		if changed {
			object.Generation++
			if err := s.meta.Put(object); err != nil {
				return err
			}
			if err := s.meta.Wait(object.Key, object.Generation, 5*time.Second); err != nil {
				return err
			}
		}
	}
	return nil
}

func readChunk(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		nn, err := r.Read(buf[n:])
		n += nn
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func sanitize(key string) string {
	var b strings.Builder
	for _, r := range key {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "obj"
	}
	return b.String()
}

type stripeReader struct {
	ctx     context.Context
	store   *Store
	stripes []meta.Stripe
	index   int
	buf     []byte
	off     int
}

func (r *stripeReader) Read(p []byte) (int, error) {
	if r.off >= len(r.buf) {
		if r.index >= len(r.stripes) {
			return 0, io.EOF
		}
		data, err := r.store.fetchStripe(r.ctx, r.stripes[r.index])
		r.index++
		if err != nil {
			return 0, err
		}
		r.buf = data
		r.off = 0
		if len(r.buf) == 0 {
			return r.Read(p)
		}
	}
	n := copy(p, r.buf[r.off:])
	r.off += n
	return n, nil
}

func (r *stripeReader) Close() error { return nil }
