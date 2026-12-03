package volume

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"strconv"
	"strings"

	"shardline/internal/cluster"
)

// Reader yields deterministic bytes without buffering the whole volume.
type Reader struct {
	N   int64
	pos int64
}

func (g *Reader) Read(p []byte) (int, error) {
	if g.pos >= g.N {
		return 0, io.EOF
	}
	if int64(len(p)) > g.N-g.pos {
		p = p[:g.N-g.pos]
	}
	for i := range p {
		p[i] = byte(g.pos + int64(i))
	}
	g.pos += int64(len(p))
	return len(p), nil
}

// ParseSize parses an integer byte count with an optional KB, MB, or GB suffix.
func ParseSize(s string) (int64, error) {
	raw := strings.TrimSpace(s)
	upper := strings.ToUpper(raw)
	mult := int64(1)
	switch {
	case strings.HasSuffix(upper, "GB"):
		mult = 1 << 30
		upper = strings.TrimSuffix(upper, "GB")
	case strings.HasSuffix(upper, "MB"):
		mult = 1 << 20
		upper = strings.TrimSuffix(upper, "MB")
	case strings.HasSuffix(upper, "KB"):
		mult = 1 << 10
		upper = strings.TrimSuffix(upper, "KB")
	}
	n, err := strconv.ParseInt(strings.TrimSpace(upper), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("bad size %q", raw)
	}
	return n * mult, nil
}

// Recover writes a volume, wipes two chunk servers, rebuilds, and checks the checksum.
func Recover(ctx context.Context, size int64) error {
	if size <= 0 {
		return fmt.Errorf("size must be positive")
	}
	group, err := cluster.Start(ctx, cluster.Options{StripeSize: 1 << 20})
	if err != nil {
		return err
	}
	defer group.Close()

	sum := crc32.NewIEEE()
	if _, err := group.Store.Put(ctx, "volume", io.TeeReader(&Reader{N: size}, sum)); err != nil {
		return err
	}
	want := sum.Sum32()
	deadIDs := []string{group.IDs[0], group.IDs[1]}
	if err := group.Wipe(deadIDs); err != nil {
		return err
	}
	dead := map[string]bool{deadIDs[0]: true, deadIDs[1]: true}
	if err := group.Store.Rebuild(ctx, dead); err != nil {
		return err
	}
	object, err := group.Meta.Get("volume")
	if err != nil {
		return err
	}
	if object.Checksum != want || object.Size != size {
		return fmt.Errorf("meta checksum %d size %d, want %d size %d", object.Checksum, object.Size, want, size)
	}
	for _, stripe := range object.Stripes {
		if len(stripe.Shards) != 9 {
			return fmt.Errorf("stripe %d has %d shards", stripe.Index, len(stripe.Shards))
		}
		for _, shard := range stripe.Shards {
			if dead[shard.NodeID] {
				return fmt.Errorf("shard %s still on dead node %s", shard.ChunkID, shard.NodeID)
			}
		}
	}
	rc, _, err := group.Store.Open(ctx, "volume")
	if err != nil {
		return err
	}
	defer rc.Close()
	got := crc32.NewIEEE()
	n, err := io.Copy(got, rc)
	if err != nil {
		return err
	}
	if n != size || got.Sum32() != want {
		return fmt.Errorf("rebuilt volume checksum mismatch (%d bytes)", n)
	}
	return nil
}
