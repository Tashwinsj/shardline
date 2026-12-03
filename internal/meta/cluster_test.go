package meta

import (
	"testing"
	"time"
)

func TestRaftReplicatesMeta(t *testing.T) {
	c, err := Start(3)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	want := ObjectMeta{
		Key:        "vol/a",
		Size:       12,
		Checksum:   99,
		Generation: 1,
		Stripes: []Stripe{{
			Index:     0,
			DataBytes: 12,
			Shards:    []ShardLoc{{NodeID: "chunk-0", ChunkID: "a-0-0"}},
		}},
	}
	if err := c.Put(want); err != nil {
		t.Fatal(err)
	}
	if err := c.Wait(want.Key, want.Generation, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	got, err := c.Get(want.Key)
	if err != nil {
		t.Fatal(err)
	}
	if got.Checksum != want.Checksum || got.Size != want.Size || len(got.Stripes) != 1 || got.Stripes[0].Shards[0].ChunkID != "a-0-0" {
		t.Fatalf("got %+v", got)
	}
	if _, err := c.Get("missing"); err == nil {
		t.Fatal("missing key should fail")
	}
}
