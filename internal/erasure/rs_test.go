package erasure

import (
	"bytes"
	"testing"
)

func TestOverheadAndReconstructAnyThree(t *testing.T) {
	if StorageOverhead() != 1.5 {
		t.Fatalf("overhead %v", StorageOverhead())
	}
	if TotalShards*2 != DataShards*3 {
		t.Fatal("9/6 is not 3/2")
	}
	data := bytes.Repeat([]byte("shardline-object-"), 70) // not a multiple of 6
	shards, err := Encode(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(shards) != TotalShards {
		t.Fatalf("shards %d", len(shards))
	}
	shardLen := len(shards[0])
	total := 0
	for _, shard := range shards {
		if len(shard) != shardLen {
			t.Fatal("uneven shard")
		}
		total += len(shard)
	}
	padded := shardLen * DataShards
	if total*2 != padded*3 {
		t.Fatalf("stored %d padded %d, want 1.5x", total, padded)
	}

	patterns := [][]int{{0, 1, 2}, {6, 7, 8}, {1, 4, 7}, {0, 4, 8}}
	for _, drop := range patterns {
		clone := make([][]byte, len(shards))
		for i, shard := range shards {
			clone[i] = append([]byte(nil), shard...)
		}
		for _, i := range drop {
			clone[i] = nil
		}
		got, err := Reconstruct(clone, len(data))
		if err != nil {
			t.Fatalf("drop %v: %v", drop, err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("drop %v mismatch", drop)
		}
	}
}
