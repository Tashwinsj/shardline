// Package erasure encodes a stripe as 6 data shards and 3 parity shards. Any 6 of the 9 shards rebuild the stripe, so storage is 1.5x.
package erasure

import (
	"bytes"
	"fmt"

	"github.com/klauspost/reedsolomon"
)

const (
	// DataShards is the Reed-Solomon data width.
	DataShards = 6
	// ParityShards is the number of parity shards. Any 3 may be lost.
	ParityShards = 3
	// TotalShards is data plus parity.
	TotalShards = DataShards + ParityShards
)

// StorageOverhead is 9/6 = 1.5.
func StorageOverhead() float64 {
	return float64(TotalShards) / float64(DataShards)
}

func newEncoder() (reedsolomon.Encoder, error) {
	return reedsolomon.New(DataShards, ParityShards)
}

// Encode splits data into 6 data shards and 3 parity shards.
func Encode(data []byte) ([][]byte, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data")
	}
	enc, err := newEncoder()
	if err != nil {
		return nil, err
	}
	shards, err := enc.Split(data)
	if err != nil {
		return nil, err
	}
	if err := enc.Encode(shards); err != nil {
		return nil, err
	}
	return shards, nil
}

// Reconstruct rebuilds every missing shard and returns the original dataBytes.
func Reconstruct(shards [][]byte, dataBytes int) ([]byte, error) {
	if len(shards) != TotalShards {
		return nil, fmt.Errorf("want %d shards, have %d", TotalShards, len(shards))
	}
	enc, err := newEncoder()
	if err != nil {
		return nil, err
	}
	if err := enc.Reconstruct(shards); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := enc.Join(&buf, shards, dataBytes); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
