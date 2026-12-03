package volume

import (
	"context"
	"testing"
)

func TestParseSize(t *testing.T) {
	n, err := ParseSize("10GB")
	if err != nil {
		t.Fatal(err)
	}
	if n != 10<<30 {
		t.Fatalf("10GB = %d", n)
	}
	n, err = ParseSize("64MB")
	if err != nil || n != 64<<20 {
		t.Fatalf("64MB = %d %v", n, err)
	}
}

func TestRecoverSmallVolume(t *testing.T) {
	if err := Recover(context.Background(), 128<<10); err != nil {
		t.Fatal(err)
	}
}
