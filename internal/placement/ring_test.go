package placement

import (
	"fmt"
	"testing"
)

func TestDistinctStableAndUnique(t *testing.T) {
	nodes := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	ring := New(nodes, 64)
	got, err := ring.Distinct("object-1", 9)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, node := range got {
		if seen[node] {
			t.Fatalf("duplicate %s in %v", node, got)
		}
		seen[node] = true
	}
	again, err := ring.Distinct("object-1", 9)
	if err != nil {
		t.Fatal(err)
	}
	for i := range got {
		if got[i] != again[i] {
			t.Fatal("placement changed")
		}
	}
}

func TestAddingNodeMovesAboutOneOverN(t *testing.T) {
	before := New([]string{"a", "b", "c", "d", "e"}, 128)
	after := New([]string{"a", "b", "c", "d", "e", "f"}, 128)
	const keys = 5000
	moved := 0
	for i := 0; i < keys; i++ {
		key := fmt.Sprintf("key-%d", i)
		oldNode, err := before.Get(key)
		if err != nil {
			t.Fatal(err)
		}
		newNode, err := after.Get(key)
		if err != nil {
			t.Fatal(err)
		}
		if oldNode != newNode {
			moved++
		}
	}
	frac := float64(moved) / keys
	// Adding one node to a 6-node ring should move about 1/6 of the keys.
	if frac < 0.08 || frac > 0.30 {
		t.Fatalf("moved fraction %f, want about 1/6", frac)
	}
}
