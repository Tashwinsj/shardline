package placement

import (
	"fmt"
	"sort"
)

type point struct {
	hash uint32
	node string
}

// Ring places keys with virtual-node consistent hashing.
type Ring struct {
	points []point
	nodes  []string
}

// New builds a ring. vnodes is the number of positions per physical node.
func New(nodes []string, vnodes int) *Ring {
	if vnodes <= 0 {
		vnodes = 128
	}
	copied := append([]string(nil), nodes...)
	points := make([]point, 0, len(nodes)*vnodes)
	for _, node := range nodes {
		for v := 0; v < vnodes; v++ {
			points = append(points, point{hash: fnv32(fmt.Sprintf("%s#%d", node, v)), node: node})
		}
	}
	sort.Slice(points, func(i, j int) bool {
		if points[i].hash == points[j].hash {
			return points[i].node < points[j].node
		}
		return points[i].hash < points[j].hash
	})
	return &Ring{points: points, nodes: copied}
}

func fnv32(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// Get returns the primary node for key.
func (r *Ring) Get(key string) (string, error) {
	nodes, err := r.Distinct(key, 1)
	if err != nil {
		return "", err
	}
	return nodes[0], nil
}

// Distinct walks clockwise and returns n unique nodes.
func (r *Ring) Distinct(key string, n int) ([]string, error) {
	if n <= 0 {
		return nil, nil
	}
	if n > len(r.nodes) {
		return nil, fmt.Errorf("want %d nodes, have %d", n, len(r.nodes))
	}
	if len(r.points) == 0 {
		return nil, fmt.Errorf("empty ring")
	}
	h := fnv32(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if start == len(r.points) {
		start = 0
	}
	out := make([]string, 0, n)
	seen := make(map[string]bool, n)
	for step := 0; step < len(r.points) && len(out) < n; step++ {
		node := r.points[(start+step)%len(r.points)].node
		if !seen[node] {
			seen[node] = true
			out = append(out, node)
		}
	}
	if len(out) < n {
		return nil, fmt.Errorf("ring walk found %d of %d", len(out), n)
	}
	return out, nil
}

// Next returns the first node walking from key for which skip is false.
func (r *Ring) Next(key string, skip func(string) bool) (string, bool) {
	if len(r.points) == 0 {
		return "", false
	}
	if skip == nil {
		skip = func(string) bool { return false }
	}
	h := fnv32(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	for step := 0; step < len(r.points); step++ {
		node := r.points[(start+step)%len(r.points)].node
		if !skip(node) {
			return node, true
		}
	}
	return "", false
}
