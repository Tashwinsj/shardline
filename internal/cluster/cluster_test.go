package cluster

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestReadSurvivesThreeChunkFailures(t *testing.T) {
	ctx := context.Background()
	group, err := Start(ctx, Options{StripeSize: 1024, Chunks: 9})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	payload := bytes.Repeat([]byte("three-failures"), 300)
	if _, err := group.Store.Put(ctx, "obj", bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if err := group.Wipe(group.IDs[:3]); err != nil {
		t.Fatal(err)
	}
	got, err := group.Store.ReadAll(ctx, "obj")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("object bytes changed after three chunk-server failures")
	}
}

func TestFaultInjection(t *testing.T) {
	root := moduleRoot(t)
	bin := filepath.Join(t.TempDir(), "shardline")
	build := exec.Command("go", "build", "-o", bin, "./cmd/shardline")
	build.Dir = root
	out, err := build.CombinedOutput()
	if err != nil {
		t.Fatalf("build shardline: %v\n%s", err, out)
	}
	ctx := context.Background()
	group, err := StartProcesses(ctx, bin, Options{StripeSize: 32 << 10, Chunks: 9})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	payload := bytes.Repeat([]byte("process-kill"), 5000)
	if _, err := group.Store.Put(ctx, "obj", bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if err := group.Wipe(group.IDs[:3]); err != nil {
		t.Fatal(err)
	}
	got, err := group.Store.ReadAll(ctx, "obj")
	if err != nil {
		t.Fatalf("read after killing chunk servers: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("object bytes changed after killing three chunk-server processes")
	}
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}
