package cluster

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"shardline/internal/chunk"
	"shardline/internal/meta"
	"shardline/internal/placement"
	"shardline/internal/store"
)

// Options controls a local cluster.
type Options struct {
	Dir        string
	Chunks     int
	MetaNodes  int
	StripeSize int
}

// Cluster is an in-process or subprocess shardline deployment.
type Cluster struct {
	Meta    *meta.Cluster
	Store   *store.Store
	IDs     []string
	Dirs    []string
	Root    string
	owned   bool
	stop    []func() error
}

// Start runs chunk servers in-process and a Raft metadata group.
func Start(ctx context.Context, opt Options) (*Cluster, error) {
	return start(ctx, opt, "")
}

// StartProcesses runs cmd/shardline chunk subprocesses.
func StartProcesses(ctx context.Context, bin string, opt Options) (*Cluster, error) {
	return start(ctx, opt, bin)
}

func start(ctx context.Context, opt Options, bin string) (*Cluster, error) {
	if opt.Chunks <= 0 {
		opt.Chunks = 9
	}
	if opt.MetaNodes <= 0 {
		opt.MetaNodes = 3
	}
	if opt.StripeSize <= 0 {
		opt.StripeSize = 1 << 20
	}
	owned := false
	if opt.Dir == "" {
		dir, err := os.MkdirTemp("", "shardline")
		if err != nil {
			return nil, err
		}
		opt.Dir = dir
		owned = true
	}
	c := &Cluster{Root: opt.Dir, owned: owned}
	fail := func(err error) (*Cluster, error) {
		c.Close()
		return nil, err
	}
	ids := make([]string, 0, opt.Chunks)
	nodes := map[string]string{}
	for i := 0; i < opt.Chunks; i++ {
		id := fmt.Sprintf("chunk-%d", i)
		dir := filepath.Join(opt.Dir, id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fail(err)
		}
		var addr string
		var stop func() error
		if bin == "" {
			srv := chunk.New(dir)
			got, err := srv.Listen("127.0.0.1:0")
			if err != nil {
				return fail(err)
			}
			addr = got
			stop = srv.Close
		} else {
			proc, got, err := spawnChunk(ctx, bin, dir)
			if err != nil {
				return fail(err)
			}
			addr = got
			stop = func() error {
				if proc.Process != nil {
					_ = proc.Process.Kill()
				}
				_ = proc.Wait()
				return nil
			}
		}
		ids = append(ids, id)
		c.IDs = append(c.IDs, id)
		c.Dirs = append(c.Dirs, dir)
		c.stop = append(c.stop, stop)
		nodes[id] = "http://" + addr
	}
	metaCluster, err := meta.Start(opt.MetaNodes)
	if err != nil {
		return fail(err)
	}
	c.Meta = metaCluster
	c.Store = store.New(metaCluster, placement.New(ids, 128), nodes, opt.StripeSize)
	return c, nil
}

// Close stops chunk servers and Raft.
func (c *Cluster) Close() {
	if c == nil {
		return
	}
	for i := len(c.stop) - 1; i >= 0; i-- {
		if c.stop[i] != nil {
			_ = c.stop[i]()
			c.stop[i] = nil
		}
	}
	if c.Meta != nil {
		c.Meta.Close()
		c.Meta = nil
	}
	if c.owned && c.Root != "" {
		_ = os.RemoveAll(c.Root)
		c.owned = false
	}
}

// Wipe stops the named chunk servers and deletes their data.
func (c *Cluster) Wipe(ids []string) error {
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	for i, id := range c.IDs {
		if !want[id] {
			continue
		}
		if c.stop[i] != nil {
			if err := c.stop[i](); err != nil {
				return err
			}
			c.stop[i] = nil
		}
		if err := os.RemoveAll(c.Dirs[i]); err != nil {
			return err
		}
	}
	return nil
}

func spawnChunk(ctx context.Context, bin, dir string) (*exec.Cmd, string, error) {
	cmd := exec.CommandContext(ctx, bin, "chunk", "-dir", dir, "-addr", "127.0.0.1:0")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", err
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, "", err
	}
	type result struct {
		addr string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		buf := make([]byte, 0, 64)
		tmp := make([]byte, 1)
		for {
			n, err := stdout.Read(tmp)
			if n == 1 {
				if tmp[0] == '\n' {
					done <- result{addr: string(buf)}
					return
				}
				buf = append(buf, tmp[0])
			}
			if err != nil {
				if err == io.EOF && len(buf) > 0 {
					done <- result{addr: string(buf)}
					return
				}
				done <- result{err: err}
				return
			}
		}
	}()
	select {
	case got := <-done:
		if got.err != nil || got.addr == "" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			if got.err == nil {
				got.err = fmt.Errorf("empty address")
			}
			return nil, "", fmt.Errorf("chunkserver %s: %w", dir, got.err)
		}
		return cmd, got.addr, nil
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, "", fmt.Errorf("chunkserver %s: timed out", dir)
	}
}
