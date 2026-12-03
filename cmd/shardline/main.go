package main

import (
	"context"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"shardline/internal/chunk"
	"shardline/internal/cluster"
	"shardline/internal/meta"
	"shardline/internal/volume"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "chunk":
		err = chunkCmd(os.Args[2:])
	case "meta":
		err = metaCmd(os.Args[2:])
	case "demo":
		err = demoCmd(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, "usage: shardline <chunk|meta|demo> [flags]\n")
}

func chunkCmd(args []string) error {
	fs := flag.NewFlagSet("chunk", flag.ContinueOnError)
	dir := fs.String("dir", "", "data directory")
	addr := fs.String("addr", "127.0.0.1:0", "listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return fmt.Errorf("-dir is required")
	}
	srv := chunk.New(*dir)
	got, err := srv.Listen(*addr)
	if err != nil {
		return err
	}
	fmt.Println(got)
	_ = os.Stdout.Sync()
	waitSignal()
	return srv.Close()
}

func metaCmd(args []string) error {
	fs := flag.NewFlagSet("meta", flag.ContinueOnError)
	id := fs.String("id", "", "raft server id")
	bind := fs.String("bind", "127.0.0.1:0", "raft bind address")
	peersFlag := fs.String("peers", "", "id@host:port,id@host:port")
	bootstrap := fs.Bool("bootstrap", false, "bootstrap a new cluster")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" {
		return fmt.Errorf("-id is required")
	}
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		return err
	}
	node, err := meta.Open(*id, *bind, peers, *bootstrap)
	if err != nil {
		return err
	}
	if err := node.Block(); err != nil {
		return err
	}
	fmt.Printf("meta %s serving at %s\n", *id, node.Addr())
	waitSignal()
	return nil
}

func demoCmd(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	sizeFlag := fs.String("size", "1MB", "object size")
	if err := fs.Parse(args); err != nil {
		return err
	}
	size, err := volume.ParseSize(*sizeFlag)
	if err != nil {
		return err
	}
	ctx := context.Background()
	group, err := cluster.Start(ctx, cluster.Options{})
	if err != nil {
		return err
	}
	defer group.Close()
	sum := crc32.NewIEEE()
	if _, err := group.Store.Put(ctx, "demo", io.TeeReader(&volume.Reader{N: size}, sum)); err != nil {
		return err
	}
	if err := group.Wipe(group.IDs[:3]); err != nil {
		return err
	}
	rc, object, err := group.Store.Open(ctx, "demo")
	if err != nil {
		return err
	}
	defer rc.Close()
	got := crc32.NewIEEE()
	n, err := io.Copy(got, rc)
	if err != nil {
		return err
	}
	if n != size || got.Sum32() != sum.Sum32() || object.Checksum != sum.Sum32() {
		return fmt.Errorf("read after three failures did not match")
	}
	fmt.Printf("read %d bytes after 3 chunk-server failures checksum=%08x\n", n, got.Sum32())
	return nil
}

func parsePeers(raw string) ([]meta.Peer, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("-peers is required")
	}
	var peers []meta.Peer
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		id, addr, ok := strings.Cut(part, "@")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("bad peer %q", part)
		}
		peers = append(peers, meta.Peer{ID: id, Addr: addr})
	}
	return peers, nil
}

func waitSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
}
