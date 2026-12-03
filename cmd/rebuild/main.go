package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"shardline/internal/volume"
)

func main() {
	sizeFlag := flag.String("size", "64MB", "volume size, for example 10GB")
	flag.Parse()
	size, err := volume.ParseSize(*sizeFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := volume.Recover(context.Background(), size); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("rebuilt %d bytes after a double chunk-server failure\n", size)
}
