# Shardline

An object store with a three-node Raft group for metadata and 6+3 Reed-Solomon for bytes. A put streams the body in 1 MiB stripes, so a large volume is not held in memory. Each stripe is split into 6 data shards and 3 parity shards (storage overhead exactly 9/6 = 1.5), placed on a consistent-hash ring, and committed as a record of key, generation, checksum, and stripe map. Only the leader writes. A get reconstructs a stripe from any 6 of its 9 shards.

```mermaid
flowchart LR
  put[Put] --> stripe[1 MiB stripe]
  stripe --> rs[Reed-Solomon 6+3]
  rs --> ring[Consistent hash]
  ring --> chunks[Chunk servers]
  stripe --> raft[Raft metadata]
```

`go test ./...` starts the cluster on localhost. One test writes an object, kills three chunk-server processes, and reads the bytes back. Another wipes two servers, rebuilds the missing shards onto healthy nodes, and checks the checksum. Adding a node to the ring moves about `1/n` of the keys.

## A larger volume

`cmd/rebuild` is the same path as the unit test. The test uses 128 KiB. A 10 GB run needs about 15 GB of temporary chunk files.

```sh
go run ./cmd/rebuild -size 10GB
```

`go run ./cmd/shardline demo -size 1MB` writes an object, stops three chunk servers, and reads it back.

## Access logs

`internal/analytics` writes key, op, bytes, latency, node, and status to Postgres and can rank keys by bytes. The test skips unless `TEST_DATABASE_URL` is set.

```sh
docker compose up -d
export TEST_DATABASE_URL=postgres://shardline:shardline@localhost:5432/shardline
go test ./internal/analytics
```

## Build

```sh
go test ./...
```

Kubernetes manifests in `deploy/k8s` describe 3 metadata replicas and 9 chunk servers. `deploy/ansible/playbook.yml` installs the binary and a systemd unit. `Jenkinsfile` runs the suite, including the process fault injection, on every build.

## Layout

- `internal/store/store.go` — stripe, place, read, rebuild
- `internal/erasure/rs.go` — 6+3 Reed-Solomon
- `internal/placement/ring.go` — consistent-hash ring
- `internal/meta/cluster.go` — three-node Raft group
- `internal/volume/rebuild.go` — double failure and checksum
