# Shardline

A distributed object store. Metadata is a three-node Raft group. Object bytes are striped with 6+3 Reed-Solomon coding (1.5× storage) and placed with consistent hashing. Reads succeed through any three chunk-server failures.

## Test

```sh
go test ./...
```

The fault-injection test builds `cmd/shardline`, starts nine chunk-server processes, kills three of them, and checks the object bytes. `TestRecoverSmallVolume` wipes two chunk servers, rebuilds the volume, and checks the checksum.

Postgres access-log tests run when `TEST_DATABASE_URL` is set. `docker compose up -d` starts a database on localhost:5432 (`shardline` / `shardline`).

## 10 GB rebuild

`cmd/rebuild` uses the same path as the unit test. A 10 GB volume needs about 15 GB of temporary chunk files.

```sh
go run ./cmd/rebuild -size 10GB
```

`go run ./cmd/shardline demo -size 1MB` writes an object, stops three chunk servers, and reads it back.

## Deploy

Kubernetes manifests are in `deploy/k8s` (3 metadata replicas, 9 chunk servers). `deploy/ansible/playbook.yml` installs the binary and a systemd unit. `Jenkinsfile` runs the test suite and the fault-injection tests on every build.
