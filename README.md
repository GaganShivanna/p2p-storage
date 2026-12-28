# Distributed P2P Storage System

A production-style distributed peer-to-peer storage and streaming system in Go,
inspired by GFS, IPFS, the Dropbox backend, and BitTorrent.

Content-addressable chunked storage, streaming transfers with O(1) memory,
3x replication, and a Kubernetes-native deployment story. See
[`CLAUDE.md`](./CLAUDE.md) for engineering rules and [`PROJECT_SPEC.md`](./PROJECT_SPEC.md)
for the full spec.

## Architecture

```mermaid
flowchart TB
    client["Client"] -->|"HTTP upload, download"| gateway
    subgraph cluster["Storage cluster"]
        gateway["Gateway<br/>splits files into chunks"]
        repair["Repair manager<br/>runs inside the gateway"]
        metadata["Metadata service<br/>peer registry, chunk index"]
        peers["Peers<br/>3 replicas of each chunk"]
        gateway -->|"gRPC chunk streams"| peers
        gateway -->|"who holds a chunk?"| metadata
        peers -->|"heartbeat every 5s"| metadata
        repair -->|"find missing replicas"| metadata
        repair -->|"copy peer to peer"| peers
    end
    peers --> disk[("Disk<br/>addressed by SHA-256")]
    cluster -.->|"/metrics"| monitoring["Prometheus<br/>and Grafana"]

    classDef own fill:#dbeafe,stroke:#2563eb,color:#0f172a
    classDef other fill:#f1f5f9,stroke:#64748b,color:#0f172a
    class gateway,repair,metadata,peers own
    class client,disk,monitoring other
    style cluster fill:transparent,stroke:#2563eb
```

Client-facing traffic is HTTP; peer-to-peer chunk transfer is multiplexed gRPC
streaming.

- **gateway** (`cmd/gateway`) — client-facing API; chunks uploads and reassembles downloads.
- **peer** (`cmd/peer`) — owns a `DiskStore`; serves chunk PUT/GET; heartbeats to metadata.
- **metadata** (`cmd/metadata`) — peer registry + chunk-to-peer index (in-memory for now; Redis/Postgres later).
- **internal/storage** — the content-addressable storage engine (the heart of the system).

### When a peer fails

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant M as Metadata
    participant P as Healthy peers
    Note over M: A peer misses its 15s heartbeat limit
    M->>M: Remove the dead peer
    C->>G: Download a file
    G->>M: Which peers hold each chunk?
    G->>P: Fetch it, trying the next replica on error
    P-->>C: File, streamed through the gateway
    loop Every 10s
        G->>M: Which chunks have too few replicas?
        G->>P: Copy them to another peer
        G->>M: Record the new replicas
    end
```

File manifests (which chunks make up a file) are held in the gateway's memory, so
a file can only be downloaded through the gateway process that accepted it, and
not after that process restarts. A durable manifest store is planned.

## Status

**Phase 1 (foundation) + Phase 2 (streaming) — working.** A 1 metadata + N peer
+ 1 gateway cluster stores and retrieves files end-to-end:

- SHA-256 content-addressable chunk storage with path sharding and dedup
- Peer registration + 5s heartbeats to the metadata service
- Gateway chunks uploads (1 MiB default), distributes them across peers, and
  reassembles them on download
- Prometheus metrics on every node

**Phase 2 — chunk transfer rides on gRPC streaming:**

- Peers expose a streaming `PeerService` (gRPC over HTTP/2)
- All payloads flow through `io.Pipe`/`io.Copy` bridges
  (`internal/streaming`) — **O(1) memory** regardless of chunk size, with
  backpressure propagating from disk back to the network sender
- The gateway holds one pooled gRPC connection per peer, so concurrent chunk
  transfers **multiplex** over a single TCP connection instead of one socket
  per chunk
- Mid-transfer cancellation via `context`

**Measured memory result** (`make bench`): streaming a 128 MiB transfer
allocates ~**0.03 MiB**, versus ~**730 MiB** for the buffered `io.ReadAll`
anti-pattern — O(1) vs O(N). Set `BENCH_SIZE_MB=1024` to validate the 1 GB case.

**Phase 3 — fault tolerance:**

- Each chunk is replicated across **3 peers** on upload (configurable
  `--replication`)
- **Read failover**: downloads try replicas in turn, so a dead holder is
  transparently skipped
- **Failure detection**: the metadata service evicts peers that miss their
  heartbeat TTL (15s), surfacing under-replicated chunks
- **Automatic repair**: a background manager streams fresh copies
  (peer→peer via `io.Pipe`) to restore the replication factor
- Peers re-announce their chunk inventory on startup, so replica locations
  survive restarts

**Measured recovery** (`make chaos`): with a 4-peer cluster at RF=3, killing a
peer is **detected at ~14s** and all chunks are **restored to 3 replicas ~18s
after the kill** — within the 30s target — while the file stays fully
downloadable throughout via failover.

**Phase 4 — Kubernetes:**

- Multi-stage **Dockerfile** (distroless, static Go binaries)
- **StatefulSet** peers with `volumeClaimTemplates` (1 GiB PVC each) + **headless Service** for stable DNS (`peer-0.p2p-peer-headless`, …)
- Metadata **Deployment**, gateway **Deployment** + **HPA** (CPU 70%, 1–5 replicas)
- **ConfigMap** for in-cluster `METADATA_ADDR` and replication factor
- Deploy with `make k8s-deploy` (see [`docs/k8s.md`](./docs/k8s.md))

**Phase 5 — observability (foundation):**

- Prometheus scrape config + **Grafana** dashboard (`monitoring/`)
- `make observability` — local Prom/Grafana stack (while cluster runs on host)
- [`docs/BENCHMARKS.md`](./docs/BENCHMARKS.md) — recorded bench/chaos numbers
- GitHub Actions CI (`go test`, `kubectl kustomize`)

React topology UI remains a stretch goal in `CLAUDE.md`.

## Requirements

- Go 1.25+
- `protoc` + `protoc-gen-go` / `protoc-gen-go-grpc` (only to regenerate stubs)
- **Kubernetes (Phase 4):** Docker, `kubectl`, and Minikube *or* Docker Desktop Kubernetes

## Quick start

```bash
# Run the whole cluster + an upload/download round-trip:
./scripts/run-local.sh
```

Or manually (note: macOS Control Center uses port 7000, so metadata uses 7100):

```bash
go build -o bin/metadata ./cmd/metadata
go build -o bin/peer ./cmd/peer
go build -o bin/gateway ./cmd/gateway

./bin/metadata --port 7100 &
./bin/peer --id peer-1 --port 8080 --grpc-port 8090 --metrics-port 9090 --metadata-addr http://localhost:7100 --data-dir ./data/peer-1 &
./bin/peer --id peer-2 --port 8081 --grpc-port 8091 --metrics-port 9093 --metadata-addr http://localhost:7100 --data-dir ./data/peer-2 &
./bin/gateway --port 8000 --metadata-addr http://localhost:7100 &

# Upload a file (returns {"file_id": "...", "chunk_hashes": [...]})
curl -X POST --data-binary @somefile http://localhost:8000/upload

# Download it back
curl http://localhost:8000/download/<file_id> -o roundtrip.bin
```

### Kubernetes

```bash
minikube start --cpus=4 --memory=8192
make k8s-deploy          # build image, apply manifests, smoke test
make k8s-delete          # tear down
```

Full details: [`docs/k8s.md`](./docs/k8s.md).

## HTTP API

### Gateway
| Method | Path                   | Description                          |
|--------|------------------------|--------------------------------------|
| POST   | `/upload`              | Stream a file in; returns a manifest |
| GET    | `/download/{fileID}`   | Stream the file back out             |
| GET    | `/healthz`             | Liveness                             |

### Peer
| Method | Path             | Description                                  |
|--------|------------------|----------------------------------------------|
| POST   | `/chunk`         | Store a chunk (body streamed); returns hash  |
| GET    | `/chunk/{hash}`  | Stream a chunk back                          |
| GET    | `/chunks`        | List held chunk hashes                       |
| GET    | `/healthz`       | Liveness                                     |

### Metadata
| Method | Path                                | Description                |
|--------|-------------------------------------|----------------------------|
| POST   | `/peers`                            | Register / heartbeat a peer|
| GET    | `/peers`                            | List healthy peers         |
| DELETE | `/peers/{id}`                       | Deregister a peer          |
| POST   | `/chunks/{hash}/peers/{peerID}`     | Record chunk placement     |
| GET    | `/chunks/{hash}/peers`              | Peers holding a chunk      |
| GET    | `/chunks`                           | All chunks + replica counts|

Every service also exposes Prometheus metrics on its `--metrics-port` at `/metrics`.

## Development

```bash
go test ./...        # run unit tests
go vet ./...         # static checks
```

Regenerate protobuf stubs after editing `proto/p2p.proto`:

```bash
protoc --go_out=. --go_opt=module=github.com/GaganShivanna/p2p-storage \
       --go-grpc_out=. --go-grpc_opt=module=github.com/GaganShivanna/p2p-storage \
       proto/p2p.proto
```

## Repository layout

See `CLAUDE.md` for the canonical structure. Implemented so far:

```
cmd/{gateway,peer,metadata}   service entrypoints
internal/storage              content-addressable chunk store + memory benchmark (+ tests)
internal/streaming            io.Pipe bridges: gRPC stream <-> io.Reader/Writer (+ tests)
internal/networking           gRPC PeerService server + multiplexing client pool + peer-to-peer copy (+ tests)
internal/replication          background repair manager (restores replication factor)
internal/metadata             peer/chunk registry + reaper + HTTP client (+ tests)
internal/metrics              Prometheus instrumentation
internal/httpx                shared HTTP/server helpers
proto/                        protobuf schema + generated Go stubs
scripts/run-local.sh          local cluster + round-trip demo
scripts/chaos-test.sh         kill a peer, verify <30s replica recovery
scripts/deploy-k8s.sh         build image + apply to cluster + smoke test
scripts/k8s-smoke-test.sh     upload/download via port-forward
k8s/                          namespace, configmap, services, statefulset, HPA
docs/k8s.md                   Kubernetes architecture and deploy guide
Dockerfile                    multi-binary distroless image
Makefile                      build / test / bench / run / chaos / k8s-*
```
