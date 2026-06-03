# CLAUDE.md — Distributed P2P Storage System

## Project Identity
You are helping build a **production-style distributed peer-to-peer storage and streaming system** in Go.
This project is inspired by GFS, IPFS, Dropbox backend, and BitTorrent.
The goal is a resume-grade systems engineering project targeting Google SWE and Meta SWE FTE roles.

---

## Tech Stack (strict — do not deviate without asking)
- **Language:** Go (primary — all backend, networking, storage)
- **Networking:** raw TCP sockets, gRPC, Protobuf
- **Storage/Metadata:** Redis, PostgreSQL
- **Infrastructure:** Docker, Kubernetes (GKE or Minikube), Helm (optional)
- **Observability:** Prometheus, Grafana
- **CI/CD:** GitHub Actions, Docker Hub
- **Dashboard (Phase 5 only):** React + D3.js

---

## Architecture Overview
```
Client
  ↓
Gateway / API Node
  ↓
Metadata Service  (Redis + PostgreSQL)
  ↓
Distributed Peer Nodes  (Go storage engine)
  ↓
Persistent Storage  (chunked, content-addressable)
```

Each peer node:
- Stores file chunks (SHA-256 content-addressable)
- Participates in distributed routing
- Streams chunks to other peers via io.Pipe
- Maintains peer health via heartbeat
- Participates in 3x replication

---

## Core Engineering Rules

### 1. Streaming — ALWAYS use io.Pipe
- Never buffer entire files in memory
- All file transfers must use `io.Pipe` for O(1) memory complexity
- Target: 1GB+ transfers on low-memory pods without OOM
- No `ioutil.ReadAll` or full-file buffering anywhere in the transfer path

### 2. Networking
- Use multiplexed TCP streams — never one connection per chunk
- Implement concurrent metadata queries alongside data transfer
- Support mid-transfer stream cancellation
- Handle backpressure explicitly — do not drop or silently stall

### 3. Storage Engine
- All storage is content-addressable (SHA-256 hash = chunk ID)
- Use deterministic path sharding: `/<hash[0:2]>/<hash[2:4]>/<hash>`
- Implement deduplication at the chunk level
- Chunk size: 1MB default, configurable

### 4. Replication
- Replication factor: 3x minimum
- On node failure: trigger replica repair job automatically
- Implement quorum-aware reads (majority must respond)
- Track replication status in metadata service

### 5. Kubernetes
- Use StatefulSets (NOT Deployments) for peer nodes — stable identity matters
- Use Headless Services for internal DNS-based peer discovery
- Each peer gets a Persistent Volume Claim
- Implement Horizontal Pod Autoscaling on gateway node

### 6. Observability (instrument from Day 1)
Expose these Prometheus metrics on every node:
- `p2p_throughput_bytes_total`
- `p2p_transfer_latency_seconds` (histogram)
- `p2p_active_peers`
- `p2p_replication_status` (gauge per chunk)
- `p2p_memory_usage_bytes`
- `p2p_failed_transfers_total`

### 7. Error Handling
- All network errors must be retried with exponential backoff (max 3 attempts)
- Failed chunk transfers must be logged with chunk ID, peer ID, and error type
- Node failure must not cause data loss — replica recovery must trigger within 30s

### 8. Code Quality
- Every exported function must have a GoDoc comment
- All structs must have JSON tags if they cross service boundaries
- Use `context.Context` for all cancellable operations
- No goroutine leaks — every goroutine must have a defined exit condition
- Write table-driven unit tests for all core logic (storage, hashing, sharding)

---

## Repository Structure
```
/cmd
  /gateway          # API gateway entrypoint
  /peer             # Peer node entrypoint
  /metadata         # Metadata service entrypoint
/internal
  /storage          # Chunk storage engine
  /streaming        # io.Pipe streaming pipeline
  /networking       # TCP multiplexing, peer discovery
  /replication      # Replication manager, repair jobs
  /metadata         # Chunk mapping, peer registry
/proto              # Protobuf definitions
/k8s                # Kubernetes manifests
  /statefulsets
  /services
  /pvcs
  /configmaps
  /hpa
/monitoring         # Prometheus config, Grafana dashboards
/dashboard          # React + D3.js UI (Phase 5 only)
/scripts            # Build, deploy, benchmark scripts
/docs               # Architecture diagrams, ADRs
```

---

## Development Phases

### Phase 1 — Basic Distributed Storage (Week 1)
**Goal:** Working multi-node file transfer system
- [ ] TCP peer-to-peer communication
- [ ] Chunk upload and download
- [ ] SHA-256 content-addressable storage
- [ ] Path sharding
- [ ] Peer registration with metadata service
- [ ] Basic chunk metadata tracking

**Done when:** 3 nodes can store and retrieve a 100MB file correctly.

### Phase 2 — Streaming Optimization (Week 2)
**Goal:** Efficient large-file streaming without OOM
- [ ] Replace buffered reads with io.Pipe pipeline
- [ ] Chunked transfer with backpressure
- [ ] Multiplexed TCP streams
- [ ] Mid-transfer cancellation via context
- [ ] Memory benchmark: before vs after io.Pipe

**Done when:** 1GB file transfers without memory spike above 50MB per node.

### Phase 3 — Fault Tolerance (Week 3 first half)
**Goal:** Reliable distributed storage under node failure
- [ ] 3x chunk replication across peers
- [ ] Heartbeat health checks (every 5s)
- [ ] Node failure detection and replica repair
- [ ] Automatic failover for reads
- [ ] Chaos test: kill node mid-transfer, measure recovery time

**Done when:** Kill any 1 of 3 nodes — data still fully accessible within 30s.

### Phase 4 — Kubernetes Deployment (Week 3 second half)
**Goal:** Production-style orchestration
- [ ] Dockerize all services
- [ ] StatefulSets for peer nodes
- [ ] Headless Services for DNS discovery
- [ ] PVCs for persistent storage
- [ ] HPA on gateway
- [ ] ConfigMaps for env config
- [ ] Deploy to Minikube (local) or GKE

**Done when:** Full system runs on K8s, survives pod restart without data loss.

### Phase 5 — Observability (Week 4)
**Goal:** Production engineering maturity
- [ ] Prometheus metrics on all nodes
- [ ] Grafana dashboards: throughput, latency, peer health, replication status
- [ ] Run full benchmark suite and record results
- [ ] React dashboard with peer topology graph (stretch)

**Done when:** Can demo live metrics during a transfer and show the graphs.

---

## Benchmarks You MUST Record
These numbers go directly into resume bullets. Measure and document all of them:

| Metric | How to measure | Target |
|--------|---------------|--------|
| Throughput | MB/s sustained at 3 nodes | > 200 MB/s local |
| Upload latency p95 | Prometheus histogram | < 500ms for 10MB chunk |
| Memory per node (before io.Pipe) | pprof heap | Baseline |
| Memory per node (after io.Pipe) | pprof heap | < 50MB for 1GB transfer |
| Concurrent streams | Load test | 10+ simultaneous transfers |
| Replica recovery time | Chaos test | < 30s after node kill |
| Failed transfer retry success | Fault injection | > 95% |

---

## Stretch Goals (implement after Phase 4 if time allows)
These are very high signal for Google interviews:
- **Raft leader election** for metadata service consensus
- **Consistent hashing ring** for peer-to-chunk assignment
- **Erasure coding** instead of 3x replication (space-efficient)
- **Zero-copy networking** via `sendfile` syscall
- **TLS encryption** on all peer connections
- **Adaptive chunk sizing** based on network conditions
- **Distributed garbage collection** for orphaned chunks

---

## Interview Questions You Must Be Able to Answer
Before marking any phase complete, make sure you can answer these without hesitation:

**Networking**
- Why TCP over UDP for this system?
- How does backpressure propagate through io.Pipe?
- Why multiplex streams instead of one connection per chunk?

**Distributed Systems**
- How is peer discovery handled at startup and dynamically?
- What consistency model does the replication use?
- What happens if the metadata service goes down during a transfer?

**Kubernetes**
- Why StatefulSets over Deployments for peer nodes?
- How do pods discover each other via Headless Services?
- What happens to data on pod restart with vs without PVCs?

**Storage**
- Why content-addressable storage over filename-based?
- How does path sharding prevent filesystem hotspots?
- How do you avoid OOM on large file transfers?

---

## What NOT to do
- Do not use Python anywhere in the core system
- Do not buffer full files in memory at any point in the transfer path
- Do not use Deployments for stateful peer nodes
- Do not skip benchmarking — numbers are mandatory for resume bullets
- Do not treat this as an academic exercise — every decision needs a production rationale
