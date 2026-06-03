# PROJECT_SPEC.md — Distributed P2P Storage System

## What to build first (Day 1 prompt for Cursor)

Paste this into Cursor to get started:

```
Build the foundational skeleton for a distributed P2P storage system in Go.
Follow the repository structure in CLAUDE.md exactly.

Start with:
1. /cmd/peer/main.go — peer node entrypoint with CLI flags: --id, --port, --metadata-addr, --data-dir
2. /cmd/gateway/main.go — API gateway entrypoint with HTTP server on configurable port
3. /cmd/metadata/main.go — metadata service entrypoint
4. /internal/storage/store.go — chunk store interface + disk implementation
5. /internal/storage/chunk.go — Chunk struct, SHA-256 hashing, path sharding logic
6. /proto/p2p.proto — Protobuf definitions for PeerInfo, ChunkMeta, TransferRequest, TransferResponse

Rules:
- Use Go modules (go mod init github.com/GaganShivanna/p2p-storage)
- All services use structured logging (log/slog)
- Use context.Context on all network and IO operations
- Storage engine must use io.Pipe — never ioutil.ReadAll on transfer path
- Add GoDoc comments on all exported symbols
```

---

## Key interfaces to define upfront

### Storage Engine
```go
type ChunkStore interface {
    Write(ctx context.Context, hash string, r io.Reader) error
    Read(ctx context.Context, hash string, w io.Writer) error
    Has(hash string) bool
    Delete(hash string) error
    List() ([]string, error)
}
```

### Peer Transport
```go
type Transport interface {
    Listen(addr string) error
    Dial(addr string) (net.Conn, error)
    Accept() (<-chan net.Conn, error)
    Close() error
}
```

### Metadata Service
```go
type MetadataStore interface {
    RegisterPeer(peer PeerInfo) error
    GetPeersForChunk(hash string) ([]PeerInfo, error)
    RecordChunk(hash string, peerID string) error
    RemovePeer(peerID string) error
    HealthyPeers() ([]PeerInfo, error)
}
```

---

## Protobuf schema (start here)
```proto
syntax = "proto3";
package p2p;

message PeerInfo {
  string id = 1;
  string addr = 2;
  int64 available_bytes = 3;
  int64 last_heartbeat = 4;
}

message ChunkMeta {
  string hash = 1;
  int64 size = 2;
  repeated string peer_ids = 3;
  int32 replication_count = 4;
}

message TransferRequest {
  string chunk_hash = 1;
  string requester_peer_id = 2;
}

message TransferResponse {
  string chunk_hash = 1;
  bool found = 2;
  bytes data = 3; // only for small chunks — use streaming RPC for large
}

message UploadRequest {
  string filename = 1;
  int64 total_size = 2;
}

message UploadResponse {
  string file_id = 1;
  repeated string chunk_hashes = 2;
}

service PeerService {
  rpc Heartbeat(PeerInfo) returns (PeerInfo);
  rpc GetChunk(TransferRequest) returns (stream TransferResponse);
  rpc StoreChunk(stream TransferRequest) returns (ChunkMeta);
}

service GatewayService {
  rpc Upload(stream UploadRequest) returns (UploadResponse);
  rpc Download(UploadResponse) returns (stream TransferResponse);
}
```

---

## Path sharding logic (implement this exactly)
```go
// ChunkPath returns the disk path for a given chunk hash.
// Shards by first 4 hex chars to avoid filesystem hotspots.
// Example: abc123... -> /data/ab/c1/abc123...
func ChunkPath(dataDir, hash string) string {
    return filepath.Join(dataDir, hash[0:2], hash[2:4], hash)
}
```

---

## io.Pipe streaming pattern (use this everywhere)
```go
// StreamChunk streams a chunk from disk to a writer without loading it into memory.
// Memory usage is O(1) regardless of chunk size.
func (s *DiskStore) Read(ctx context.Context, hash string, w io.Writer) error {
    path := ChunkPath(s.dataDir, hash)
    f, err := os.Open(path)
    if err != nil {
        return fmt.Errorf("chunk %s not found: %w", hash, err)
    }
    defer f.Close()

    // io.Copy uses a 32KB internal buffer — never loads full file
    _, err = io.Copy(w, f)
    return err
}

// WriteChunk streams incoming data to disk via io.Pipe.
func (s *DiskStore) Write(ctx context.Context, hash string, r io.Reader) error {
    path := ChunkPath(s.dataDir, hash)
    if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
        return err
    }
    f, err := os.Create(path)
    if err != nil {
        return err
    }
    defer f.Close()

    pr, pw := io.Pipe()
    errCh := make(chan error, 1)

    go func() {
        _, err := io.Copy(pw, r)
        pw.CloseWithError(err)
        errCh <- err
    }()

    if _, err := io.Copy(f, pr); err != nil {
        return err
    }
    return <-errCh
}
```

---

## Heartbeat + peer health (Phase 3 pattern)
```go
// StartHeartbeat sends heartbeats to the metadata service every 5 seconds.
// If 3 consecutive heartbeats fail, peer is marked dead and replica repair triggers.
func (p *Peer) StartHeartbeat(ctx context.Context) {
    ticker := time.NewTicker(5 * time.Second)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            if err := p.metadata.RegisterPeer(p.info); err != nil {
                p.consecutiveFailures++
                if p.consecutiveFailures >= 3 {
                    log.Error("heartbeat failed — peer may be isolated", "peer_id", p.info.ID)
                }
            } else {
                p.consecutiveFailures = 0
            }
        }
    }
}
```

---

## Prometheus instrumentation (add from Day 1)
```go
var (
    throughputBytes = promauto.NewCounterVec(prometheus.CounterOpts{
        Name: "p2p_throughput_bytes_total",
        Help: "Total bytes transferred",
    }, []string{"direction", "peer_id"})

    transferLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "p2p_transfer_latency_seconds",
        Help:    "Transfer latency in seconds",
        Buckets: prometheus.DefBuckets,
    }, []string{"direction"})

    activePeers = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "p2p_active_peers",
        Help: "Number of currently healthy peers",
    })

    failedTransfers = promauto.NewCounterVec(prometheus.CounterOpts{
        Name: "p2p_failed_transfers_total",
        Help: "Total failed transfer attempts",
    }, []string{"reason"})
)
```

---

## Kubernetes manifests skeleton (Phase 4)

### StatefulSet for peer nodes
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: p2p-peer
spec:
  serviceName: p2p-peer-headless
  replicas: 3
  selector:
    matchLabels:
      app: p2p-peer
  template:
    metadata:
      labels:
        app: p2p-peer
    spec:
      containers:
      - name: peer
        image: gaganshivanna/p2p-peer:latest
        ports:
        - containerPort: 8080  # HTTP/gRPC
        - containerPort: 9090  # Prometheus metrics
        env:
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: METADATA_ADDR
          value: "p2p-metadata:6379"
        volumeMounts:
        - name: data
          mountPath: /data
  volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      accessModes: ["ReadWriteOnce"]
      resources:
        requests:
          storage: 10Gi
```

### Headless Service for peer discovery
```yaml
apiVersion: v1
kind: Service
metadata:
  name: p2p-peer-headless
spec:
  clusterIP: None  # headless — returns pod IPs directly
  selector:
    app: p2p-peer
  ports:
  - port: 8080
    name: grpc
```

---

## Benchmark script template
```bash
#!/bin/bash
# scripts/benchmark.sh — run after Phase 4 is complete

echo "=== Throughput test ==="
dd if=/dev/urandom bs=1M count=1000 | \
  curl -s -X POST http://localhost:8080/upload \
  --data-binary @- -w "\nTime: %{time_total}s\nSpeed: %{speed_upload} bytes/s\n"

echo "=== Memory baseline (before transfer) ==="
curl -s http://localhost:9090/metrics | grep process_resident_memory

echo "=== Concurrent streams test ==="
for i in {1..10}; do
  dd if=/dev/urandom bs=1M count=100 | \
    curl -s -X POST http://localhost:8080/upload --data-binary @- &
done
wait
echo "All 10 concurrent transfers complete"

echo "=== Chaos test: kill peer-1 ==="
kubectl delete pod p2p-peer-1
echo "Waiting 30s for replica recovery..."
sleep 30
curl -s http://localhost:8080/health | jq '.replication_status'
```

---

## Resume bullets to fill in after benchmarking
Once you have real numbers, use these templates:

**Bullet 1 — Architecture**
> Engineered a distributed P2P storage system in Go inspired by GFS and IPFS, implementing SHA-256 content-addressable chunked storage with deterministic path sharding, 3x replication, and NDCG peer discovery across a [X]-node GKE cluster achieving [X] MB/s sustained throughput.

**Bullet 2 — Streaming**
> Refactored storage engine from in-memory buffering to io.Pipe streaming pipeline, reducing memory complexity from O(N) to O(1) and enabling 1GB+ transfers on low-memory GKE pods without OOM failures; eliminated head-of-line blocking via multiplexed TCP with concurrent metadata queries and mid-transfer stream cancellation.

**Bullet 3 — Infrastructure + Reliability**
> Deployed production Kubernetes infrastructure using StatefulSets, Headless Services, and PVCs for stable peer identity and fault-tolerant storage recovery; instrumented with Prometheus and Grafana, achieving [X]ms p95 transfer latency and [X]-second replica restoration time under simulated node failure.
