# Benchmark results

Recorded on local macOS (darwin/arm64, Go 1.25). Re-run and update before resume/interviews.

## Memory: streaming vs buffered (`make bench`)

| Metric | Value |
|--------|-------|
| Transfer size | 128 MiB |
| Streaming path (`io.Copy` / `WriteAuto`) | **0.03 MiB** allocated |
| Buffered path (`io.ReadAll`) | **733.61 MiB** allocated |
| Conclusion | O(1) vs O(N) memory |

To validate 1 GB: `BENCH_SIZE_MB=1024 make bench`

## Fault tolerance (`make chaos`)

| Metric | Value |
|--------|-------|
| Cluster | 4 peers, replication factor 3 |
| Upload size | 8 MiB |
| Read after kill | Immediate (failover OK) |
| Under-replication detected | ~15s (heartbeat TTL) |
| Full replica restoration | ~18–19s after node kill |
| SLO target | < 30s |

## End-to-end (`make run`)

| Metric | Value |
|--------|-------|
| Upload/download | 5 MiB round-trip identical |

## Throughput (TODO — fill after `scripts/benchmark.sh`)

| Metric | Target (CLAUDE.md) | Measured |
|--------|---------------------|----------|
| Sustained throughput (3 nodes) | > 200 MB/s local | _TBD_ |
| Upload latency p95 (10 MB chunk) | < 500 ms | _TBD_ |
| Concurrent streams | 10+ | _TBD_ |

## How to reproduce

```bash
make bench
make chaos
make run
# Optional observability while transferring:
docker compose -f monitoring/docker-compose.yml up -d
```
