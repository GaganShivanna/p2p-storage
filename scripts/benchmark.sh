#!/usr/bin/env bash
# benchmark.sh — record throughput and latency samples (run with gateway on :8000).
set -euo pipefail

GW="${GW:-http://localhost:8000}"
SIZE_MB="${SIZE_MB:-100}"

echo "=== Throughput test (${SIZE_MB} MiB upload) ==="
dd if=/dev/urandom of=/tmp/p2p-bench.bin bs=1m count="$SIZE_MB" 2>/dev/null
curl -s -o /tmp/p2p-bench-resp.json -w "\nHTTP %{http_code}\nTime total: %{time_total}s\nSpeed upload: %{speed_upload} bytes/s\n" \
  -X POST --data-binary @/tmp/p2p-bench.bin "${GW}/upload"

echo ""
echo "=== Memory (peer metrics, if peer-1 metrics on :9090) ==="
curl -s http://localhost:9090/metrics 2>/dev/null | grep -E '^process_resident_memory_bytes|^go_memstats_heap_inuse_bytes' | head -5 || echo "(start a peer with --metrics-port 9090 to scrape)"

echo ""
echo "=== Concurrent uploads (10 x 10 MiB) ==="
for i in $(seq 1 10); do
  dd if=/dev/urandom bs=1m count=10 2>/dev/null | \
    curl -s -X POST --data-binary @- "${GW}/upload" -o /dev/null &
done
wait
echo "All 10 concurrent uploads finished"

rm -f /tmp/p2p-bench.bin /tmp/p2p-bench-resp.json
