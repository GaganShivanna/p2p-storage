#!/usr/bin/env bash
# chaos-test.sh — Phase 3 fault-tolerance demo.
#
# Brings up metadata + 4 peers + gateway (replication factor 3), uploads a file,
# kills a peer, and verifies:
#   1. the file is still fully downloadable immediately (read failover), and
#   2. the background repair loop restores every chunk to 3 replicas, measuring
#      how long recovery takes (target: < 30s).
#
# macOS note: Control Center squats on :7000, so metadata uses :7100.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

MD_PORT=7100
MD="http://localhost:${MD_PORT}"
GW="http://localhost:8000"
RF=3
RECOVERY_BUDGET=30
RUN_DIR="$(mktemp -d)"
PIDS=()
PEER1_PID=""

cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
  rm -rf "$RUN_DIR"
}
trap cleanup EXIT

min_replica_count() {
  curl -s "${MD}/chunks" | grep -o '"replica_count":[0-9]*' | grep -o '[0-9]*' | sort -n | head -1
}

echo "== building =="
go build -o bin/metadata ./cmd/metadata
go build -o bin/peer ./cmd/peer
go build -o bin/gateway ./cmd/gateway

echo "== starting cluster (4 peers, RF=${RF}) =="
./bin/metadata --port "$MD_PORT" --metrics-port 9092 >"$RUN_DIR/metadata.log" 2>&1 & PIDS+=($!)
sleep 0.6
for i in 1 2 3 4; do
  http=$((8079 + i)); grpc=$((8089 + i)); met=$((9095 + i))
  ./bin/peer --id "peer-$i" --port "$http" --grpc-port "$grpc" --metrics-port "$met" \
    --metadata-addr "$MD" --data-dir "$RUN_DIR/data$i" >"$RUN_DIR/peer$i.log" 2>&1 &
  pid=$!; PIDS+=($pid)
  if [ "$i" -eq 1 ]; then PEER1_PID=$pid; fi
done
./bin/gateway --port 8000 --metrics-port 9091 --metadata-addr "$MD" \
  --replication "$RF" --repair-interval 5s >"$RUN_DIR/gateway.log" 2>&1 & PIDS+=($!)
sleep 1.5

echo "== healthy peers =="
curl -s "${MD}/peers" | grep -o '"id":"[^"]*"' | tr '\n' ' '; echo

echo "== upload 8MB =="
dd if=/dev/urandom of="$RUN_DIR/in.bin" bs=1m count=8 2>/dev/null
RESP="$(curl -s -X POST --data-binary @"$RUN_DIR/in.bin" "${GW}/upload")"
FID="$(echo "$RESP" | sed -n 's/.*"file_id":"\([^"]*\)".*/\1/p')"
echo "file_id=$FID; initial min replica count = $(min_replica_count)"

echo "== CHAOS: killing peer-1 =="
kill -9 "$PEER1_PID" 2>/dev/null || true

echo "== verify file still downloads (read failover) =="
curl -s "${GW}/download/${FID}" -o "$RUN_DIR/out_failover.bin"
if cmp -s "$RUN_DIR/in.bin" "$RUN_DIR/out_failover.bin"; then
  echo "  OK: file fully readable immediately after node loss"
else
  echo "  FAIL: download mismatch after node loss"; exit 1
fi

echo "== waiting for failure detection + replica repair (budget ${RECOVERY_BUDGET}s) =="
start=$(date +%s)
detected=0
while true; do
  min="$(min_replica_count)"
  elapsed=$(( $(date +%s) - start ))
  # Phase 1: the metadata service must first notice the lost replica
  # (the dead peer falls out of its health TTL), dropping a chunk below RF.
  if [ "$detected" -eq 0 ] && [ "${min:-0}" -lt "$RF" ]; then
    detected=1
    echo "  detected under-replication after ~${elapsed}s (min replicas=${min})"
  fi
  # Phase 2: the repair loop restores every chunk back to RF.
  if [ "$detected" -eq 1 ] && [ "${min:-0}" -ge "$RF" ]; then
    echo "  RECOVERED: all chunks restored to ${RF} replicas ~${elapsed}s after node kill"
    break
  fi
  if [ "$elapsed" -ge "$RECOVERY_BUDGET" ]; then
    echo "  FAIL: not recovered within ${RECOVERY_BUDGET}s (detected=${detected}, min replicas=${min})"; exit 1
  fi
  sleep 1
done

echo "== final integrity check =="
curl -s "${GW}/download/${FID}" -o "$RUN_DIR/out_final.bin"
if cmp -s "$RUN_DIR/in.bin" "$RUN_DIR/out_final.bin"; then
  echo "  OK: file intact after repair ($(wc -c <"$RUN_DIR/out_final.bin") bytes)"
else
  echo "  FAIL: integrity check failed after repair"; exit 1
fi
echo "== chaos test passed =="
