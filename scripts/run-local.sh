#!/usr/bin/env bash
# run-local.sh — build and run a 1 metadata + 2 peer + 1 gateway cluster
# locally, then perform an upload/download round-trip to prove it works.
#
# Note: macOS Control Center squats on port 7000 (AirPlay Receiver), so the
# metadata service uses 7100 here.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

MD_PORT=7100
MD="http://localhost:${MD_PORT}"
RUN_DIR="$(mktemp -d)"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
  rm -rf "$RUN_DIR"
}
trap cleanup EXIT

echo "== building =="
go build -o bin/metadata ./cmd/metadata
go build -o bin/peer ./cmd/peer
go build -o bin/gateway ./cmd/gateway

echo "== starting cluster =="
./bin/metadata --port "$MD_PORT" --metrics-port 9092 >"$RUN_DIR/metadata.log" 2>&1 & PIDS+=($!)
sleep 0.6
./bin/peer --id peer-1 --port 8080 --grpc-port 8090 --metrics-port 9090 --metadata-addr "$MD" --data-dir "$RUN_DIR/data1" >"$RUN_DIR/peer1.log" 2>&1 & PIDS+=($!)
./bin/peer --id peer-2 --port 8081 --grpc-port 8091 --metrics-port 9093 --metadata-addr "$MD" --data-dir "$RUN_DIR/data2" >"$RUN_DIR/peer2.log" 2>&1 & PIDS+=($!)
./bin/gateway --port 8000 --metrics-port 9091 --metadata-addr "$MD" >"$RUN_DIR/gateway.log" 2>&1 & PIDS+=($!)
sleep 1.5

echo "== healthy peers =="
curl -s "${MD}/peers"; echo

echo "== upload / download round-trip (5MB) =="
dd if=/dev/urandom of="$RUN_DIR/in.bin" bs=1m count=5 2>/dev/null
RESP="$(curl -s -X POST --data-binary @"$RUN_DIR/in.bin" http://localhost:8000/upload)"
FID="$(echo "$RESP" | sed -n 's/.*"file_id":"\([^"]*\)".*/\1/p')"
curl -s "http://localhost:8000/download/${FID}" -o "$RUN_DIR/out.bin"

if cmp -s "$RUN_DIR/in.bin" "$RUN_DIR/out.bin"; then
  echo "ROUND-TRIP OK: $(wc -c <"$RUN_DIR/out.bin") bytes identical (file_id=$FID)"
else
  echo "MISMATCH"; exit 1
fi
