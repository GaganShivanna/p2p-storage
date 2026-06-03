#!/usr/bin/env bash
# k8s-smoke-test.sh — port-forward to the gateway, upload 2MB, download, verify.
set -euo pipefail

NS=p2p
GW_PORT="${GW_PORT:-8000}"
PF_PID=""

cleanup() {
  if [ -n "$PF_PID" ]; then kill "$PF_PID" 2>/dev/null || true; fi
  rm -f /tmp/p2p-k8s-in.bin /tmp/p2p-k8s-out.bin
}
trap cleanup EXIT

echo "== port-forward gateway :$GW_PORT =="
kubectl port-forward -n "$NS" "svc/p2p-gateway" "$GW_PORT:8000" >/dev/null 2>&1 &
PF_PID=$!
sleep 2

echo "== upload 2MB =="
dd if=/dev/urandom of=/tmp/p2p-k8s-in.bin bs=1m count=2 2>/dev/null
RESP="$(curl -sf -X POST --data-binary @/tmp/p2p-k8s-in.bin "http://localhost:${GW_PORT}/upload")"
FID="$(echo "$RESP" | sed -n 's/.*"file_id":"\([^"]*\)".*/\1/p')"
echo "file_id=$FID"

echo "== download =="
curl -sf "http://localhost:${GW_PORT}/download/${FID}" -o /tmp/p2p-k8s-out.bin

echo "== verify =="
if cmp -s /tmp/p2p-k8s-in.bin /tmp/p2p-k8s-out.bin; then
  echo "K8S SMOKE OK: $(wc -c </tmp/p2p-k8s-out.bin) bytes identical"
else
  echo "K8S SMOKE FAILED: mismatch"; exit 1
fi

echo "== replication (min replica count) =="
kubectl port-forward -n "$NS" svc/p2p-metadata 17100:7100 >/dev/null 2>&1 &
MD_PF=$!
sleep 1
MIN="$(curl -sf http://localhost:17100/chunks | grep -o '"replica_count":[0-9]*' | grep -o '[0-9]*' | sort -n | head -1)"
kill "$MD_PF" 2>/dev/null || true
echo "min replica_count across chunks: ${MIN:-unknown}"
