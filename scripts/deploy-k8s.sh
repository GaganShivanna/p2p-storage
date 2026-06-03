#!/usr/bin/env bash
# deploy-k8s.sh — build the image, load it into a local cluster, apply manifests,
# wait for rollouts, and run a quick upload/download smoke test.
#
# Supported local clusters (auto-detected):
#   - Minikube:  image is loaded with `minikube image load`
#   - kind:      image is loaded with `kind load docker-image`
#   - Docker Desktop Kubernetes: image is already visible if you built with Docker
#
# Prerequisites:
#   docker, kubectl, and one of: minikube | kind | Docker Desktop K8s enabled
#
# Usage:
#   ./scripts/deploy-k8s.sh              # deploy + smoke test
#   ./scripts/deploy-k8s.sh --apply-only # skip build/smoke (manifests only)
#   ./scripts/deploy-k8s.sh --delete     # tear down the p2p namespace
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

IMAGE="${IMAGE:-p2p-storage:latest}"
NS=p2p
APPLY_ONLY=0
DELETE=0

for arg in "$@"; do
  case "$arg" in
    --apply-only) APPLY_ONLY=1 ;;
    --delete) DELETE=1 ;;
    -h|--help)
      sed -n '2,18p' "$0"
      exit 0
      ;;
    *) echo "unknown arg: $arg"; exit 1 ;;
  esac
done

if [ "$DELETE" -eq 1 ]; then
  echo "== deleting namespace $NS =="
  kubectl delete -k k8s/ --ignore-not-found
  exit 0
fi

detect_cluster() {
  if kubectl config current-context 2>/dev/null | grep -qi minikube; then
    echo minikube
  elif kubectl config current-context 2>/dev/null | grep -qi kind; then
    echo kind
  elif kubectl cluster-info &>/dev/null; then
    echo generic
  else
    echo none
  fi
}

load_image() {
  local kind="$1"
  case "$kind" in
    minikube)
      echo "== loading image into minikube =="
      minikube image load "$IMAGE"
      ;;
    kind)
      local node
      node="$(kubectl config current-context | sed 's/kind-//')"
      echo "== loading image into kind cluster '$node' =="
      kind load docker-image "$IMAGE" --name "$node"
      ;;
    generic)
      echo "== using local Docker image (Docker Desktop / existing daemon) =="
      ;;
    none)
      echo "ERROR: no Kubernetes cluster reachable. Start one first:"
      echo "  minikube start --cpus=4 --memory=8192"
      echo "  # or enable Kubernetes in Docker Desktop"
      exit 1
      ;;
  esac
}

if [ "$APPLY_ONLY" -eq 0 ]; then
  echo "== building Docker image: $IMAGE =="
  docker build -t "$IMAGE" .
  CLUSTER="$(detect_cluster)"
  load_image "$CLUSTER"
fi

echo "== applying manifests (namespace $NS) =="
kubectl apply -k k8s/

echo "== waiting for rollouts =="
kubectl rollout status deployment/p2p-metadata -n "$NS" --timeout=120s
kubectl rollout status deployment/p2p-gateway -n "$NS" --timeout=120s
kubectl rollout status statefulset/peer -n "$NS" --timeout=180s

echo "== pods =="
kubectl get pods -n "$NS" -o wide

echo ""
echo "Cluster is up. Reach the gateway with:"
echo "  kubectl port-forward -n $NS svc/p2p-gateway 8000:8000"
echo "Then: curl -X POST --data-binary @file http://localhost:8000/upload"
echo ""
echo "Or run the in-cluster smoke test:"
echo "  ./scripts/k8s-smoke-test.sh"

if [ "$APPLY_ONLY" -eq 0 ]; then
  echo ""
  echo "== running smoke test =="
  ./scripts/k8s-smoke-test.sh
fi
