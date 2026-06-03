# Kubernetes deployment (Phase 4)

## What gets deployed

| Resource | Kind | Purpose |
|----------|------|---------|
| `p2p` | Namespace | Isolates all workloads |
| `p2p-config` | ConfigMap | `METADATA_ADDR`, `REPLICATION` |
| `p2p-metadata` | Deployment + Service | Peer registry (port 7100) |
| `peer` | **StatefulSet** + headless Service | 3 peers, stable DNS + PVC each |
| `p2p-gateway` | Deployment + Service + **HPA** | Client API (port 8000) |

### Why StatefulSet for peers?

- **Stable identity**: pods are `peer-0`, `peer-1`, `peer-2` — same names after restart.
- **Stable DNS**: `peer-0.p2p-peer-headless.p2p.svc.cluster.local` (short: `peer-0.p2p-peer-headless`).
- **Persistent storage**: each peer gets its own PVC (`data-peer-0`, …) via `volumeClaimTemplates`.

The peer advertises those DNS names to metadata so gRPC chunk transfer always targets the correct pod.

### Headless service

`p2p-peer-headless` has `clusterIP: None`, so DNS returns **pod IPs directly** instead of a virtual IP — required for peer-to-peer streaming.

## Quick deploy (Minikube)

```bash
# 1. Start cluster
minikube start --cpus=4 --memory=8192
minikube addons enable metrics-server   # for gateway HPA

# 2. Deploy everything + smoke test
make k8s-deploy

# 3. Manual access
kubectl port-forward -n p2p svc/p2p-gateway 8000:8000
curl -X POST --data-binary @myfile http://localhost:8000/upload
```

## Docker Desktop Kubernetes

1. Enable Kubernetes in Docker Desktop settings.
2. `make docker` then `make k8s-apply`
3. `make k8s-smoke`

## Tear down

```bash
make k8s-delete
# or: ./scripts/deploy-k8s.sh --delete
```

## Verify PVCs survive restart

```bash
kubectl delete pod peer-0 -n p2p
kubectl wait --for=condition=ready pod/peer-0 -n p2p --timeout=120s
kubectl exec -n p2p peer-0 -- wget -qO- http://localhost:8080/chunks
# chunks listed on disk should still be present
```

## Image

Single multi-stage image (`Dockerfile`) with all three binaries. Each workload sets `command` to pick one:

- `/usr/local/bin/metadata`
- `/usr/local/bin/peer`
- `/usr/local/bin/gateway`

Override the tag with `IMAGE=myrepo/p2p-storage:v1 make k8s-deploy`.

## Render manifests without applying

```bash
make k8s-render   # writes k8s/rendered.yaml
kubectl kustomize k8s/
```
