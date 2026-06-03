# PVCs

Peer storage is provisioned **dynamically** via the `volumeClaimTemplates`
section of the peer StatefulSet (`../statefulsets/peer.yaml`), which is the
correct pattern for per-pod stable storage: Kubernetes creates one PVC per peer
ordinal (`data-peer-0`, `data-peer-1`, `data-peer-2`) and re-binds the same
volume when a pod is rescheduled.

Because the claims are templated, there are no standalone PVC manifests here.
To see the bound claims after deploying:

```bash
kubectl get pvc -n p2p
```
