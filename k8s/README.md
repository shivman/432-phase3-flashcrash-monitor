# Kubernetes manifests

Plain manifests for the scale-out topology of Phase 2 §6.4 (ingest → Redis
Streams → detector StatefulSet → writer Deployment with HPA). Tested with
`kubeconform` (schema validation); run them on Docker Desktop's Kubernetes,
kind or minikube after building the image locally:

```bash
docker build -t flashcrash:local .          # kind: kind load docker-image flashcrash:local
make k8s-up                                  # namespace, secret template, configmaps, all workloads
kubectl -n flashcrash port-forward svc/grafana 3000 &
kubectl -n flashcrash port-forward svc/alert-api 8080 &
```

The Finnhub key is never in git: `01-secret-template.yaml` has an empty value.
Create the real Secret with `kubectl create secret generic finnhub-api-key
--from-literal=FINNHUB_API_KEY=...`. Without it the ingest pod reads the
simulator. Keep `detector` replicas equal to `SHARDS`.
