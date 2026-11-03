# Kubernetes manifests

Plain manifests for the scale-out setup from the Phase 2 design: one ingest
pod, Redis Streams, a detector StatefulSet, and a writer Deployment with an
HPA. They pass `kubeconform` schema checks. To run them on Docker Desktop
Kubernetes, kind or minikube, build the image first:

```bash
docker build -t flashcrash:local .          # kind: kind load docker-image flashcrash:local
make k8s-up                                  # namespace, secret template, config, workloads
kubectl -n flashcrash port-forward svc/grafana 3000 &
kubectl -n flashcrash port-forward svc/alert-api 8080 &
```

The Finnhub key is never in git. `01-secret-template.yaml` has an empty value.
Create the real Secret with:

```bash
kubectl create secret generic finnhub-api-key --from-literal=FINNHUB_API_KEY=...
```

Without it the ingest pod reads from the simulator. Keep the number of
`detector` replicas equal to `SHARDS`.
