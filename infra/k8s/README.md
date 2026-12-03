# Local Kubernetes verification

Build the executable JARs with JDK 21 and start a dedicated single-node kind cluster from the repository root. This example stores PostgreSQL and Kafka data on cluster-local persistent volumes. Deleting the cluster discards those local fixtures.

```sh
./mvnw -B package
python3 scripts/dev-env.py
mkdir -p target/kind
kind create cluster --name flashflow-audit --kubeconfig target/kind/config
export KUBECONFIG="$PWD/target/kind/config"
for module in api-gateway admission-service inventory-service order-service payment-service; do
  docker build -f infra/k8s/Dockerfile -t "flashflow/$module:dev" "$module/target"
  kind load docker-image --name flashflow-audit "flashflow/$module:dev"
done
kubectl create namespace flashflow
kubectl -n flashflow create secret generic flashflow-local --from-env-file=.env.flashflow
kubectl -n flashflow apply -f infra/k8s/stack.yaml
kubectl -n flashflow wait --for=condition=Available deployment --all --timeout=6m
kubectl -n flashflow port-forward service/gateway 18081:8080
```

In another terminal run `FLASHFLOW_URL=http://localhost:18081 python3 scripts/smoke.py`. Each application has a startup and liveness probe on its listening port, an HTTP readiness probe and CPU and memory limits. Inventory starts with two replicas. For teardown use `kind delete cluster --name flashflow-audit` with the dedicated kubeconfig.
