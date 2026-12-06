#!/usr/bin/env bash
set -euo pipefail

cluster=${KIND_CLUSTER:-webhook-relay}
namespace=relay-system
image=${RELAY_IMAGE:-webhook-relay:local}
api_port=${KIND_API_PORT:-18080}
receiver_port=${KIND_RECEIVER_PORT:-18090}
mkdir -p .local
export KUBECONFIG="${KUBECONFIG:-$PWD/.local/kind.yaml}"
if ! kind get clusters | grep -Fxq "$cluster"; then
  kind create cluster --name "$cluster" --wait 120s
fi
kind export kubeconfig --name "$cluster" --kubeconfig "$KUBECONFIG"
export HELM_CACHE_HOME="${HELM_CACHE_HOME:-$PWD/.local/helm/cache}"
export HELM_CONFIG_HOME="${HELM_CONFIG_HOME:-$PWD/.local/helm/config}"
export HELM_DATA_HOME="${HELM_DATA_HOME:-$PWD/.local/helm/data}"
kube=(kubectl --cache-dir "$PWD/.local/kube-cache" --context "kind-$cluster" -n "$namespace")
helm_cluster=(helm --kube-context "kind-$cluster" -n "$namespace")

if [[ ${RELAY_SKIP_IMAGE_BUILD:-0} != 1 ]]; then
  docker build -t "$image" .
fi
kind load docker-image "$image" --name "$cluster"
"${kube[@]}" create namespace "$namespace" --dry-run=client -o yaml | "${kube[@]}" apply -f -
"${kube[@]}" create configmap relay-receiver --from-file=scripts/receiver.py --dry-run=client -o yaml | "${kube[@]}" apply -f -
"${kube[@]}" create secret generic webhook-relay-config   --from-literal=DB_URL=jdbc:postgresql://postgres:5432/relay   --from-literal=DB_USER=relay --from-literal=DB_PASSWORD=kind-postgres   --from-literal=REDIS_URL=redis://redis:6379   --from-literal=RELAY_TENANT_KEYS=demo=kind-tenant --from-literal=RELAY_ADMIN_KEY=kind-admin   --dry-run=client -o yaml | "${kube[@]}" apply -f -
"${kube[@]}" apply -f deploy/kind/dependencies.yaml -f deploy/kind/prometheus.yaml
for dep in postgres redis receiver relay-prometheus; do
  "${kube[@]}" rollout status deployment/"$dep" --timeout=180s
done
"${helm_cluster[@]}" upgrade --install relay deploy/helm/webhook-relay --wait --timeout 180s   --set-string image.repository="${image%:*}" --set-string image.tag="${image##*:}"   --set-string image.pullPolicy=Never --set allowPrivateHttp=true   --set worker.concurrency=1 --set worker.autoscaling.targetQueueDepth=5
"${helm_cluster[@]}" upgrade --install relay-adapter prometheus-adapter   --repo https://prometheus-community.github.io/helm-charts --version 5.4.2   -f deploy/kind/adapter-values.yaml --wait --timeout 180s
"${kube[@]}" wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=90s

"${kube[@]}" port-forward service/relay-api "$api_port:8080" > .local/kind-api.log 2>&1 &
api_pid=$!
"${kube[@]}" port-forward service/receiver "$receiver_port:8090" > .local/kind-receiver.log 2>&1 &
receiver_pid=$!
trap 'kill "$api_pid" "$receiver_pid" 2>/dev/null || true' EXIT
python3 scripts/kind_probe.py "$api_port" "$receiver_port" "$cluster" "$namespace"
