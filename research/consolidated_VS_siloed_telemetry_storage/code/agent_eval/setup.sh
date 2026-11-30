#!/usr/bin/env bash
# Bring up the #45 agent evaluation environment on one machine:
#   kind cluster "aiops45" + OpenTelemetry demo (namespace otel-demo)
#   tuned storage stack of the benchmark (ClickHouse, Loki, Tempo, Thanos) on the kind network
# Usage: ./setup.sh [up|down|status]
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$(cd "$HERE/../storage_benchmark" && pwd)
CLUSTER=aiops45
DEMO_CHART_VERSION=${DEMO_CHART_VERSION:-0.42.8}

compose() {
  # Tuned profile of the benchmark (severity label for Loki), plus the agent overlay
  # (which also swaps in agent_eval/collector.yaml: the tuned collector without a ClickHouse password).
  LOKI_SEVERITY_LABEL=1 \
    docker compose --project-directory "$BENCH" \
      -f "$BENCH/docker-compose.yml" -f "$BENCH/docker-compose.tuned.yml" \
      -f "$HERE/docker-compose.agent.yml" "$@"
}

up() {
  kind get clusters | grep -qx "$CLUSTER" || kind create cluster --config "$HERE/kind-config.yaml"
  kubectl config use-context "kind-$CLUSTER" >/dev/null
  compose up -d
  helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
  helm upgrade --install otel-demo open-telemetry/opentelemetry-demo --version "$DEMO_CHART_VERSION" \
    -n otel-demo --create-namespace -f "$HERE/demo-values.yaml" --wait --timeout 15m
  status
}

down() {
  kind delete cluster --name "$CLUSTER" || true
  compose down -v || true
}

status() {
  kubectl --context "kind-$CLUSTER" -n otel-demo get deploy
  compose ps --format '{{.Service}} {{.Status}}'
  echo "--- rows in ClickHouse (last 5 min)"
  for t in otel_traces otel_logs; do
    printf '%s: ' "$t"
    curl -s "http://127.0.0.1:38123/" --data "SELECT count() FROM otel.$t WHERE Timestamp > now() - INTERVAL 5 MINUTE" || echo "n/a"
  done
}

case "${1:-up}" in
  up) up ;;
  down) down ;;
  status) status ;;
  *) echo "usage: $0 [up|down|status]" >&2; exit 2 ;;
esac
