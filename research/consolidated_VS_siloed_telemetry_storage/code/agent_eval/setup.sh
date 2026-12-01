#!/usr/bin/env bash
# Bring up the #45 agent evaluation environment on one machine:
#   kind cluster "aiops45" + OpenTelemetry demo (namespace otel-demo)
#   storage stack of the benchmark (ClickHouse, Loki, Tempo, Thanos) on the kind network
# Usage: [PROFILE=tuned|default] ./setup.sh [up|down|stop|start|status|profile]
#   stop/start keep all data (cluster, stores, Loki profile); down deletes them.
#   PROFILE (siloed side only, as in the benchmark): tuned (default) = log severity as a Loki
#   stream label; default = stock Loki and collector. `profile` switches a running stack.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$(cd "$HERE/../storage_benchmark" && pwd)
CLUSTER=aiops45
DEMO_CHART_VERSION=${DEMO_CHART_VERSION:-0.42.8}
PROFILE=${PROFILE:-tuned}

compose() {
  # Benchmark profile plus the agent overlay, which swaps in the agent collector (no ClickHouse
  # password): collector.yaml (tuned: severity label for Loki) or collector.default.yaml.
  case "$PROFILE" in
    tuned) AGENT_COLLECTOR=../agent_eval/collector.yaml \
             docker compose --project-directory "$BENCH" \
               -f "$BENCH/docker-compose.yml" -f "$BENCH/docker-compose.tuned.yml" \
               -f "$HERE/docker-compose.agent.yml" "$@" ;;
    default) AGENT_COLLECTOR=../agent_eval/collector.default.yaml \
               docker compose --project-directory "$BENCH" \
                 -f "$BENCH/docker-compose.yml" -f "$HERE/docker-compose.agent.yml" "$@" ;;
    *) echo "unknown PROFILE $PROFILE (tuned|default)" >&2; return 2 ;;
  esac
}

profile() {
  # Switch the siloed side of a running stack to $PROFILE. Loki keeps its data inside the
  # container, so recreating it starts empty: no streams from the other profile remain.
  # ClickHouse, Tempo and Thanos keep running with their data.
  compose up -d --force-recreate --no-deps loki collector
  echo "profile $PROFILE: wait about 10 minutes for fresh logs before a run"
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

stop() {
  pkill -f '[m]lflow server .*--port 5050' || true  # run_matrix.sh starts it again
  compose stop
  docker stop "$CLUSTER-control-plane"
}

start() {
  docker start "$CLUSTER-control-plane"
  for _ in $(seq 60); do kubectl --context "kind-$CLUSTER" get --raw /readyz >/dev/null 2>&1 && break; sleep 5; done
  compose start
  kubectl --context "kind-$CLUSTER" -n otel-demo wait --for=condition=Available deploy --all --timeout 15m
  status
}

status() {
  kubectl --context "kind-$CLUSTER" -n otel-demo get deploy
  echo "--- profile $PROFILE (Loki labels: $(curl -s http://127.0.0.1:33100/loki/api/v1/labels | grep -o '"severity"' || echo 'no severity'))"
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
  stop) stop ;;
  start) start ;;
  profile) profile ;;
  *) echo "usage: [PROFILE=tuned|default] $0 [up|down|stop|start|status|profile]" >&2; exit 2 ;;
esac
