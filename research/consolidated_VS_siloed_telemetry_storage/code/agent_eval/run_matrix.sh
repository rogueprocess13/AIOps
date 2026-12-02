#!/usr/bin/env bash
# #45 part 3: agents x faults x repeats x storage backend, on the local kind stack (setup.sh).
#
#   DRY_RUN=1 ./run_matrix.sh      scripted stand-in agent, no LLM, 1 repeat (6 runs)
#   ./run_matrix.sh                OpenRouter models (needs OPENROUTER_API_KEY in config/.env)
#
# Resumable: a run whose JSON exists in $OUT is skipped. Storage order alternates per
# repeat (ABBA) so drift over the night does not favour one backend.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
AGENTIC=$(cd "$HERE/../../../agentic_aiops_architectures" && pwd)
cd "$AGENTIC"
[ -f config/.env ] && { set -a; source config/.env; set +a; }

PY="$AGENTIC/.venv/bin/python"
export PYTHONUNBUFFERED=1 HARNESS_PYTHON="$PY"
export CLICKHOUSE_HTTP="http://127.0.0.1:38123"
export LOKI_HTTP="http://127.0.0.1:33100" TEMPO_HTTP="http://127.0.0.1:33200" THANOS_HTTP="http://127.0.0.1:39090"
export K8S_FAULT_NAMESPACE=otel-demo K8S_NAMESPACE=otel-demo SCENARIO=a
export AGENT_TIMEOUT="${AGENT_TIMEOUT:-600}" MAX_TOOL_ITERATIONS="${MAX_TOOL_ITERATIONS:-20}"
export MLFLOW_TRACKING_URI="http://localhost:5050"

# OpenRouter, one pinned provider per model (same serving for both backends).
OR_BASE=https://openrouter.ai/api/v1
export GLM_API_BASE="${GLM_API_BASE:-$OR_BASE}" GLM_MODEL="${GLM_MODEL:-z-ai/glm-5.3-flash}"
export GLM_PROVIDER="${GLM_PROVIDER:-z-ai}" GLM_API_KEY="${GLM_API_KEY:-${OPENROUTER_API_KEY:-}}"
export QWEN38_API_BASE="${QWEN38_API_BASE:-$OR_BASE}" QWEN38_MODEL="${QWEN38_MODEL:-qwen/qwen3.8-27b}"
export QWEN38_PROVIDER="${QWEN38_PROVIDER:-deepinfra}" QWEN38_API_KEY="${QWEN38_API_KEY:-${OPENROUTER_API_KEY:-}}"

DRY_RUN="${DRY_RUN:-0}"
FAULTS="${FAULTS:-scale_zero kill_pod config_corruption}"
# STORAGES=siloed runs only the siloed design, e.g. to compare siloed profiles (setup.sh PROFILE).
STORAGES="${STORAGES:-clickhouse siloed}"
# SILOED_TOOLS=compact: query_loki/tempo/thanos answer in compact rows and name the severity label.
export SILOED_TOOLS="${SILOED_TOOLS:-raw}"
if [ "$DRY_RUN" = 1 ]; then
  REPEATS="${REPEATS:-1}"; AGENTS="${AGENTS:-standin}"
  RUN_TAG="${RUN_TAG:-dryrun_$(date +%Y%m%d_%H%M)}"
else
  # Opus (anthropic_opus-55) runs as its own job: AGENTS=anthropic_opus-55 (see README).
  REPEATS="${REPEATS:-5}"; AGENTS="${AGENTS:-prelude_glm-53-flash rhdp_qwen38-27b}"
  RUN_TAG="${RUN_TAG:-eval45_$(date +%Y%m%d)}"
fi
OUT="$AGENTIC/out/$RUN_TAG"; mkdir -p "$OUT"
LOG="$OUT/matrix.log"
MAX_CONSECUTIVE_FAILURES="${MAX_CONSECUTIVE_FAILURES:-4}"
# DEADLINE (any `date -d` time, e.g. 23:50): start no run after it, e.g. when an API key expires.
DEADLINE_EPOCH=""; [ -n "${DEADLINE:-}" ] && DEADLINE_EPOCH=$(date -d "$DEADLINE" +%s)
log() { echo "[eval45 $(date +%H:%M:%S)] $*" | tee -a "$LOG"; }

start_mlflow() {
  curl -sf http://localhost:5050/ >/dev/null 2>&1 && return 0
  log "starting MLflow on :5050"
  nohup "$PY" -m mlflow server --backend-store-uri "sqlite:///$AGENTIC/mlflow_local.db" \
    --default-artifact-root "$AGENTIC/mlartifacts" --serve-artifacts \
    --host 127.0.0.1 --port 5050 --workers 1 >>"$OUT/mlflow.log" 2>&1 9>&- &  # 9>&-: must not keep the lock
  for _ in $(seq 1 45); do curl -sf http://localhost:5050/ >/dev/null 2>&1 && return 0; sleep 2; done
  log "ERROR: MLflow did not start"; return 1
}

stack_ok() {
  local bad=0
  curl -sf "$CLICKHOUSE_HTTP/" --data "SELECT 1" >/dev/null || { log "ClickHouse down"; bad=1; }
  # /ready stays 503 on these single-binary configs even when queries work; probe the query APIs.
  curl -sf "$LOKI_HTTP/loki/api/v1/labels" >/dev/null || { log "Loki not answering"; bad=1; }
  curl -sf "$TEMPO_HTTP/api/search/tags" >/dev/null || { log "Tempo not answering"; bad=1; }
  curl -sf "$THANOS_HTTP/-/ready" >/dev/null || { log "Thanos not ready"; bad=1; }
  kubectl --context kind-aiops45 -n otel-demo get deploy cart >/dev/null 2>&1 || { log "cluster/cart missing"; bad=1; }
  # Fresh data in both designs: the agent must see the same recent telemetry on either backend.
  local ch; ch=$(curl -sf "$CLICKHOUSE_HTTP/" --data "SELECT count() FROM otel.otel_traces WHERE Timestamp > now() - INTERVAL 2 MINUTE")
  [ "${ch:-0}" -gt 0 ] || { log "no fresh traces in ClickHouse"; bad=1; }
  return $bad
}

preflight() {
  # Siloed profile, from the live Loki: tuned has the severity stream label, default does not.
  local prof=default; curl -sf "$LOKI_HTTP/loki/api/v1/labels" | grep -q '"severity"' && prof=tuned
  log "run_tag=$RUN_TAG dry_run=$DRY_RUN agents=[$AGENTS] faults=[$FAULTS] repeats=$REPEATS storages=[$STORAGES] siloed_profile=$prof siloed_tools=$SILOED_TOOLS"
  stack_ok || { log "ABORT: stack not healthy (run setup.sh status)"; exit 1; }
  start_mlflow || exit 1
  if [ "$DRY_RUN" != 1 ]; then
    [ -n "${OPENROUTER_API_KEY:-}" ] || { log "ABORT: OPENROUTER_API_KEY not set in config/.env"; exit 1; }
    case " $AGENTS " in *" anthropic_opus-55 "*)
      [ -n "${ANTHROPIC_API_KEY:-}" ] || { log "ABORT: ANTHROPIC_API_KEY not set in config/.env"; exit 1; } ;;
    esac
    "$PY" scripts/preflight_agent_apis.py --agents "$(echo $AGENTS | tr ' ' ',')" 2>&1 | tee -a "$LOG" \
      || { log "ABORT: model preflight failed"; exit 1; }
  fi
}

judge_args() {
  # The oracle judge needs a model other than the agent. Without JUDGE_MODEL it is off.
  if [ "$DRY_RUN" = 1 ] || [ -z "${JUDGE_MODEL:-}" ]; then echo --no-judge; fi
}

run_one() {  # agent fault storage rep
  local agent=$1 fault=$2 storage=$3 rep=$4
  local out="$OUT/${agent}_${fault}_${storage}_r${rep}.json"
  [ -s "$out" ] && { log "skip (done) $(basename "$out")"; return 0; }
  log "=== $agent fault=$fault storage=$storage rep=$rep"
  stack_ok || { log "stack unhealthy, waiting 60 s"; sleep 60; stack_ok || return 1; }
  "$PY" scripts/pre_run_health_gate.py --target cart --namespace otel-demo >>"$LOG" 2>&1 \
    || { log "health gate failed"; return 1; }
  # Unhealthy pods other than the fault target would mislead the agent: record them with the run.
  local sick; sick=$(kubectl --context kind-aiops45 -n otel-demo get pods --no-headers 2>/dev/null \
    | awk '{split($2, r, "/"); if ($3 != "Running" || r[1] != r[2]) print $1"("$3")"}' | tr '\n' ' ')
  [ -n "$sick" ] && log "WARNING unhealthy pods before run: $sick"
  local who=(--agents "$agent")
  [ "$agent" = standin ] && who=(--classifier "$HERE/standin_agent.py")
  timeout 2400 "$PY" -u code/harness/run_harness.py "${who[@]}" --storage "$storage" \
    --scenario a --context-c 0 --flag "$fault" --variant cart \
    --detection-timeout 720 --poll-interval 30 --fault-duration 90 $(judge_args) \
    -o "$out.tmp" >>"$OUT/harness_${agent}_${fault}_${storage}_r${rep}.log" 2>&1
  local rc=$?
  if [ $rc -eq 0 ] && [ -s "$out.tmp" ]; then mv "$out.tmp" "$out"; log "ok"; return 0; fi
  log "FAILED rc=$rc (see harness_${agent}_${fault}_${storage}_r${rep}.log)"; return 1
}

# One matrix at a time: two jobs would inject faults into the same cart deployment.
exec 9>"$AGENTIC/out/.matrix.lock"
if ! flock -n 9; then log "another matrix is running, waiting for it to finish"; flock 9; fi
[ "${FREE_MEMORY:-0}" = 1 ] && "$HERE/free_memory.sh" 2>&1 | tee -a "$LOG"
preflight
total=0; failed=0; streak=0
for rep in $(seq 1 "$REPEATS"); do
  # ABBA: reverse the storage order on even repeats.
  order=$STORAGES; [ $((rep % 2)) -eq 0 ] && order=$(echo $STORAGES | tr ' ' '\n' | tac | tr '\n' ' ')
  for fault in $FAULTS; do
    for agent in $AGENTS; do
      for storage in $order; do
        if [ -n "$DEADLINE_EPOCH" ] && [ "$(date +%s)" -ge "$DEADLINE_EPOCH" ]; then
          log "DEADLINE $DEADLINE reached: no further runs started"; break 4
        fi
        total=$((total + 1))
        if run_one "$agent" "$fault" "$storage" "$rep"; then streak=0
        else
          failed=$((failed + 1)); streak=$((streak + 1))
          if [ $streak -ge "$MAX_CONSECUTIVE_FAILURES" ]; then
            log "ABORT: $streak failures in a row (total $failed/$total)"; exit 2
          fi
        fi
        sleep 20  # let cart and telemetry settle before the next fault
      done
    done
  done
done
log "COMPLETE: $((total - failed))/$total runs ok, results in $OUT"
