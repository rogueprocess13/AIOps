# Agent evaluation on one machine (#45, part 3)

Runs the agentic AIOps harness (`../../../agentic_aiops_architectures`) against both storage
designs on a local kind cluster: same demo, same faults, same models, only the telemetry
tools differ (`--storage clickhouse` or `--storage siloed`).

## Pieces

| File | What it does |
|---|---|
| `setup.sh up\|down\|status\|profile` | kind cluster `aiops45` + OTel demo 0.42.8 (namespace `otel-demo`), and the storage stack of the benchmark on the kind network. `PROFILE=tuned` (default: log severity as a Loki stream label) or `PROFILE=default`; `profile` switches a running stack (Loki starts empty) |
| `demo-values.yaml` | Shop only: no Jaeger, Prometheus, Grafana, OpenSearch, chatbot or AI agent services. The demo collector sends everything to the stack's fan-out collector. `ad` and `fraud-detection` get 512Mi (OOMKilled at 300Mi) |
| `docker-compose.agent.yml` | Overlay on `../storage_benchmark`: kind network, no CPU pinning, Loki and Tempo 3 GiB, ClickHouse without password (local only) |
| `collector.yaml`, `collector.default.yaml` | The tuned and the default collector of the benchmark, without the ClickHouse password |
| `run_matrix.sh` | Agents × faults × repeats × backend. Resumable, storage order alternates per repeat, health gate before each run, stops after 4 failures in a row |
| `standin_agent.py` | Scripted agent for the dry run: real tools, no LLM |
| `schedule.sh` | systemd user timer, with sleep, idle, lid switch and suspend key blocked for the whole run |

## Matrix

3 models × 3 faults on `cart` (`scale_zero`, `kill_pod`, `config_corruption`) × 5 repeats × 2
backends = 90 runs. Scenario `a`, context C0, detection timeout 720 s, fault duration 90 s, 20 tool
rounds. The oracle judge is off unless `JUDGE_MODEL`, `JUDGE_API_BASE` and `JUDGE_API_KEY` are set.

| Agent | Model | API |
|---|---|---|
| `prelude_glm-53-flash` | GLM 5.3 Flash | OpenRouter, provider Z.AI pinned |
| `rhdp_qwen38-27b` | Qwen3.8 27B | OpenRouter, provider DeepInfra pinned |
| `anthropic_opus-55` | Claude Opus 5.5 | Anthropic API (`ANTHROPIC_API_KEY`), effort `high`, prompt caching; cost per run in `signals.llm_cost` |

Measured cost per run: GLM and Qwen together about $0.01 (pilot, 4 runs, $0.042); Opus
$0.13 to $0.29 (4 test runs, $0.77, mostly cache writes). Full matrix: about $6 to $8.

`get_events` returns only events since the fault injection time. Without that, the agent saw the
previous run's fault and fix in the event list (seen in an Opus test run). Known, not fixed:
`compare_telemetry` compares with the 5 minutes before the fault, which can include the end of the
previous run. That applies to both backends in the same way (ABBA order).

## Steps

```bash
./setup.sh up                                  # ~10 min the first time (image pulls)
DRY_RUN=1 ./run_matrix.sh                      # 6 runs, no LLM, ~12 min
echo 'OPENROUTER_API_KEY=...' >> ../../../agentic_aiops_architectures/config/.env
REPEATS=1 FAULTS=scale_zero RUN_TAG=pilot ./run_matrix.sh   # 4 real runs, < $1: check cost and behaviour
./schedule.sh "2026-11-30 22:00"               # or: ./schedule.sh now
journalctl --user -u aiops45-eval -f
```

The default matrix is GLM and Qwen (60 runs). Opus runs as a separate job, for example before an
API key expires: `UNIT=aiops45-opus AGENTS=anthropic_opus-55 RUN_TAG=eval45_opus DEADLINE=23:50
FREE_MEMORY=1 ./schedule.sh "<time>"`. `DEADLINE` stops new runs from starting after that time;
`FREE_MEMORY=1` runs `free_memory.sh` first (stops idle user programs such as language servers,
dev servers and MCP servers; `--list` shows them). A lock lets only one matrix run at a time; a
second job waits.

`SILOED_TOOLS=compact` makes `query_loki`, `query_tempo` and `query_thanos` answer like
`query_clickhouse`: tab-separated rows (one per log line, span or series) without the store's
bookkeeping, at most 50 series and about 30 points per series. Loki metric queries get a step to match. With the
tuned profile, the `query_loki` description names the `severity` stream label and its values.
The default (`raw`) returns the stores' JSON, as in the first runs. On live data, compact output
was 6 to 19 times smaller for log lines, trace searches and single traces.

`STORAGES=siloed` runs only one backend. `matrix.log` records the siloed profile, read from the live
Loki (`severity` label present = tuned).

Results: `agentic_aiops_architectures/out/<run_tag>/*.json`, one per run, plus `matrix.log`, a
harness log per run, tool I/O logs in `out/tool_io/`, and MLflow on http://localhost:5050.

## Dry run 2026-11-30

6/6 runs passed (stand-in agent): detection, fault-appropriate fix, verified recovery and correct
root cause for every fault on both backends. Fixed on the way:

- The harness forced `oc login` before each run; it now uses the kubeconfig when the API answers.
- ClickHouse `search_metrics` returned only the header for metrics outside the gauge table (all
  sums, e.g. `postgresql.blocks_read`); it now reads gauges and sums together. This had hidden counters from
  the ClickHouse agent.
- Siloed `query_tempo` without a start time sent only an end, which Tempo reads as a range from 0
  and rejects; the start now defaults to one hour ago. Real agents pass the fault time, so this only
  hit the stand-in.
- Loki and Tempo `/ready` stay 503 on these single-binary configs while queries work; the checks
  use the query APIs.

Known: `search_traces` differed by 7 of 118 rows, all at the start of the window (likely Tempo
applying the start time per trace and ClickHouse per span; not verified).

`search_metrics` now gives the same output on both backends: the columns `TimeUnix, MetricName,
ServiceName, Labels, Value`, gauges and sums only, newest first with the same tie order. Labels
are resource plus data point attributes, as Thanos stores them. ClickHouse used to return
`SELECT *` (23 columns) and only one table. Siloed drops the labels the stores add (`job`,
`instance`, `otel_scope_*`, `replica`, `tenant_id`), `target_info` and histogram series.
Checked on live data: same rows, values and size (for example 61,515 chars for 50 rows on both).
Naming stays native to each store (`k8s.pod.phase` against `k8s_pod_phase`). Rows can differ in
the newest second while one store is still ingesting.

## Runs

| Run tag | Date | Siloed profile | Agents | Runs ok |
|---|---|---|---|---|
| `eval45_opus_20261130` | 2026-11-30 | tuned | Opus 5.5 | 30/30 |
| `eval45_20261201` | 2026-12-01 | tuned | GLM 5.3 Flash, Qwen3.8 27B | 60/60 |
| `eval45_default_20261202` | 2026-12-02 | default | GLM 5.3 Flash, Qwen3.8 27B | 60/60 |
| `eval45_compact_20261203` | 2026-12-03 | tuned, `SILOED_TOOLS=compact` | GLM 5.3 Flash, Qwen3.8 27B | 60/60 |

The tuned profile barely matters to the agent: no tool uses the `severity` stream label.
`search_logs` matches text in all streams, and `query_loki` documents the filter
`| severity_text="ERROR"`, which reads every line.

Default against tuned (siloed, GLM and Qwen): no measurable difference. Accuracy was the same
(GLM 11 and 11 of 15, Qwen 13 and 14), and the time differences were no larger than the change on
ClickHouse between the two nights, where nothing changed. Telemetry queries took under 1 s per run
on both profiles. Siloed returned 3 to 5 times more text than ClickHouse on both. Posted on
lfedgeai/AIOps#45.

Compact siloed tools against raw (tuned profile, GLM and Qwen): siloed text per run fell from
137.0k to 34.7k chars (GLM) and from 118.8k to 22.2k (Qwen), below ClickHouse in the same run
(40.4k and 35.6k). Results cut short for length fell from 41 to 10 (GLM) and 25 to 5 (Qwen).
Accuracy and time did not change by more than ClickHouse changed between the two nights (GLM 11
and 11 of 15, Qwen 13 and 14). So the size gap came from the tool format, not from the storage.
Not verified: whether the agents used the `severity` label, because tool arguments are not
logged. The first start at 00:00 had five demo pods crash-looping (astronomy-db stuck shutting
down); the pods and the database were restarted, the partial results deleted, and the run
started again at 00:09. Posted on lfedgeai/AIOps#45.
