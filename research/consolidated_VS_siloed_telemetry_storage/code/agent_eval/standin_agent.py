#!/usr/bin/env python3
"""Scripted stand-in agent for the #45 dry run. Test only: it calls no LLM.

The harness runs it like a real agent (--classifier path/to/standin_agent.py).
It calls the same gated tools a model would, on the active STORAGE_BACKEND, then
applies the known fix for the injected fault. This exercises fault injection, the
telemetry tools of both backends, remediation, recovery checks, tool I/O logging
and MLflow logging, at no API cost.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.getcwd())  # the harness runs agents with cwd = agentic_aiops_architectures

from code.agents.remediation_signals import finalize_remediation_timings, remediation_into_signals  # noqa: E402
from code.tools.tool_profiles import execute_tool_gated, storage_backend  # noqa: E402

TARGET = os.environ.get("HARNESS_FAULT_VARIANT") or "cart"
FAULT = os.environ.get("HARNESS_FAULT_FLAG") or ""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--error-threshold")
    args = ap.parse_args()

    ctx = {"tool_profile": os.environ.get("TOOL_PROFILE", "telemetry_k8s"), "tool_calls_log": [],
           "since_ts": args.since, "fault_injection_ts": args.since}  # same keys as the real agents' tool_ctx
    calls: list[tuple[str, dict]] = [
        ("search_logs", {"query": "error", "since_ts": args.since}),
        ("search_traces", {"service_name": TARGET, "since_ts": args.since}),
        ("search_metrics", {"since_ts": args.since}),
        ("compare_telemetry", {"fault_injection_ts": args.since, "minutes": 5}),
    ]
    if storage_backend() == "siloed":
        calls += [
            ("query_loki", {"query": '{service_name="%s"}' % TARGET}),
            ("query_tempo", {"query": '{ status = error }'}),
            ("query_thanos", {"query": "up"}),
        ]
    else:
        calls.append(("query_clickhouse", {"sql": "SELECT ServiceName, count() FROM otel.otel_logs "
                                                  f"WHERE Timestamp > parseDateTimeBestEffort('{args.since}') "
                                                  "GROUP BY ServiceName ORDER BY 2 DESC LIMIT 20"}))
    calls += [("get_pod_status", {}), ("get_deployment_config", {"deployment_name": TARGET})]

    fix: list[tuple[str, dict]]
    if FAULT == "scale_zero":
        fix = [("scale_deployment", {"deployment_name": TARGET, "replicas": 1})]
    elif FAULT == "config_corruption":
        fix = [("patch_deployment", {"deployment_name": TARGET,
                                     "remove_env": ["DATABASE_HOST", "HARNESS_INJECTED_FAULT"]})]
    else:
        fix = [("restart_deployment", {"deployment_name": TARGET})]

    signals: dict[str, dict] = {}
    for name, a in calls + fix:
        out = execute_tool_gated(name, a, ctx)
        ctx["tool_calls_log"].append({"name": name, "arguments": a})
        signals[name] = {"chars": len(out), "error": out.startswith("Error"), "head": out[:200]}
        print(f"[standin] {name}: {len(out)} chars{' ERROR' if out.startswith('Error') else ''}",
              file=sys.stderr, flush=True)

    # Remediation timing and writes, exactly as the real agents report them (tool layer fills ctx).
    loop_result: dict = {}
    finalize_remediation_timings(ctx, loop_result)
    remediation_into_signals(loop_result, signals)

    result = {
        "detected": True,
        "first_alert_time": datetime.now(timezone.utc).isoformat(),
        "confidence": 1.0,
        "suggested_root_cause": TARGET,
        "suggested_remediations": [f"{n} {json.dumps(a)}" for n, a in fix],
        "signals": signals,
        "llm_invoked": False,
    }
    print(json.dumps(result, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
