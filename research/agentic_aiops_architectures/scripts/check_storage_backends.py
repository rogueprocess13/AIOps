#!/usr/bin/env python3
"""Check that the agent's high-level telemetry tools give the same answer on both storage backends.

Needs ClickHouse and Loki + Tempo + Thanos with the same data (one OTel Collector exporting to
both), for example the storage benchmark stack in
research/consolidated_VS_siloed_telemetry_storage/code/storage_benchmark.

    CLICKHOUSE_HTTP=... LOKI_HTTP=... TEMPO_HTTP=... THANOS_HTTP=... \
      python3 scripts/check_storage_backends.py --since 2026-11-30T10:29:00Z \
        --log-text "Invalid token" --service payment --min-duration-ms 200 --metric app_request_error_ratio

Exit code 1 if any tool differs.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from code.tools import tool_profiles  # noqa: E402


def run(backend: str, name: str, args: dict, since: str) -> str:
    os.environ["STORAGE_BACKEND"] = backend
    ctx = {"since_ts": since, "fault_injection_ts": since, "tool_profile": "telemetry_k8s", "tool_calls_log": []}
    return tool_profiles.execute_tool_gated(name, args, ctx)


def rows(out: str) -> list:
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return []


def metric_rows(out: str) -> set:
    lines = [ln.split("\t") for ln in out.splitlines() if ln]
    if not lines or "TimeUnix" not in lines[0]:
        return set()
    h = lines[0]
    ti, si, vi = h.index("TimeUnix"), h.index("ServiceName"), h.index("Value")
    got = {(r[ti][:19], r[si], round(float(r[vi]), 6)) for r in lines[1:] if len(r) > max(ti, si, vi)}
    # Many series share one timestamp, and neither store orders ties. At the oldest
    # timestamp of a limited result only the number of rows can be compared.
    edge = min(r[0] for r in got)
    return {r for r in got if r[0] != edge} | {(edge, "<rows at edge>", sum(r[0] == edge for r in got))}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="ISO8601 start of the window (fault injection time)")
    ap.add_argument("--log-text", required=True)
    ap.add_argument("--service", required=True)
    ap.add_argument("--min-duration-ms", type=float, default=0)
    ap.add_argument("--metric", required=True)
    ap.add_argument("--limit", type=int, default=5000, help="large enough to return every match")
    a = ap.parse_args()

    checks = []

    def compare(label, ch, si, norm):
        a_, b_ = norm(ch), norm(si)
        ok = a_ == b_ and len(a_) > 0
        checks.append(ok)
        print(f"{'OK  ' if ok else 'DIFF'} {label}: clickhouse {len(a_)} / siloed {len(b_)}")
        if not ok:
            print("     only clickhouse:", sorted(a_ - b_)[:3] if isinstance(a_, set) else a_)
            print("     only siloed:    ", sorted(b_ - a_)[:3] if isinstance(b_, set) else b_)

    args = {"query": a.log_text, "since_ts": a.since, "limit": a.limit}
    compare("search_logs", run("clickhouse", "search_logs", args, a.since), run("siloed", "search_logs", args, a.since),
            lambda o: {(r["ts"], r["service"], r["message"]) for r in rows(o)})

    args = {"service_name": a.service, "since_ts": a.since, "min_duration_ms": a.min_duration_ms, "limit": a.limit}
    # ClickHouse compares Duration > ms; TraceQL duration > ms. Round to 0.01 ms: Tempo reports whole nanoseconds too.
    compare("search_traces", run("clickhouse", "search_traces", args, a.since), run("siloed", "search_traces", args, a.since),
            lambda o: {(r["ts"], r["service"], round(r["duration_ms"], 2)) for r in rows(o)})

    args = {"metric_name": a.metric, "since_ts": a.since, "limit": a.limit}
    compare("search_metrics", run("clickhouse", "search_metrics", args, a.since), run("siloed", "search_metrics", args, a.since),
            metric_rows)

    args = {"fault_injection_ts": a.since, "minutes": 5}
    ch, si = run("clickhouse", "compare_telemetry", args, a.since), run("siloed", "compare_telemetry", args, a.since)
    compare("compare_telemetry", ch, si, lambda o: {ln for ln in json.loads(o)["summary"].splitlines() if ln.startswith("- ")})

    for name, args in [("query_loki", {"query": '{service_name="%s"} | severity_text="ERROR"' % a.service, "limit": 5}),
                       ("query_tempo", {"query": '{ resource.service.name = "%s" && status = error }' % a.service, "limit": 5}),
                       ("query_thanos", {"query": "max by (service_name) (%s)" % a.metric})]:
        out = run("siloed", name, args, a.since)
        ok = not out.startswith("Error") and len(out) > 20
        checks.append(ok)
        print(f"{'OK  ' if ok else 'FAIL'} {name}: {len(out)} chars {out[:120]}")
    return 0 if all(checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
