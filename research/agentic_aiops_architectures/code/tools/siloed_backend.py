"""
Siloed telemetry backend: the same agent tools as agent_tools.py, but backed by
Loki (logs), Tempo (traces) and Thanos (metrics) instead of ClickHouse.

Used when STORAGE_BACKEND=siloed (issue lfedgeai/AIOps#45). The high-level tools
(search_logs, search_traces, search_metrics, compare_telemetry) return the same
format as the ClickHouse versions. In place of query_clickhouse, the agent gets one
raw query tool per store (query_loki, query_tempo, query_thanos) and must correlate
the signals itself.

Label names follow the OTel Collector defaults: Loki and Thanos use `service_name`,
Tempo uses `resource.service.name`. Prometheus remote write turns dots in metric
names into underscores; search_metrics does the same translation.
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

LOKI_HTTP = os.environ.get("LOKI_HTTP", "http://127.0.0.1:3100")
TEMPO_HTTP = os.environ.get("TEMPO_HTTP", "http://127.0.0.1:3200")
THANOS_HTTP = os.environ.get("THANOS_HTTP", "http://127.0.0.1:9090")
TIMEOUT = 30
MAX_SPSS = 100  # Tempo rejects more spans per span set
ALL_LOGS = '{service_name=~".+"}'


# --- time and HTTP helpers -------------------------------------------------

def _dt(ts: str | None) -> datetime:
    if not ts:
        return datetime.now(timezone.utc) - timedelta(minutes=15)
    try:
        d = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        d = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def _ns(ts: str | None) -> int:
    return int(_dt(ts).timestamp() * 1e9)


def _s(ts: str | None) -> int:
    return int(_dt(ts).timestamp())


def _now_ns() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1e9)


def _fmt_ns(ns: int | str) -> str:
    return datetime.fromtimestamp(int(ns) / 1e9, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _get(url: str, **params: Any) -> dict[str, Any]:
    r = requests.get(url, params={k: v for k, v in params.items() if v is not None}, timeout=TIMEOUT)
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:300]}")
    return r.json()


def _err(e: Exception) -> str:
    return f"Error: {e}"


def _logql_contains(text: str) -> str:
    """Case-insensitive substring filter, as positionCaseInsensitive in ClickHouse."""
    pat = "(?i)" + re.escape(text)
    if "`" not in pat:
        return f"|~ `{pat}`"
    return "|~ " + json.dumps(pat)


def _tempo_attr(span: dict[str, Any], key: str) -> str:
    for a in span.get("attributes") or []:
        if a.get("key") == key:
            v = a.get("value") or {}
            return str(v.get("stringValue", next(iter(v.values()), "")))
    return ""


# --- high-level tools (same output format as agent_tools.py) ----------------

def search_logs(query: str, since_ts: str, limit: int = 20) -> str:
    """Search log lines (OTLP body) by text. Returns [{ts, service, message}]."""
    try:
        d = _get(f"{LOKI_HTTP}/loki/api/v1/query_range", query=f"{ALL_LOGS} {_logql_contains(query)}",
                 start=_ns(since_ts), end=_now_ns(), limit=int(limit), direction="backward")
    except Exception as e:
        return _err(e)
    rows = [(int(ts), s["stream"].get("service_name", ""), line)
            for s in d["data"]["result"] for ts, line in s["values"]]
    if not rows:
        return "No matching logs found."
    rows.sort(key=lambda r: -r[0])
    return json.dumps([{"ts": _fmt_ns(t), "service": svc, "message": line[:500]} for t, svc, line in rows[: int(limit)]], indent=2)


def search_traces(service_name: str | None = None, since_ts: str | None = None,
                  min_duration_ms: float | None = None, limit: int = 20) -> str:
    """Search spans by service, time and minimum duration. Returns [{ts, service, duration_ms}]."""
    cond = []
    if service_name:
        cond.append(f"resource.service.name = {json.dumps(service_name)}")
    if min_duration_ms is not None:
        cond.append(f"duration > {float(min_duration_ms)}ms")
    q = "{ " + " && ".join(cond) + " } | select(resource.service.name)" if cond else "{ } | select(resource.service.name)"
    # Without the hint Tempo does not return the newest traces first, and the top `limit`
    # spans differ from ClickHouse's ORDER BY Timestamp DESC.
    q += " with (most_recent=true)"
    try:
        d = _get(f"{TEMPO_HTTP}/api/search", q=q, start=_s(since_ts) if since_ts else None,
                 end=int(_now_ns() / 1e9) + 1, limit=int(limit), spss=min(int(limit), MAX_SPSS))
    except Exception as e:
        return _err(e)
    rows = []
    for t in d.get("traces") or []:
        for ss in t.get("spanSets") or ([t["spanSet"]] if t.get("spanSet") else []):
            for sp in ss.get("spans") or []:
                rows.append((int(sp["startTimeUnixNano"]), _tempo_attr(sp, "service.name"), int(sp.get("durationNanos", 0)) / 1e6))
    if not rows:
        return "No matching traces found."
    rows.sort(key=lambda r: -r[0])
    return json.dumps([{"ts": _fmt_ns(t), "service": svc, "duration_ms": ms} for t, svc, ms in rows[: int(limit)]], indent=2)


def _prom_name(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_:]", "_", name)


# Labels the stores add, not OTel attributes: job/instance (from service.name and
# service.instance.id), otel_scope_* (scope, a separate column in ClickHouse) and the
# Thanos receive external labels. Dropped so Labels holds the same set as ClickHouse.
STORE_LABELS = {"job", "instance", "otel_scope_name", "otel_scope_version", "replica", "tenant_id"}


def search_metrics(metric_name: str | None = None, since_ts: str | None = None, limit: int = 50) -> str:
    """Latest metric samples, newest first. Tab-separated with a header, as the ClickHouse tool."""
    end = datetime.now(timezone.utc)
    window = max(60, int((end - _dt(since_ts)).total_seconds())) if since_ts else 300
    # target_info is the exporter's copy of the resource attributes, not a metric in ClickHouse.
    sel = '{__name__="%s"}' % _prom_name(metric_name) if metric_name else '{__name__=~".+", __name__!="target_info"}'
    try:
        d = _get(f"{THANOS_HTTP}/api/v1/query", query=f"{sel}[{window}s]", time=end.timestamp())
        # Histograms become <name>_bucket/_sum/_count series here, but sit in their own table in
        # ClickHouse, which this tool does not read: leave them out on both sides.
        hist = set()
        if not metric_name:
            h = _get(f"{THANOS_HTTP}/api/v1/query", query=f'count by (__name__) (last_over_time({{__name__=~".+_bucket"}}[{window}s]))',
                     time=end.timestamp())
            hist = {r["metric"]["__name__"][: -len("_bucket")] for r in h["data"]["result"]}
    except Exception as e:
        return _err(e)
    hist_names = {b + sfx for b in hist for sfx in ("_bucket", "_sum", "_count")}
    rows = []
    for s in d["data"]["result"]:
        if s["metric"].get("__name__") in hist_names:
            continue
        m = {k: v for k, v in s["metric"].items() if k not in STORE_LABELS}; name = m.pop("__name__", "")
        labels = ",".join(f"{k}={v}" for k, v in sorted(m.items()))
        for ts, v in s.get("values") or [s.get("value")]:
            rows.append((float(ts), name, m.get("service_name", ""), labels, v))
    if not rows:
        return f"Empty result for {metric_name or 'any metric'} since {since_ts}"
    rows.sort(key=lambda r: (-r[0], r[1], r[3]))  # same order as ClickHouse: time desc, name, labels
    out = ["TimeUnix\tMetricName\tServiceName\tLabels\tValue"]
    out += [f"{_fmt_ns(int(t * 1e9))}\t{n}\t{svc}\t{lab}\t{v}" for t, n, svc, lab, v in rows[: int(limit)]]
    return "\n".join(out)


ERROR_LIKE = "(?i)(error|fail|exception)"


def error_counts_by_service(start: datetime, end: datetime) -> dict[str, int]:
    """Error-like log lines per service in [start, end): the Loki side of compare_telemetry."""
    secs = max(1, int((end - start).total_seconds()))
    q = f'sum by (service_name) (count_over_time({ALL_LOGS} |~ `{ERROR_LIKE}` [{secs}s]))'
    try:
        d = _get(f"{LOKI_HTTP}/loki/api/v1/query", query=q, time=int(end.timestamp() * 1e9))
    except Exception:
        return {}
    return {s["metric"].get("service_name", ""): int(float(s["value"][1])) for s in d["data"]["result"]}


# --- raw query tools (one per store, in place of query_clickhouse) ----------

def _range(start: str | None, end: str | None, default_since: str | None) -> tuple[str | None, str | None]:
    """Start defaults to the fault injection time, else one hour ago: Tempo reads a missing start
    as 0 and rejects the range (over 24h) when only the end is sent."""
    if not (start or default_since):
        start = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    return start or default_since, end


def query_loki(query: str, start: str | None = None, end: str | None = None, limit: int = 100,
               default_since: str | None = None) -> str:
    """Run LogQL (log or metric query) over a time range. Returns Loki's JSON result."""
    start, end = _range(start, end, default_since)
    try:
        d = _get(f"{LOKI_HTTP}/loki/api/v1/query_range", query=query, start=_ns(start),
                 end=_ns(end) if end else _now_ns(), limit=int(limit), direction="backward")
    except Exception as e:
        return _err(e)
    return json.dumps({"resultType": d["data"]["resultType"], "result": d["data"]["result"]}, separators=(",", ":"))


def query_tempo(query: str | None = None, trace_id: str | None = None, start: str | None = None,
                end: str | None = None, limit: int = 20, spans_per_spanset: int = 3,
                default_since: str | None = None) -> str:
    """Run TraceQL search, or fetch one trace by ID. Returns Tempo's JSON result."""
    try:
        if trace_id:
            d = _get(f"{TEMPO_HTTP}/api/v2/traces/{trace_id}")
        else:
            start, end = _range(start, end, default_since)
            d = _get(f"{TEMPO_HTTP}/api/search", q=query or "{ }", start=_s(start) if start else None,
                     end=_s(end) if end else int(_now_ns() / 1e9) + 1, limit=int(limit), spss=min(int(spans_per_spanset), MAX_SPSS))
    except Exception as e:
        return _err(e)
    return json.dumps(d, separators=(",", ":"))


def query_thanos(query: str, start: str | None = None, end: str | None = None, step: str | None = None) -> str:
    """Run PromQL: instant query when start is not given, else a range query. Returns the JSON result."""
    try:
        if start:
            d = _get(f"{THANOS_HTTP}/api/v1/query_range", query=query, start=_s(start),
                     end=_s(end) if end else int(_now_ns() / 1e9), step=step or "60s")
        else:
            d = _get(f"{THANOS_HTTP}/api/v1/query", query=query, time=_s(end) if end else None)
    except Exception as e:
        return _err(e)
    return json.dumps(d.get("data", d), separators=(",", ":"))


RAW_TOOLS = ["query_loki", "query_tempo", "query_thanos"]

TOOL_DEFINITIONS = [
    {
        "type": "function",
        "function": {
            "name": "query_loki",
            "description": (
                "Run a LogQL query against Loki (logs). Log queries return lines; metric queries "
                "(count_over_time, rate, sum by) return series. Stream labels: service_name, "
                "service_namespace, k8s_* resource labels. Structured metadata (filter after a pipe): "
                "trace_id, span_id, severity_text. Example: "
                '{service_name="cart"} | severity_text="ERROR"'
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "LogQL query."},
                    "start": {"type": "string", "description": "ISO8601 start (default: fault injection time)."},
                    "end": {"type": "string", "description": "ISO8601 end (default: now)."},
                    "limit": {"type": "integer", "description": "Max log lines (default 100).", "default": 100},
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_tempo",
            "description": (
                "Run a TraceQL search against Tempo (traces), or fetch one full trace with trace_id. "
                "Attributes: resource.service.name, name, status (ok, error, unset), duration, "
                "span.<attribute>. Example: { resource.service.name = \"cart\" && status = error }"
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "TraceQL query (ignored when trace_id is set)."},
                    "trace_id": {"type": "string", "description": "Hex trace ID: return the whole trace."},
                    "start": {"type": "string", "description": "ISO8601 start (default: fault injection time)."},
                    "end": {"type": "string", "description": "ISO8601 end (default: now)."},
                    "limit": {"type": "integer", "description": "Max traces (default 20).", "default": 20},
                    "spans_per_spanset": {"type": "integer", "description": "Matching spans per trace (default 3, max 100).", "default": 3},
                },
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_thanos",
            "description": (
                "Run a PromQL query against Thanos (metrics). Instant query by default; give start "
                "(and optionally end, step) for a range query. Metric names use underscores in place "
                "of dots; the service label is service_name. Example: "
                "sum by (service_name) (rate(http_server_request_duration_seconds_count[5m]))"
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "PromQL query."},
                    "start": {"type": "string", "description": "ISO8601 start: makes it a range query."},
                    "end": {"type": "string", "description": "ISO8601 end (default: now)."},
                    "step": {"type": "string", "description": "Range query step (default 60s)."},
                },
                "required": ["query"],
            },
        },
    },
]


def execute(name: str, arguments: dict[str, Any], ctx: dict[str, Any]) -> str | None:
    """Run a telemetry tool on the siloed stores. None: not a telemetry tool, use the default."""
    since_ts = ctx.get("since_ts", "")
    if name == "search_logs":
        return search_logs(arguments.get("query", ""), arguments.get("since_ts", since_ts), arguments.get("limit", 20))
    if name == "search_traces":
        return search_traces(arguments.get("service_name"), arguments.get("since_ts", since_ts),
                             arguments.get("min_duration_ms"), arguments.get("limit", 20))
    if name == "search_metrics":
        return search_metrics(arguments.get("metric_name"), arguments.get("since_ts") or since_ts, arguments.get("limit", 50))
    if name == "compare_telemetry":
        from code.tools import context_engineering as _ctx
        fault_ts = arguments.get("fault_injection_ts") or ctx.get("fault_injection_ts") or since_ts
        return _ctx.compare_telemetry(fault_ts, arguments.get("minutes", 5), counts_fn=error_counts_by_service)
    if name == "query_loki":
        return query_loki(arguments.get("query", ""), arguments.get("start"), arguments.get("end"),
                          arguments.get("limit", 100), default_since=since_ts)
    if name == "query_tempo":
        return query_tempo(arguments.get("query"), arguments.get("trace_id"), arguments.get("start"),
                           arguments.get("end"), arguments.get("limit", 20), arguments.get("spans_per_spanset", 3),
                           default_since=since_ts)
    if name == "query_thanos":
        return query_thanos(arguments.get("query", ""), arguments.get("start"), arguments.get("end"), arguments.get("step"))
    return None
