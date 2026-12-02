"""
Siloed telemetry backend: the same agent tools as agent_tools.py, but backed by
Loki (logs), Tempo (traces) and Thanos (metrics) instead of ClickHouse.

Used when STORAGE_BACKEND=siloed (issue lfedgeai/AIOps#45). The high-level tools
(search_logs, search_traces, search_metrics, compare_telemetry) return the same
format as the ClickHouse versions. In place of query_clickhouse, the agent gets one
raw query tool per store (query_loki, query_tempo, query_thanos) and must correlate
the signals itself.

SILOED_TOOLS=compact (default: raw) makes the raw tools answer in the compact
tab-separated style of query_clickhouse, one row per log line, span or series, with
the store's bookkeeping left out; the query_loki description then also names the
`severity` stream label when Loki has it (setup.sh PROFILE=tuned).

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


# --- compact output (SILOED_TOOLS=compact) ----------------------------------

def compact_mode() -> bool:
    return os.environ.get("SILOED_TOOLS", "raw").strip().lower() == "compact"


_SEVERITY_VALUES: list[str] | None = None


def loki_severity_values() -> list[str]:
    """Values of the severity stream label (tuned profile), [] when Loki has no such label.
    The SDKs differ in case (info, ERROR), so the description lists what Loki holds."""
    global _SEVERITY_VALUES
    if _SEVERITY_VALUES is None:
        try:
            if "severity" not in (_get(f"{LOKI_HTTP}/loki/api/v1/labels").get("data") or []):
                _SEVERITY_VALUES = []
            else:
                start = int((datetime.now(timezone.utc) - timedelta(hours=1)).timestamp() * 1e9)
                _SEVERITY_VALUES = sorted(_get(f"{LOKI_HTTP}/loki/api/v1/label/severity/values", start=start).get("data") or [])
        except Exception:
            return []  # Loki not reachable: ask again next time
    return _SEVERITY_VALUES


MAX_SERIES = 50    # series per metric result, like a LIMIT
MAX_SPANS = 200    # spans of one trace
LINE_CHARS = 500   # as search_logs
# Loki returns these per stream; they repeat on every line and say nothing about the fault.
LOKI_NOISE = {"service_namespace", "service_instance_id", "k8s_replicaset_name", "k8s_daemonset_name",
              "k8s_container_name", "detected_level", "observed_timestamp", "flags"}


def _hms(ts: float) -> str:
    return datetime.fromtimestamp(float(ts), timezone.utc).strftime("%H:%M:%S")


def _labels(m: dict[str, Any], drop: set[str] = frozenset()) -> str:
    return ",".join(f"{k}={v}" for k, v in sorted(m.items()) if k not in drop and k != "__name__") or "-"


def _series_rows(result: list[dict[str, Any]], drop: set[str]) -> str:
    """Prometheus-style vector or matrix as one row per series: name, labels, values."""
    rows = []
    for s in result[:MAX_SERIES]:
        m = s.get("metric") or {}
        if "values" in s:
            pts = " ".join(f"{_hms(t)}={v}" for t, v in s["values"])
        else:
            t, v = s["value"]
            pts = f"{_hms(t)}={v}"
        rows.append(f"{m.get('__name__', '')}\t{_labels(m, drop)}\t{pts}")
    more = len(result) - MAX_SERIES
    if more > 0:
        rows.append(f"... {more} more series (narrow the query or aggregate with sum by)")
    return "name\tlabels\tvalues (time=value, UTC)\n" + "\n".join(rows)


def _loki_compact(d: dict[str, Any], limit: int) -> str:
    data = d["data"]
    if not data["result"]:
        return "Empty result."
    if data["resultType"] != "streams":
        return _series_rows(data["result"], LOKI_NOISE)
    rows = []
    for st in data["result"]:
        lab = st.get("stream") or {}
        sev = lab.get("severity") or lab.get("severity_text") or ""
        for ts, line in st["values"]:
            rows.append((int(ts), lab.get("service_name", ""), sev, lab.get("trace_id", ""), line))
    rows.sort(key=lambda r: -r[0])
    out = ["ts\tservice\tseverity\ttrace_id\tline"]
    out += [f"{_fmt_ns(t)}\t{svc}\t{sev}\t{tid}\t{line[:LINE_CHARS]}".replace("\n", " ")
            for t, svc, sev, tid, line in rows[: int(limit)]]
    return "\n".join(out)


def _attr_val(v: dict[str, Any]) -> str:
    for k in ("stringValue", "intValue", "doubleValue", "boolValue"):
        if k in v:
            return str(v[k])
    return json.dumps(v, separators=(",", ":"))


def _tempo_search_compact(d: dict[str, Any]) -> str:
    rows = []
    for t in d.get("traces") or []:
        sets = t.get("spanSets") or ([t["spanSet"]] if t.get("spanSet") else [])
        spans = [sp for ss in sets for sp in ss.get("spans") or []]
        if not spans:
            rows.append((int(t.get("startTimeUnixNano", 0)), t.get("traceID", ""), t.get("rootServiceName", ""),
                         t.get("rootTraceName", ""), "", float(t.get("durationMs", 0)), ""))
        for sp in spans:
            attrs = {a["key"]: _attr_val(a.get("value") or {}) for a in sp.get("attributes") or []}
            svc = attrs.pop("service.name", "")
            rows.append((int(sp["startTimeUnixNano"]), t.get("traceID", ""), t.get("rootServiceName", ""),
                         sp.get("name") or t.get("rootTraceName", ""), svc, int(sp.get("durationNanos", 0)) / 1e6,
                         ",".join(f"{k}={v}" for k, v in sorted(attrs.items()))))
    if not rows:
        return "Empty result."
    rows.sort(key=lambda r: -r[0])
    out = ["ts\ttrace_id\troot_service\tname\tservice\tduration_ms\tattributes"]
    out += [f"{_fmt_ns(t)}\t{tid}\t{root}\t{name}\t{svc}\t{ms:.1f}\t{attrs}" for t, tid, root, name, svc, ms, attrs in rows]
    return "\n".join(out)


# Span attributes worth showing for a fault: status codes, errors, the operation.
_KEY_ATTR = re.compile(r"status|error|exception|http\.route|url\.path|rpc\.method|db\.system|peer|server\.address")
_STATUS = {0: "unset", 1: "ok", 2: "error", "STATUS_CODE_UNSET": "unset", "STATUS_CODE_OK": "ok", "STATUS_CODE_ERROR": "error"}


def _hex_id(v: str) -> str:
    """Tempo's v2 trace API gives span IDs in base64; ClickHouse and the search API use hex."""
    if not v or re.fullmatch(r"[0-9a-f]+", v):
        return v
    try:
        import base64
        return base64.b64decode(v).hex()
    except Exception:
        return v


def _tempo_trace_compact(d: dict[str, Any]) -> str:
    rows = []
    for rs in (d.get("trace") or d).get("resourceSpans") or (d.get("trace") or d).get("batches") or []:
        res = {a["key"]: _attr_val(a.get("value") or {}) for a in (rs.get("resource") or {}).get("attributes") or []}
        for ss in rs.get("scopeSpans") or rs.get("instrumentationLibrarySpans") or []:
            for sp in ss.get("spans") or []:
                st = sp.get("status") or {}
                status = _STATUS.get(st.get("code", 0), str(st.get("code", "")))
                if st.get("message"):
                    status += f" ({st['message'][:200]})"
                attrs = {a["key"]: _attr_val(a.get("value") or {}) for a in sp.get("attributes") or []
                         if _KEY_ATTR.search(a["key"])}
                start = int(sp.get("startTimeUnixNano", 0))
                ms = (int(sp.get("endTimeUnixNano", start)) - start) / 1e6
                rows.append((start, res.get("service.name", ""), sp.get("name", ""), ms, status,
                             _hex_id(sp.get("spanId", "")), _hex_id(sp.get("parentSpanId", "")),
                             ",".join(f"{k}={v[:200]}" for k, v in sorted(attrs.items()))))
    if not rows:
        return "Trace not found."
    rows.sort(key=lambda r: r[0])
    out = ["ts\tservice\tname\tduration_ms\tstatus\tspan_id\tparent_id\tattributes"]
    out += [f"{_fmt_ns(t)}\t{svc}\t{name}\t{ms:.1f}\t{status}\t{sid}\t{pid}\t{attrs}"
            for t, svc, name, ms, status, sid, pid, attrs in rows[:MAX_SPANS]]
    if len(rows) > MAX_SPANS:
        out.append(f"... {len(rows) - MAX_SPANS} more spans")
    return "\n".join(out)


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
    end_ns = _ns(end) if end else _now_ns()
    # Compact: at most about 30 points per series, as a GROUP BY time bucket would give. Loki's
    # default step for a few minutes is 1 s, which returns hundreds of points per series.
    step = f"{max(15, (end_ns - _ns(start)) // 30 // 10**9)}s" if compact_mode() else None
    try:
        d = _get(f"{LOKI_HTTP}/loki/api/v1/query_range", query=query, start=_ns(start),
                 end=end_ns, limit=int(limit), direction="backward", step=step)
    except Exception as e:
        return _err(e)
    if compact_mode():
        return _loki_compact(d, limit)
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
    if compact_mode():
        return _tempo_trace_compact(d) if trace_id else _tempo_search_compact(d)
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
    if compact_mode():
        data = d.get("data", d)
        if data.get("resultType") == "scalar":
            return f"{_hms(data['result'][0])}={data['result'][1]}"
        return _series_rows(data.get("result") or [], STORE_LABELS) if data.get("result") else "Empty result."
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


def tool_definitions() -> list[dict[str, Any]]:
    """TOOL_DEFINITIONS, with the query_loki description for compact mode: names the severity
    stream label when Loki has it, and says what the tools return."""
    if not compact_mode():
        return TOOL_DEFINITIONS
    defs = json.loads(json.dumps(TOOL_DEFINITIONS))
    for t in defs:
        f = t["function"]
        if f["name"] == "query_loki":
            sev = loki_severity_values()
            if sev:
                f["description"] = (
                    "Run a LogQL query against Loki (logs). Log queries return one row per line "
                    "(ts, service, severity, trace_id, line); metric queries (count_over_time, rate, sum by) "
                    "return one row per series. Stream labels (fast, put them in the selector): service_name, "
                    f"severity (values: {', '.join(sev)}; case differs by service, use severity=~\"(?i)error\"), "
                    "k8s_* resource labels. Structured metadata (filter after a pipe): trace_id, span_id. Example: "
                    '{service_name="cart", severity=~"(?i)error"}')
            else:
                f["description"] = f["description"].replace(
                    "Log queries return lines;", "Log queries return one row per line (ts, service, severity, trace_id, line);")
        elif f["name"] == "query_tempo":
            f["description"] += (". Returns one row per span: search gives ts, trace_id, root service, name, "
                                 "service, duration and selected attributes; trace_id gives every span with status "
                                 "and key attributes.")
        elif f["name"] == "query_thanos":
            f["description"] += f". Returns one row per series (at most {MAX_SERIES}): name, labels, time=value pairs."
    return defs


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
