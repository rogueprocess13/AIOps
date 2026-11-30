#!/usr/bin/env python3
"""
Claude Opus 5.5 Agent: AIOps failure detection with native tool use on the Anthropic API.

Same loop, prompts, tools and harness hooks as the other agents (glm_53_flash_agent is the
template); only the model call differs. The history is kept in the OpenAI message shape the
shared helpers (rag_force, execute_gate) write, and converted to Anthropic messages on each
request. Assistant turns keep the API's own content blocks, so thinking blocks go back
unchanged.

Cost: adaptive thinking (always on for this model) at OPUS_EFFORT, prompt caching on the
growing prefix, and the per-round token usage priced in signals.llm_cost.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import traceback
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from code.agents.ai_metrics import RoundMetrics, render_ai_metrics_text
from code.agents.model_context import build_ai_metrics
from code.agents.mlflow_agent_logging import (
    log_agent_trace_error_to_mlflow,
    log_agent_trace_to_mlflow,
    mlflow_context_fields,
    serialize_messages_for_mlflow,
    serialize_tool_calls_for_mlflow,
)
from code.agents.mlflow_config import mlflow_tracking_uri
from code.agents.remediation_signals import (
    finalize_remediation_timings,
    remediation_into_signals,
    stamp_detection_claim,
)
from code.agents.tracing import trace_tool_call
from code.agents.rag_force import (
    block_final_json_during_rag_phase,
    execute_forced_rag,
    rag_phase_user_nudge,
    resolve_tools_for_round,
)
from code.agents.execute_gate import (
    flatten_suggested_remediations,
    maybe_block_final_for_execute_gate,
)
from code.agents.prompts import BASE_SYSTEM_PROMPT, resolve_user_prompt
from code.tools.tool_profiles import (
    active_profile_name,
    execute_tool_gated,
    resolve_tool_definitions,
    system_prompt_for_profile,
)

CLICKHOUSE_HTTP = os.environ.get("CLICKHOUSE_HTTP", "http://127.0.0.1:8123")

OPUS_MODEL = os.environ.get("OPUS_MODEL", "claude-opus-5-5")
# Thinking is always on for Opus 5.5; effort is the only depth control (API default: medium).
OPUS_EFFORT = os.environ.get("OPUS_EFFORT", "high")
OPUS_MAX_TOKENS = int(os.environ.get("OPUS_MAX_TOKENS", "16000"))
MAX_TOOL_ITERATIONS = int(os.environ.get("MAX_TOOL_ITERATIONS", "20"))
AGENT = "opus_55_agent"

# USD per million tokens, Anthropic first-party prices for claude-opus-5-5. Cache writes use
# the 5-minute TTL (1.25x input). Override with OPUS_PRICE_* if the price list changes.
PRICE = {
    "input": float(os.environ.get("OPUS_PRICE_INPUT", "4.00")),
    "output": float(os.environ.get("OPUS_PRICE_OUTPUT", "20.00")),
    "cache_read": float(os.environ.get("OPUS_PRICE_CACHE_READ", "0.20")),
    "cache_write": float(os.environ.get("OPUS_PRICE_CACHE_WRITE", "5.00")),
}


@dataclass
class DetectionResult:
    detected: bool
    first_alert_time: str | None
    confidence: float
    suggested_root_cause: str | None
    suggested_remediations: list[str]
    signals: dict[str, Any]
    llm_invoked: bool = False


def _get_system_prompt() -> str:
    return system_prompt_for_profile(active_profile_name(), BASE_SYSTEM_PROMPT)


def _truncate_tool_result(text: str, max_chars: int = 14_000) -> str:
    if not text or len(text) <= max_chars:
        return text
    return text[: max_chars - 80] + "\n... [truncated for context size] ..."


def _anthropic_tools(openai_tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """OpenAI function definitions -> Anthropic tool definitions (sorted: stable cache prefix)."""
    out = []
    for t in openai_tools:
        fn = t.get("function", {})
        out.append({
            "name": fn.get("name", ""),
            "description": fn.get("description", ""),
            "input_schema": fn.get("parameters") or {"type": "object", "properties": {}},
        })
    return sorted(out, key=lambda x: x["name"])


def _to_anthropic_messages(messages: list[dict[str, Any]]) -> tuple[str, list[dict[str, Any]]]:
    """OpenAI-shaped history (as the shared helpers write it) -> (system, Anthropic messages).

    Assistant turns from this agent carry `_anthropic_content` (the API's own blocks, thinking
    included) and are sent back unchanged. Tool results and user text that follow each other
    are merged into one user message, tool results first, as the API requires.
    """
    system = ""
    out: list[dict[str, Any]] = []

    def push(role: str, blocks: list[dict[str, Any]]) -> None:
        if not blocks:
            return
        if out and out[-1]["role"] == role:
            out[-1]["content"].extend(blocks)
        else:
            out.append({"role": role, "content": list(blocks)})

    for m in messages:
        role = m.get("role")
        if role == "system":
            system = str(m.get("content") or "")
        elif role == "user":
            push("user", [{"type": "text", "text": str(m.get("content") or "")}])
        elif role == "tool":
            push("user", [{"type": "tool_result", "tool_use_id": m.get("tool_call_id", ""),
                           "content": str(m.get("content") or "")}])
        elif role == "assistant":
            if m.get("_anthropic_content"):
                push("assistant", m["_anthropic_content"])
                continue
            blocks: list[dict[str, Any]] = []
            if m.get("content"):
                blocks.append({"type": "text", "text": str(m["content"])})
            for tc in m.get("tool_calls") or []:
                fn = tc.get("function", {})
                try:
                    args = json.loads(fn.get("arguments") or "{}")
                except json.JSONDecodeError:
                    args = {}
                blocks.append({"type": "tool_use", "id": tc.get("id", ""), "name": fn.get("name", ""),
                               "input": args})
            push("assistant", blocks)
    return system, out


class _Cost:
    """Token usage and USD cost summed over all rounds of one run."""

    def __init__(self) -> None:
        self.input = self.output = self.cache_read = self.cache_write = 0
        self.requests = 0

    def add(self, usage: Any) -> None:
        self.requests += 1
        self.input += getattr(usage, "input_tokens", 0) or 0
        self.output += getattr(usage, "output_tokens", 0) or 0
        self.cache_read += getattr(usage, "cache_read_input_tokens", 0) or 0
        self.cache_write += getattr(usage, "cache_creation_input_tokens", 0) or 0

    def to_dict(self) -> dict[str, Any]:
        usd = (self.input * PRICE["input"] + self.output * PRICE["output"]
               + self.cache_read * PRICE["cache_read"] + self.cache_write * PRICE["cache_write"]) / 1e6
        return {
            "model": OPUS_MODEL, "effort": OPUS_EFFORT, "requests": self.requests,
            "input_tokens": self.input, "output_tokens": self.output,
            "cache_read_input_tokens": self.cache_read, "cache_creation_input_tokens": self.cache_write,
            "usd": round(usd, 6), "price_per_mtok": PRICE,
        }


def run_agentic_loop(
    ch_http: str,
    since_ts: str,
    mlflow_run_id: str | None = None,
) -> dict[str, Any]:
    tool_ctx: dict[str, Any] = {
        "ch_http": ch_http,
        "since_ts": since_ts,
        "mlflow_run_id": mlflow_run_id or os.environ.get("MLFLOW_RUN_ID"),
        "tool_profile": active_profile_name(),
        "remediation_steps": [],
        "tool_calls_log": [],
        "thinking_log": [],
        "llm_rounds": [],
    }

    tools = resolve_tool_definitions()
    system_prompt = _get_system_prompt()
    user_msg = resolve_user_prompt(since_ts)
    cost = _Cost()

    def _mlflow_preview(text: str, max_chars: int = 12_000) -> str:
        if len(text) <= max_chars:
            return text
        return text[: max_chars - 60] + "\n... [truncated for MLflow]"

    def _log_to_mlflow(
        prompts: dict | None = None,
        tool_calls: list | None = None,
        thinking: list | None = None,
    ) -> None:
        run_id = tool_ctx.get("mlflow_run_id") or os.environ.get("MLFLOW_RUN_ID")
        if not run_id:
            return
        uri = mlflow_tracking_uri()
        prompts_payload: dict[str, Any] = {
            "system_prompt": system_prompt,
            "user_prompt": user_msg,
            "since_ts": since_ts,
            "tool_profile": tool_ctx.get("tool_profile"),
            "anthropic_model": OPUS_MODEL,
            "anthropic_effort": OPUS_EFFORT,
            "registered_tool_names": [t.get("function", {}).get("name") for t in tools],
            "conversation_messages": serialize_messages_for_mlflow(messages),
            "llm_cost": cost.to_dict(),
            **mlflow_context_fields(),
        }
        if prompts:
            prompts_payload.update(prompts)
        tc_log = tool_calls if tool_calls is not None else tool_ctx.get("tool_calls_log", [])
        th_log = thinking if thinking is not None else tool_ctx.get("thinking_log", [])
        try:
            log_agent_trace_to_mlflow(
                run_id=run_id,
                tracking_uri=uri,
                prompts=prompts_payload,
                tool_calls=list(tc_log),
                thinking=list(th_log) if th_log else None,
                llm_rounds=list(tool_ctx.get("llm_rounds", [])),
            )
        except Exception as e:
            print(f"[agent] MLflow logging failed: {type(e).__name__}: {e}", file=sys.stderr)
            try:
                log_agent_trace_error_to_mlflow(
                    run_id=run_id,
                    tracking_uri=uri,
                    error_payload={
                        "phase": "mlflow_logging_error",
                        "error": str(e),
                        "type": type(e).__name__,
                        "traceback": traceback.format_exc(),
                    },
                )
            except Exception as inner:
                print(
                    f"[agent] MLflow error-path log also failed: {type(inner).__name__}: {inner}",
                    file=sys.stderr,
                )

    messages: list[dict[str, Any]] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_msg},
    ]

    _log_to_mlflow()

    try:
        import anthropic
    except ImportError:
        _log_to_mlflow(prompts={"agent_note": "anthropic package not installed; LLM not invoked"})
        return {"detected": False, "confidence": 0.0, "suggested_root_cause": None, "suggested_remediations": [], "llm_invoked": False}

    # Credentials from the environment (ANTHROPIC_API_KEY). Retries cover 429/5xx/connection errors.
    client = anthropic.Anthropic(timeout=300.0, max_retries=4)
    all_round_metrics: list[RoundMetrics] = []

    def _finalize(result: dict[str, Any]) -> dict[str, Any]:
        finalize_remediation_timings(tool_ctx, result)
        metrics = build_ai_metrics(all_round_metrics, "", "", OPUS_MODEL)
        result["ai_metrics"] = metrics
        result["ai_metrics_rounds"] = [rm.to_dict() for rm in all_round_metrics]
        result["llm_cost"] = cost.to_dict()
        print(f"[{AGENT}] cost: {json.dumps(result['llm_cost'])}", file=sys.stderr, flush=True)
        if tool_ctx.get("remediation_executed_time"):
            result["remediation_executed_time"] = tool_ctx["remediation_executed_time"]
        if tool_ctx.get("detection_timestamp"):
            result["detection_timestamp"] = tool_ctx["detection_timestamp"]
        run_id = tool_ctx.get("mlflow_run_id") or os.environ.get("MLFLOW_RUN_ID")
        if run_id:
            try:
                from mlflow.tracking import MlflowClient
                from code.agents.mlflow_agent_logging import _ensure_mlflow_tls_env, _log_text_artifact
                _ensure_mlflow_tls_env()
                uri = mlflow_tracking_uri()
                _c = MlflowClient(uri)
                _log_text_artifact(_c, run_id, render_ai_metrics_text(all_round_metrics, metrics), "agent_ai_metrics.txt")
                _c.log_metric(run_id, "llm_cost_usd", result["llm_cost"]["usd"])
            except Exception as e:
                print(f"[agent] ai_metrics artifact failed: {e}", file=sys.stderr, flush=True)
        return result

    def _fail(reason: str) -> dict[str, Any]:
        _log_to_mlflow(tool_calls=tool_ctx.get("tool_calls_log"), thinking=tool_ctx.get("thinking_log"))
        return _finalize({
            "detected": False,
            "confidence": 0.0,
            "suggested_root_cause": None,
            "suggested_remediations": tool_ctx.get("remediation_steps", []),
            "llm_invoked": True,
            "llm_error": reason,
        })

    for round_idx in range(MAX_TOOL_ITERATIONS):
        print(
            f"[{AGENT}] LLM round {round_idx + 1}/{MAX_TOOL_ITERATIONS} (model={OPUS_MODEL}, effort={OPUS_EFFORT})",
            file=sys.stderr,
            flush=True,
        )
        req_messages_snapshot = serialize_messages_for_mlflow(messages)
        rm = RoundMetrics(round_idx=round_idx + 1, model=OPUS_MODEL)
        all_round_metrics.append(rm)

        # Forced tool choice is a 400 on this model: the forced-RAG round is steered by the
        # helper's user nudge, and execute_forced_rag runs the tool if the model skips it.
        rag_phase_user_nudge(messages, round_idx, tool_ctx.get("tool_calls_log", []))
        round_tools = resolve_tools_for_round(
            round_idx, tool_ctx.get("tool_calls_log", []), tool_ctx.get("tool_profile")
        )
        system, a_messages = _to_anthropic_messages(messages)

        try:
            rm.mark_request_start()
            response = client.messages.create(
                model=OPUS_MODEL,
                max_tokens=OPUS_MAX_TOKENS,
                system=system,
                messages=a_messages,
                tools=_anthropic_tools(round_tools) if round_tools else anthropic.omit,
                thinking={"type": "adaptive"},
                output_config={"effort": OPUS_EFFORT},
                cache_control={"type": "ephemeral"},  # caches the growing prefix each round
            )
            rm.mark_first_token()
            rm.mark_response_end()
        except anthropic.APIError as e:
            tool_ctx["llm_rounds"].append({
                "round": round_idx + 1,
                "model": OPUS_MODEL,
                "request_messages": req_messages_snapshot,
                "api_error": f"{type(e).__name__}: {e}",
            })
            return _fail(f"{type(e).__name__}: {e}")

        u = response.usage
        cost.add(u)
        rm.prompt_tokens = (u.input_tokens or 0) + (u.cache_read_input_tokens or 0) + (u.cache_creation_input_tokens or 0)
        rm.completion_tokens = u.output_tokens or 0
        rm.total_tokens = rm.prompt_tokens + rm.completion_tokens

        blocks = [b.to_dict() for b in response.content]
        content = "".join(b.text for b in response.content if b.type == "text")
        tool_uses = [b for b in response.content if b.type == "tool_use"]
        if content.strip():
            tool_ctx["thinking_log"].append({"step": len(tool_ctx["thinking_log"]) + 1, "content": content})

        def _append_llm_round(
            *,
            tool_executions: list[dict[str, Any]] | None = None,
            note: str | None = None,
        ) -> None:
            entry: dict[str, Any] = {
                "round": round_idx + 1,
                "model": OPUS_MODEL,
                "request_messages": req_messages_snapshot,
                "assistant_content": (content or "")[:100_000],
                "native_tool_calls_from_api": [{"id": t.id, "name": t.name, "input": t.input} for t in tool_uses],
                "stop_reason": response.stop_reason,
                "usage": u.to_dict(),
            }
            if tool_executions is not None:
                entry["tool_executions"] = tool_executions
            if note:
                entry["note"] = note
            tool_ctx["llm_rounds"].append(entry)

        if response.stop_reason == "refusal":
            details = response.stop_details.to_dict() if response.stop_details else {}
            _append_llm_round(note=f"refusal {details}")
            return _fail(f"refusal: {details}")

        if response.stop_reason == "max_tokens":
            # A tool call cut off at max_tokens can parse as a valid partial object: do not run it.
            # The turn stays in the history unchanged (append-only, so its thinking stays valid);
            # each cut-off call gets an error result instead.
            _append_llm_round(note="max_tokens: tool calls not run, model asked to continue")
            messages.append({"role": "assistant", "content": content or None, "_anthropic_content": blocks})
            for t in tool_uses:
                messages.append({"role": "tool", "tool_call_id": t.id,
                                 "content": "Error: not run, your reply was cut off at the output limit."})
            messages.append({"role": "user", "content": "Your last reply was cut off at the output limit. "
                             "Continue with a shorter reply: one tool call, or the final JSON."})
            continue

        if tool_uses:
            messages.append({
                "role": "assistant",
                "content": content or None,
                "tool_calls": [{"id": t.id, "type": "function",
                                "function": {"name": t.name, "arguments": json.dumps(t.input)}} for t in tool_uses],
                "_anthropic_content": blocks,
            })
            tool_exec_log: list[dict[str, Any]] = []
            for t in tool_uses:
                name, args = t.name, (t.input if isinstance(t.input, dict) else {})
                print(f"[{AGENT}] tool {name} (native)", file=sys.stderr, flush=True)
                t_tool = time.monotonic()
                with trace_tool_call(name, args) as span_data:
                    result = _truncate_tool_result(execute_tool_gated(name, args, tool_ctx))
                    span_data["result_preview"] = result[:500]
                rm.record_tool_exec(name, time.monotonic() - t_tool)
                tool_ctx["tool_calls_log"].append({
                    "name": name,
                    "arguments": args,
                    "result_preview": _mlflow_preview(str(result)),
                })
                tool_exec_log.append(
                    {"name": name, "arguments": args, "result_preview": _mlflow_preview(str(result))}
                )
                messages.append({"role": "tool", "tool_call_id": t.id, "content": result})
            _append_llm_round(tool_executions=tool_exec_log)
            _log_to_mlflow(
                tool_calls=tool_ctx.get("tool_calls_log"),
                thinking=tool_ctx.get("thinking_log"),
            )
            continue

        # No tool call: the assistant turn goes into the history before any nudge or forced tool.
        messages.append({"role": "assistant", "content": content or None, "_anthropic_content": blocks})

        if block_final_json_during_rag_phase(tool_ctx.get("tool_calls_log", [])):
            if execute_forced_rag(
                tool_ctx,
                messages,
                execute_tool_gated,
                truncate_fn=_truncate_tool_result,
                mlflow_preview_fn=_mlflow_preview,
            ):
                _append_llm_round(note="forced_rag_harness_fallback")
                _log_to_mlflow(
                    tool_calls=tool_ctx.get("tool_calls_log"),
                    thinking=tool_ctx.get("thinking_log"),
                )
                continue

        raw_content = content.strip()
        if raw_content:
            parse_content = re.sub(r"^```(?:json)?\s*", "", raw_content)
            parse_content = re.sub(r"\s*```\s*$", "", parse_content)
            try:
                parsed = json.loads(parse_content)
                if not isinstance(parsed, dict):
                    raise json.JSONDecodeError("expected object", parse_content, 0)
                stamp_detection_claim(parsed, tool_ctx)
                if maybe_block_final_for_execute_gate(parsed, tool_ctx, messages):
                    _append_llm_round(note="execute_gate_blocked_final_json")
                    _log_to_mlflow(
                        tool_calls=tool_ctx.get("tool_calls_log"),
                        thinking=tool_ctx.get("thinking_log"),
                    )
                    continue
                remediations = flatten_suggested_remediations(
                    tool_ctx.get("remediation_steps") or parsed.get("suggested_remediations", [])
                )
                _append_llm_round(note="final_detection_json")
                _log_to_mlflow(
                    tool_calls=tool_ctx.get("tool_calls_log"),
                    thinking=tool_ctx.get("thinking_log"),
                )
                return _finalize({
                    "detected": bool(parsed.get("detected", False)),
                    "confidence": float(parsed.get("confidence", 0.0)),
                    "suggested_root_cause": parsed.get("suggested_root_cause") or None,
                    "suggested_remediations": remediations,
                    "llm_invoked": True,
                })
            except json.JSONDecodeError:
                _append_llm_round(note="non_json_assistant_text_nudge_follows")
                _log_to_mlflow(
                    tool_calls=tool_ctx.get("tool_calls_log"),
                    thinking=tool_ctx.get("thinking_log"),
                )
                messages.append({
                    "role": "user",
                    "content": "Reply with only the final JSON object (no markdown): "
                    '{"detected": true|false, "confidence": 0.0-1.0, "suggested_root_cause": "...", "suggested_remediations": ["..."]}',
                })
                continue

        _append_llm_round(note="empty_or_unparsed_assistant_message")
        _log_to_mlflow(
            tool_calls=tool_ctx.get("tool_calls_log"),
            thinking=tool_ctx.get("thinking_log"),
        )
        return _finalize({
            "detected": False,
            "confidence": 0.0,
            "suggested_root_cause": None,
            "suggested_remediations": tool_ctx.get("remediation_steps", []),
            "llm_invoked": True,
        })

    _log_to_mlflow(
        tool_calls=tool_ctx.get("tool_calls_log"),
        thinking=tool_ctx.get("thinking_log"),
    )
    return _finalize({
        "detected": False,
        "confidence": 0.0,
        "suggested_root_cause": None,
        "suggested_remediations": tool_ctx.get("remediation_steps", []),
        "llm_invoked": True,
    })


def run_detection(
    ch_http: str,
    since_ts: str,
    mlflow_run_id: str | None = None,
) -> DetectionResult:
    llm_result = run_agentic_loop(ch_http, since_ts, mlflow_run_id)
    detected = llm_result.get("detected", False)

    signals: dict[str, Any] = {}
    for key in ("ai_metrics", "ai_metrics_rounds", "remediation_executed_time", "llm_cost", "llm_error"):
        if llm_result.get(key):
            signals[key] = llm_result[key]
    remediation_into_signals(llm_result, signals)
    detection_timestamp = llm_result.get("detection_timestamp")
    if not detection_timestamp and detected:
        detection_timestamp = datetime.now(timezone.utc).isoformat()
    signals["detection_timestamp"] = detection_timestamp

    return DetectionResult(
        detected=detected,
        first_alert_time=detection_timestamp,
        confidence=llm_result.get("confidence", 0.0),
        suggested_root_cause=llm_result.get("suggested_root_cause"),
        suggested_remediations=llm_result.get("suggested_remediations", []),
        signals=signals,
        llm_invoked=llm_result.get("llm_invoked", False),
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="Claude Opus 5.5 AIOps Agent (native tool use)")
    ap.add_argument("--since", required=True, help="ISO8601 timestamp for detection window start")
    ap.add_argument("--json", action="store_true", help="Output JSON to stdout")
    args = ap.parse_args()

    try:
        ch_http = os.environ.get("CLICKHOUSE_HTTP", CLICKHOUSE_HTTP)
        mlflow_run_id = os.environ.get("MLFLOW_RUN_ID")
        result = run_detection(ch_http, args.since, mlflow_run_id)

        if args.json:
            print(json.dumps(asdict(result), indent=2), flush=True)
        else:
            print(f"detected={result.detected} confidence={result.confidence:.2f}")
            if result.suggested_root_cause:
                print(f"root_cause={result.suggested_root_cause}")
            for r in result.suggested_remediations:
                print(f"  - {r}")

        return 0 if result.detected else 1
    except Exception as e:
        traceback.print_exc(file=sys.stderr)
        if args.json:
            fatal = DetectionResult(
                detected=False,
                first_alert_time=None,
                confidence=0.0,
                suggested_root_cause=None,
                suggested_remediations=[],
                signals={"agent_fatal": type(e).__name__, "detail": str(e)[:2000]},
                llm_invoked=False,
            )
            print(json.dumps(asdict(fatal), indent=2), flush=True)
        return 2


if __name__ == "__main__":
    sys.exit(main())
