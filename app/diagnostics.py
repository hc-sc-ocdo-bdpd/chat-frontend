"""Allowlisted request metadata, without prompts, files, or reasoning text."""
from __future__ import annotations

import re
from collections import Counter
from typing import Any


def field(value: Any, name: str, default: Any = None) -> Any:
    return value.get(name, default) if isinstance(value, dict) else getattr(value, name, default)


def error_details(value: Any) -> dict[str, Any]:
    """Handle SDK exceptions, top-level SSE errors, and response.error."""
    response = field(value, "response")
    error = field(response, "error") or field(value, "error")
    body = field(value, "body")
    if not error and isinstance(body, dict):
        error = body.get("error", body)
    error = error or value
    code = field(error, "code")
    message = field(error, "message")
    if not message and isinstance(error, Exception):
        message = str(error)
    result = {
        "type": type(value).__name__,
        "code": str(code) if code is not None else None,
        "message": str(message or "The Azure response stream failed")[:4000],
        "http_status": field(value, "status_code"),
        "request_id": field(value, "request_id") or field(value, "_request_id"),
    }
    headers = field(response, "headers", {}) or {}
    for name in ("x-request-id", "apim-request-id", "x-ms-request-id"):
        if headers.get(name):
            result[name] = headers[name]
    # Azure sometimes only supplies the support ID inside the error message.
    match = re.search(r"request ID\s+([a-zA-Z0-9_-]+)", result["message"], re.I)
    if match:
        result["support_request_id"] = match.group(1)
        if not result["request_id"]:
            result["request_id"] = match.group(1)
    return {key: val for key, val in result.items() if val is not None}


def response_details(response: Any) -> dict[str, Any]:
    result = {name: field(response, name) for name in ("id", "status", "created_at", "model")}
    output = field(response, 'output') or []
    tools = [item for item in output if field(item, 'type') in {
        'code_interpreter_call', 'web_search_call', 'file_search_call', 'function_call'}]
    statuses = Counter((field(item, 'type'), field(item, 'status', 'unknown')) for item in tools)
    result['output_summary'] = {
        'item_count': len(output), 'tool_call_count': len(tools),
        'tool_status_counts': [dict(type=kind, status=status, count=count)
                               for (kind, status), count in statuses.items()],
        'container_count': len({field(item, 'container_id') for item in tools
                                if field(item, 'container_id')}),
    }
    execution = execution_summary(response)
    if execution["call_count"]:
        result['output_summary']['execution'] = execution
    if tools:
        result['output_summary']['last_tool'] = {
            key: field(tools[-1], key) for key in ('id', 'type', 'status')}
    reason = field(field(response, "incomplete_details"), "reason")
    if reason:
        result["incomplete_reason"] = reason
    if field(response, "error"):
        result["error"] = error_details(response)
    usage = field(response, "usage")
    result["usage"] = None
    if usage is not None:
        result["usage"] = {
            key: field(usage, key) for key in ("input_tokens", "output_tokens", "total_tokens")
        }
        for key, detail in (("input_tokens_details", "cached_tokens"),
                            ("output_tokens_details", "reasoning_tokens")):
            value = field(field(usage, key), detail)
            if value is not None:
                result["usage"][key] = {detail: value}
    return result


_EXECUTION_FAILURE_PATTERNS = {
    "out_of_memory": re.compile(r"\b(memoryerror|out of memory|oom|killed process)\b", re.I),
    "kernel_crash": re.compile(r"\b(kernel|execution environment|runtime|sandbox)\b.{0,80}\b(crash(?:ed)?|died|terminated|unavailable|no longer accepting)\b", re.I | re.S),
    "traceback": re.compile(r"traceback \(most recent call last\)", re.I),
}


def execution_summary(response: Any) -> dict[str, Any]:
    """Return safe Code Interpreter health signals without source code or file content."""
    output = field(response, "output") or []
    calls = [item for item in output if field(item, "type") == "code_interpreter_call"]
    statuses = Counter(str(field(item, "status", "unknown")) for item in calls)
    signals = Counter()
    for item in calls:
        fragments = []
        for entry in field(item, "outputs", []) or []:
            if isinstance(entry, str):
                fragments.append(entry)
            elif field(entry, "type") == "logs":
                fragments.append(str(field(entry, "logs", "")))
        text = "\n".join(fragments)
        for name, pattern in _EXECUTION_FAILURE_PATTERNS.items():
            if pattern.search(text):
                signals[name] += 1
    assistant_text = []
    for item in output:
        if field(item, "type") != "message" or field(item, "role") != "assistant":
            continue
        for part in field(item, "content", []) or []:
            if field(part, "type") == "output_text":
                assistant_text.append(str(field(part, "text", "")))
    text = "\n".join(assistant_text)
    for name in ("out_of_memory", "kernel_crash"):
        if _EXECUTION_FAILURE_PATTERNS[name].search(text):
            signals[name] += 1
    return {
        "call_count": len(calls),
        "status_counts": dict(statuses),
        "signals": dict(signals),
        "unhealthy": bool(signals.get("out_of_memory") or signals.get("kernel_crash")),
    }


def aggregate_usage(responses: list[dict[str, Any]]) -> dict[str, Any] | None:
    known = [row["usage"] for row in responses if isinstance(row.get("usage"), dict)]
    if not known:
        return None
    result: dict[str, Any] = {
        key: sum(row.get(key) or 0 for row in known)
        for key in ("input_tokens", "output_tokens", "total_tokens")
    }
    for key, detail in (("input_tokens_details", "cached_tokens"),
                        ("output_tokens_details", "reasoning_tokens")):
        result[key] = {detail: sum((row.get(key) or {}).get(detail, 0) for row in known)}
    result["responses_with_usage"] = len(known)
    result["responses_total"] = len(responses)
    result["complete"] = len(known) == len(responses)
    return result


def failure_message(response: Any) -> str:
    status = field(response, "status")
    if status == "incomplete":
        reason = field(field(response, "incomplete_details"), "reason", "unknown")
        if reason == "max_output_tokens":
            return ("Azure reached the output token limit, which also includes reasoning tokens. "
                    "The response is incomplete. Ask to continue if you want another request.")
        return f"Azure returned an incomplete response ({reason})."
    if status == "cancelled":
        return "Azure cancelled the response."
    return error_details(response)["message"]
