"""Server middleware for tools/call: compact JSON results and one usage log line per call.

MCPServer serialises a tool's Pydantic result into the text content with
``indent=2``. Clients such as the Vercel AI SDK hand that text to the model, so
the indentation is paid for in tokens on every later model step (about 30% of
a typical result). The middleware re-serialises JSON text content without
whitespace or null fields; ``structuredContent`` is left untouched.

Each tools/call also emits one JSON line on the ``sdmx.usage`` logger: tool,
endpoint, dataflow, client, duration, response size and outcome. ``client`` is
the clientInfo name; a 2025-era client on the stateless HTTP transport sends
that only with ``initialize``, so for its tool calls the line carries the HTTP
``user_agent`` instead. Argument values other than ``endpoint`` and
``dataflow_id`` are not logged. A tool run through ``more_tools`` is logged as
``runs``, with that tool's endpoint, dataflow and outcome.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from typing import Any

from mcp.server.context import CallNext, HandlerResult, ServerMiddleware, ServerRequestContext
from mcp.types import CLIENT_INFO_META_KEY, CallToolResult

usage_logger = logging.getLogger("sdmx.usage")


def configure_usage_log(stream: Any = None) -> None:
    """Write usage records to `stream` (default stderr) as bare JSON lines, one per call.

    The SDK's console handler wraps long records over several lines with
    timestamps, which log stores cannot parse as JSON. Called from the server's
    entry point, not at import, so tests and embedders keep normal propagation.
    """
    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler.setFormatter(logging.Formatter("%(message)s"))
    usage_logger.addHandler(handler)
    usage_logger.setLevel(logging.INFO)
    usage_logger.propagate = False


def compact_json_text(text: str) -> str:
    """Return ``text`` re-serialised without whitespace when it is a JSON object or array."""
    if not text or text[0] not in "{[":
        return text
    try:
        value = json.loads(text)
    except ValueError:
        return text
    return json.dumps(_without_nulls(value), separators=(",", ":"), ensure_ascii=False)


def _without_nulls(value: Any) -> Any:
    """Drop null object fields: absent says the same for fewer tokens. List items stay."""
    if isinstance(value, dict):
        return {k: _without_nulls(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_without_nulls(v) for v in value]
    return value


def _client_name(ctx: ServerRequestContext[Any, Any]) -> str | None:
    meta = ctx.meta
    info = meta.get(CLIENT_INFO_META_KEY) if isinstance(meta, dict) else None
    if isinstance(info, dict) and info.get("name"):
        return str(info["name"])
    params = getattr(ctx.session, "client_params", None)
    client_info = getattr(params, "client_info", None)
    return getattr(client_info, "name", None)


def _user_agent(ctx: ServerRequestContext[Any, Any]) -> str | None:
    """The HTTP User-Agent of the request, when it came over HTTP."""
    headers = getattr(getattr(ctx, "request", None), "headers", None)
    agent = headers.get("user-agent") if headers is not None else None
    return agent[:120] if agent else None


def _outcome(result: dict[str, Any]) -> str:
    if result.get("isError"):
        return "tool_error"
    structured = result.get("structuredContent")
    if isinstance(structured, dict) and isinstance(structured.get("result"), dict):
        structured = structured["result"]  # what more_tools ran
    if isinstance(structured, dict) and isinstance(structured.get("status"), str):
        return structured["status"]
    return "ok"


# Added with the core listing, when no application read their results yet. For
# these, structuredContent is trimmed too: some clients give the model that
# instead of the text. For older tools, applications may expect every field.
_TRIMMED_TOOLS = frozenset({"find_data", "describe_data", "get_observations"})


def _without_empty(structured: dict[str, Any]) -> dict[str, Any]:
    return {
        k: v
        for k, v in _without_nulls(structured).items()
        # 0 is an answer. A search without matches keeps its (required) empty list.
        if k == "dataflows" or not (v is False or v == "" or v == [] or v == {})
    }


class ToolCallMiddleware(ServerMiddleware[Any]):
    """Compact JSON text content of tools/call results and log one usage line per call."""

    async def __call__(self, ctx: ServerRequestContext[Any, Any], call_next: CallNext) -> HandlerResult:
        if ctx.method != "tools/call":
            return await call_next(ctx)

        params = ctx.params or {}
        arguments = params.get("arguments") or {}
        inner = arguments.get("arguments") if params.get("name") == "more_tools" else None
        named = inner if isinstance(inner, dict) else arguments
        record: dict[str, Any] = {
            "tool": params.get("name"),
            "endpoint": named.get("endpoint"),
            "dataflow_id": named.get("dataflow_id"),
            "client": _client_name(ctx),
        }
        if record["client"] is None:
            record["user_agent"] = _user_agent(ctx)
        start = time.perf_counter()
        try:
            result = await call_next(ctx)
        except Exception as exc:
            record.update(ms=round((time.perf_counter() - start) * 1000), outcome="exception:" + type(exc).__name__)
            usage_logger.info(json.dumps(record))
            raise

        # The runner hands middleware the wire-shaped dict; a model is normalised to it.
        if isinstance(result, CallToolResult):
            result = result.model_dump(by_alias=True, mode="json", exclude_none=True)
        structured = result.get("structuredContent") if isinstance(result, dict) else None
        if record["tool"] in _TRIMMED_TOOLS and isinstance(structured, dict):
            structured = _without_empty(structured)
            text = json.dumps(structured, separators=(",", ":"), ensure_ascii=False)
            result = {
                **result,
                "structuredContent": structured,
                "content": [{"type": "text", "text": text}],
            }
        if isinstance(result, dict) and isinstance(result.get("content"), list):
            content = [
                {**block, "text": compact_json_text(block["text"])}
                if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str)
                else block
                for block in result["content"]
            ]
            result = {**result, "content": content}
            record["bytes"] = sum(
                len(block["text"].encode()) for block in content if isinstance(block, dict) and block.get("type") == "text"
            )
            record["outcome"] = _outcome(result)
            # Only a tool that exists gives a result, so no free text is logged.
            if inner is not None and isinstance(structured, dict) and "result" in structured:
                record["runs"] = arguments.get("name")

        record["ms"] = round((time.perf_counter() - start) * 1000)
        record.setdefault("outcome", type(result).__name__)
        usage_logger.info(json.dumps(record))
        return result
