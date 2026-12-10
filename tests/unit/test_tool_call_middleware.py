"""ToolCallMiddleware: compact JSON tool results and one usage log line per call."""

import json
import logging
from types import SimpleNamespace

from mcp.types import CallToolResult, TextContent

from tool_call_middleware import ToolCallMiddleware, compact_json_text

STRUCTURED = {"status": "nonempty", "dimensions": {"GEO": ["FJ", "WS"]}, "name": "Fidji"}
PRETTY = json.dumps(STRUCTURED, indent=2)


def _ctx(method="tools/call", arguments=None, meta=None, client_name="ai-sdk-mcp-client"):
    session = SimpleNamespace(client_params=SimpleNamespace(client_info=SimpleNamespace(name=client_name)))
    return SimpleNamespace(
        method=method,
        params={"name": "probe_data_url", "arguments": arguments or {}},
        meta=meta,
        session=session,
    )


def _wire_result(text, structured=None, is_error=False):
    """The shape ServerRunner hands to middleware for tools/call."""
    result = {"content": [{"type": "text", "text": text}], "isError": is_error, "resultType": "complete"}
    if structured is not None:
        result["structuredContent"] = structured
    return result


async def test_json_text_is_compacted_and_structured_content_untouched(caplog):
    async def call_next(_ctx):
        return _wire_result(PRETTY, STRUCTURED)

    with caplog.at_level(logging.INFO, logger="sdmx.usage"):
        result = await ToolCallMiddleware()(
            _ctx(arguments={"endpoint": "SPC", "dataflow_id": "DF_POP", "filters": {"GEO": "FJ"}}), call_next
        )

    text = result["content"][0]["text"]
    assert json.loads(text) == STRUCTURED
    assert "\n" not in text and ", " not in text and len(text) < len(PRETTY)
    assert result["structuredContent"] == STRUCTURED

    record = json.loads(caplog.records[-1].getMessage())
    assert record["tool"] == "probe_data_url"
    assert record["endpoint"] == "SPC" and record["dataflow_id"] == "DF_POP"
    assert record["client"] == "ai-sdk-mcp-client"
    assert record["outcome"] == "nonempty"
    assert record["bytes"] == len(text.encode())
    assert "filters" not in record and "FJ" not in caplog.records[-1].getMessage()


async def test_tool_errors_are_logged_as_errors(caplog):
    async def call_next(_ctx):
        return _wire_result("Error executing tool probe_data_url", is_error=True)

    with caplog.at_level(logging.INFO, logger="sdmx.usage"):
        result = await ToolCallMiddleware()(_ctx(), call_next)

    assert result["content"][0]["text"] == "Error executing tool probe_data_url"
    assert json.loads(caplog.records[-1].getMessage())["outcome"] == "tool_error"


async def test_a_model_result_is_normalised_to_the_wire_shape():
    async def call_next(_ctx):
        return CallToolResult(content=[TextContent(type="text", text=PRETTY)], structured_content=STRUCTURED)

    result = await ToolCallMiddleware()(_ctx(), call_next)

    assert result["structuredContent"] == STRUCTURED
    assert "\n" not in result["content"][0]["text"]


async def test_2026_client_info_from_request_meta_wins(caplog):
    meta = {"io.modelcontextprotocol/clientInfo": {"name": "surfer", "version": "1"}}

    async def call_next(_ctx):
        return _wire_result("plain text, not JSON")

    with caplog.at_level(logging.INFO, logger="sdmx.usage"):
        result = await ToolCallMiddleware()(_ctx(meta=meta, client_name="legacy"), call_next)

    assert result["content"][0]["text"] == "plain text, not JSON"
    assert json.loads(caplog.records[-1].getMessage())["client"] == "surfer"


async def test_a_stateless_legacy_client_is_identified_by_user_agent(caplog):
    """Regression: on the stateless transport a 2025-era client's clientInfo
    arrives only with initialize, so every production usage line said
    client=null and the monitor could not be told apart from real users."""
    ctx = _ctx(client_name=None)
    ctx.request = SimpleNamespace(headers={"user-agent": "sdmx-monitor/0.1.0"})

    async def call_next(_ctx):
        return _wire_result("{}")

    with caplog.at_level(logging.INFO, logger="sdmx.usage"):
        await ToolCallMiddleware()(ctx, call_next)

    record = json.loads(caplog.records[-1].getMessage())
    assert record["client"] is None
    assert record["user_agent"] == "sdmx-monitor/0.1.0"


def test_http_mode_keeps_info_off_stderr_and_errors_on_it(capsys):
    """Railway labels every stderr line an error: in HTTP mode routine INFO
    lines must go to stdout, while real warnings and errors stay on stderr."""
    from main_server import _configure_http_logging

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    try:
        _configure_http_logging(logging.INFO)
        log = logging.getLogger("sdmx.test")
        log.info("routine")
        log.error("broken")
    finally:
        root.handlers[:], root.level = saved_handlers, saved_level

    out, err = capsys.readouterr()
    assert "routine" in out and "routine" not in err
    assert "broken" in err and "broken" not in out


async def test_other_methods_pass_through_untouched():
    sentinel = {"tools": []}

    async def call_next(_ctx):
        return sentinel

    assert await ToolCallMiddleware()(_ctx(method="tools/list"), call_next) is sentinel


def test_compaction_leaves_non_json_and_invalid_json_alone():
    assert compact_json_text("Error: something failed") == "Error: something failed"
    assert compact_json_text("{not json") == "{not json"
    assert compact_json_text('{\n  "a": "Fidji ü"\n}') == '{"a":"Fidji ü"}'
