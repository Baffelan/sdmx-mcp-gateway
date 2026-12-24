"""tools/list as clients see it: compact, complete by default, short on request."""

import json
import logging

import pytest
from mcp import Client

import main_server
from tool_call_middleware import compact_json_text
from tool_list_middleware import CORE_TOOLS, SURFER_TOOLS, compact_schema


async def _listed():
    async with Client(main_server.mcp) as client:
        return {t.name: t for t in (await client.list_tools()).tools}


async def test_the_default_listing_has_every_query_tool_and_no_generated_titles():
    tools = await _listed()
    assert set(tools) - {"run_sdmx_script"} == set(main_server.CODE_MODE_TOOLS)
    schema = tools["probe_data_url"].input_schema
    assert "title" not in schema
    assert schema["properties"]["agency_id"] == {"type": "string"}
    assert schema["properties"]["timeout_ms"] == {"default": 10000, "type": "integer"}


async def test_the_core_listing_is_short_and_reaches_the_rest(monkeypatch):
    monkeypatch.setenv("SDMX_TOOL_PROFILE", "core")
    tools = await _listed()
    assert set(tools) - {"run_sdmx_script"} == set(CORE_TOOLS)
    assert "agency_id" not in tools["get_observations"].input_schema["properties"]
    size = sum(
        len(json.dumps([tools[n].name, tools[n].description, tools[n].input_schema]))
        for n in CORE_TOOLS
    )
    assert size < 3_500  # about 700 tokens, re-sent on every model step
    async with Client(main_server.mcp) as client:
        listed = json.loads((await client.call_tool("more_tools", {})).content[0].text)["tools"]
        assert set(listed) == set(main_server.CODE_MODE_TOOLS) - set(CORE_TOOLS)
        described = await client.call_tool("more_tools", {"name": "get_codelist"})
        assert "codelist_id" in described.content[0].text
        ran = await client.call_tool(
            "more_tools", {"name": "get_current_endpoint", "arguments": {}}
        )
        assert json.loads(ran.content[0].text)["result"]["key"] == "SPC"
        wrong = await client.call_tool(
            "more_tools", {"name": "get_codelist", "arguments": {"nope": 1}}
        )
        assert "Error" in wrong.content[0].text
        unknown = await client.call_tool("more_tools", {"name": "rm"})
        assert "no tool named rm" in unknown.content[0].text


async def test_the_surfer_listing_has_every_tool_its_code_looks_up(monkeypatch):
    """Surfer throws "MCP tool not found" for a tool it needs that is not listed."""
    monkeypatch.setenv("SDMX_TOOL_PROFILE", "surfer")
    assert set(await _listed()) == set(SURFER_TOOLS)


async def test_a_client_can_name_the_tools_it_wants(monkeypatch):
    monkeypatch.setenv("SDMX_TOOL_PROFILE", "find_data, probe_data_url,nope")
    assert set(await _listed()) == {"find_data", "probe_data_url"}


async def test_a_profile_naming_no_known_tool_gets_the_full_list(monkeypatch):
    monkeypatch.setenv("SDMX_TOOL_PROFILE", "typo")
    assert set(await _listed()) - {"run_sdmx_script"} == (
        set(main_server.CODE_MODE_TOOLS)
    )


async def test_the_tool_list_stays_small():
    """The list is re-sent on every model step. It was 38 KB before December 2026."""
    tools = await _listed()
    size = sum(
        len(json.dumps([t.name, t.description, t.input_schema], separators=(",", ":")))
        for name, t in tools.items()
        if name != "run_sdmx_script"
    )
    assert size < 20_000


async def test_the_core_instructions_name_only_listed_tools(monkeypatch):
    monkeypatch.setenv("SDMX_TOOL_PROFILE", "core")
    async with Client(main_server.mcp) as client:
        assert "find_data" in client.instructions
        assert "list_dataflows" not in client.instructions


async def test_the_instructions_name_the_default_provider():
    async with Client(main_server.mcp) as client:
        assert "Default provider: SPC (Pacific Data Hub)" in client.instructions
        # Without this, models went to a national provider whose series ended earlier.
        assert "Start there" in client.instructions


def test_a_property_named_title_survives_compaction():
    schema = {"title": "X", "properties": {"title": {"title": "T", "type": "string"}}}
    assert compact_schema(schema) == {"properties": {"title": {"type": "string"}}}


@pytest.mark.parametrize(
    "text,expected",
    [('{"a": null, "b": []}', '{"b":[]}'), ('{"rows": [["2026", null]]}', '{"rows":[["2026",null]]}')],
)
def test_null_fields_are_dropped_but_null_values_in_rows_stay(text, expected):
    assert compact_json_text(text) == expected


async def test_a_search_without_matches_is_a_valid_result(monkeypatch):
    """total: 0 was dropped as an empty field, and clients refused the result."""

    async def nothing(*_, **__):
        return {"total": 0, "dataflows": [], "next": "No match"}

    monkeypatch.setattr("tools.find_data.find_data", nothing)
    async with Client(main_server.mcp) as client:
        result = await client.call_tool("find_data", {"query": "zzz"})
        assert json.loads(result.content[0].text) == {
            "total": 0, "dataflows": [], "next": "No match"
        }  # fmt: skip
        assert not result.is_error


async def test_the_usage_line_names_the_tool_more_tools_ran(caplog):
    """The line said only "more_tools", which hid what the core listing was used for."""
    with caplog.at_level(logging.INFO, logger="sdmx.usage"):
        async with Client(main_server.mcp) as client:
            await client.call_tool(
                "more_tools",
                {"name": "get_dataflow_structure", "arguments": {"dataflow_id": "D", "endpoint": "NOPE"}},
            )
            await client.call_tool("more_tools", {"name": "get_current_endpoint", "arguments": {}})
            await client.call_tool("more_tools", {"name": "free text", "arguments": {}})
    lines = [json.loads(r.message) for r in caplog.records if r.name == "sdmx.usage"]
    assert (lines[0]["endpoint"], lines[0]["dataflow_id"]) == ("NOPE", "D")
    assert lines[1]["runs"] == "get_current_endpoint"
    assert "free text" not in json.dumps(lines[2])
