"""What a real MCP client receives from a tools/call, end to end through the server."""

import json

from mcp import Client

import main_server


async def test_tool_results_reach_clients_as_compact_json():
    """LLM clients feed the text content to the model; it must not carry indentation."""
    async with Client(main_server.mcp) as client:
        result = await client.call_tool("list_available_endpoints", {})

    text = result.content[0].text
    assert "\n" not in text
    assert json.loads(text) == result.structured_content
