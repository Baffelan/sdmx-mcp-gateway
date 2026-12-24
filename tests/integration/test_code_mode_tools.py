"""Code mode must expose every query tool the server registers."""

import main_server
from tool_list_middleware import CORE_ONLY


async def test_code_mode_exposes_every_registered_query_tool():
    registered = {tool.name for tool in await main_server.mcp.list_tools()}
    registered -= {"run_sdmx_script", *CORE_ONLY}
    assert set(main_server.CODE_MODE_TOOLS) == registered
