"""Hints point to get_observations only for a client whose tool list has it.

SDMx Surfer's list leaves it out: its panels fetch the figures from the data
URLs. A hint naming it sends the model after a tool it does not have.
"""

import json
import socket
import threading
import time
from unittest.mock import AsyncMock, patch

import pytest
import uvicorn
from mcp import Client

import main_server
from tool_list_middleware import WITHOUT_OBSERVATIONS

FOUND = {"total": 1, "dataflows": [], "next": "Figures: get_observations. Code names: describe_data."}
STRUCTURE = {
    "dataflow": {"id": "DF", "name": "n", "description": "", "version": "1.0"},
    "structure": {"id": "DSD", "agency": "SPC", "version": "1.0", "key_template": "", "key_example": "",
                  "dimensions": [], "attributes": [], "measure": None},
    "next_steps": ["Figures: get_observations(dataflow_id, filters)", "Checked data URL: probe_data_url(x)"],
}  # fmt: skip


@pytest.fixture(scope="module")
def gateway():
    """The server over HTTP, where a client picks its list in the address."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    app = main_server.mcp.streamable_http_app(stateless_http=True)
    server = uvicorn.Server(uvicorn.Config(app, port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.05)
    yield "http://127.0.0.1:" + str(port) + "/mcp"
    server.should_exit = True
    thread.join(5)


@pytest.mark.parametrize(
    ("query", "hinted"),
    [("", True), ("?tools=core", True), ("?tools=full", True), ("?tools=surfer", False),
     ("?tools=find_data,probe_data_url", False), ("?tools=find_data,get_observations", True)],
)  # fmt: skip
async def test_results_and_descriptions_follow_the_list_in_the_address(gateway, query, hinted):
    with (
        patch("tools.find_data.find_data", AsyncMock(return_value=dict(FOUND))),
        patch("tools.sdmx_tools.get_dataflow_structure", AsyncMock(return_value=STRUCTURE)),
    ):
        async with Client(gateway + query) as client:
            listed = (await client.list_tools()).tools
            found = await client.call_tool("find_data", {"query": "cpi"})
            structure = await client.call_tool("get_dataflow_structure", {"dataflow_id": "DF"})

    # A tool outside the list stays callable, so both calls answer everywhere.
    next_hint = json.loads(found.content[0].text)["next"]
    assert ("get_observations" in next_hint) is hinted
    assert "describe_data" in next_hint
    steps = json.loads(structure.content[0].text)["next_steps"]
    assert any("get_observations" in step for step in steps) is hinted
    assert any("probe_data_url" in step for step in steps)
    if not hinted:
        assert not [t.name for t in listed if "get_observations" in (t.description or "")]


async def test_every_wording_the_listing_replaces_is_still_in_a_description(monkeypatch):
    """A reworded docstring would otherwise slip past the replacement."""
    monkeypatch.setenv("SDMX_TOOL_PROFILE", "find_data,probe_data_url,get_observations")
    async with Client(main_server.mcp) as client:
        text = "\n".join(t.description or "" for t in (await client.list_tools()).tools)
    for said in WITHOUT_OBSERVATIONS:
        assert said in text


