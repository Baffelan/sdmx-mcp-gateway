"""Server middleware for tools/list: compact schemas and a short "core" listing.

Clients re-send the whole tool list to the model on every step, so its size is
the largest part of the bill (ABS cost test, December 2026: 56-67% of input).

Three listings exist. ``core``, the default, lists four entry points: a search,
a longer description, the figures, and ``more_tools``, which describes and runs
the rest. ``surfer`` lists what SDMx Surfer uses: its code finds a tool in the
listing before calling it. ``full`` lists every tool that ``core`` does not
replace. An HTTP client picks one with ``/mcp?tools=surfer``, or names the tools it
wants: ``/mcp?tools=find_data,probe_data_url``. The SDMX_TOOL_PROFILE environment
variable sets the default. Only the listing differs: every tool stays callable
under each, and nothing is kept per session.
"""

from __future__ import annotations

import os
from typing import Any

from mcp.server.context import CallNext, HandlerResult, ServerMiddleware, ServerRequestContext

CORE_TOOLS = ("find_data", "describe_data", "get_observations", "more_tools")
# The gateway contract of sdmx-surfer-core (packages/core/src/mcp/gateway-contract.ts):
# the tools its agent is offered and those its own pages call. The first line is
# what the agent is offered since December 2026. Older versions offer it the next
# two, so those stay while such a version is in use.
SURFER_TOOLS = (
    "find_data", "describe_data", "probe_data_url", "suggest_nonempty_queries",
    "list_dataflows", "get_dataflow_structure", "get_dimension_codes", "get_data_availability",
    "check_time_availability", "build_data_url",
    "find_code_usage_across_dataflows", "get_structure_diagram", "get_reference_metadata",
    "get_metadata_attribute", "list_available_endpoints",
)  # fmt: skip
# Listed only in the core listing: the full one has separate tools for the same.
CORE_ONLY = ("find_data", "describe_data", "more_tools")
# Arguments the core listing leaves out. They keep working when given.
CORE_HIDDEN_ARGUMENTS = {
    # find_data writes the owning agency into the dataflow id where it is needed.
    "get_observations": ("agency_id", "max_observations"),
}
# What descriptions say about get_observations, and what they say in a listing
# without it (Surfer's: its panels fetch the figures themselves).
WITHOUT_OBSERVATIONS = {
    "For figures to report, use get_observations.\n": "",
    ": enough to call get_observations.": ".",
}


def tool_profile(ctx: ServerRequestContext[Any, Any] | None) -> str:
    """The listing a request asked for: "core", "surfer", "full" or comma-separated tool names."""
    query = getattr(getattr(ctx, "request", None), "query_params", None)
    asked = query.get("tools") if query is not None else None
    return (asked or os.environ.get("SDMX_TOOL_PROFILE") or "core").strip().lower()


def listed_names(profile: str, available: set[str]) -> set[str]:
    """The tools a listing shows. A profile naming no known tool gets the default."""
    if profile == "full":
        return available - set(CORE_ONLY)
    if profile == "surfer":
        return available & set(SURFER_TOOLS)
    named = available & {name.strip() for name in profile.split(",")}
    return named or available & {*CORE_TOOLS, "run_sdmx_script"}


def compact_schema(schema: Any) -> Any:
    """An argument schema without generated titles and null alternatives.

    ``{"anyOf": [{"type": "string"}, {"type": "null"}], "default": null}`` becomes
    ``{"type": "string"}``: the argument is optional because it is not in
    ``required``. The server keeps accepting an explicit null.
    """
    if isinstance(schema, list):
        return [compact_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    out: dict[str, Any] = {}
    for key, value in schema.items():
        if key == "title" and isinstance(value, str):
            continue
        if key == "default" and value is None:
            continue
        if key == "properties" and isinstance(value, dict):
            # Property names are data: one may itself be called "title".
            out[key] = {name: compact_schema(sub) for name, sub in value.items()}
        else:
            out[key] = compact_schema(value) if key not in ("enum", "const", "default") else value
    options = out.get("anyOf")
    if isinstance(options, list):
        kept = [o for o in options if o != {"type": "null"}]
        if len(kept) == 1 and isinstance(kept[0], dict):
            del out["anyOf"]
            out = {**kept[0], **out}
        else:
            out["anyOf"] = kept
    return out


class ToolListMiddleware(ServerMiddleware[Any]):
    """Filter tools/list by profile and compact each input schema."""

    def __init__(self, core_instructions: str | None = None) -> None:
        self.core_instructions = core_instructions

    async def __call__(self, ctx: ServerRequestContext[Any, Any], call_next: CallNext) -> HandlerResult:
        result = await call_next(ctx)
        if ctx.method not in ("tools/list", "initialize", "server/discover"):
            return result
        profile = tool_profile(ctx)
        core = profile == "core"
        if hasattr(result, "model_dump"):
            result = result.model_dump(by_alias=True, mode="json", exclude_none=True)
        if ctx.method != "tools/list":
            if core and self.core_instructions and isinstance(result, dict):
                return {**result, "instructions": self.core_instructions}
            return result
        if not isinstance(result, dict) or not isinstance(result.get("tools"), list):
            return result
        shown = listed_names(profile, {tool["name"] for tool in result["tools"]})
        tools = []
        for tool in result["tools"]:
            name = tool["name"]
            if name not in shown:
                continue
            schema = compact_schema(tool.get("inputSchema"))
            if core:
                for argument in CORE_HIDDEN_ARGUMENTS.get(name, ()):
                    schema["properties"].pop(argument, None)
            tool = {**tool, "inputSchema": schema}
            if "get_observations" not in shown and tool.get("description"):
                for said, instead in WITHOUT_OBSERVATIONS.items():
                    tool["description"] = tool["description"].replace(said, instead)
            tools.append(tool)
        return {**result, "tools": tools}
